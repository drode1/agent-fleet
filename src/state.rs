//! `state = fold(events)`. Pure: no I/O, no clock.

use crate::idle_state::{Episode, RingEvent};
use crate::tell::{Mail, MailEvent, MailState};
use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::proof::{self, ProofWrite};
pub use crate::proof::{Kept, Orphan, ProcProof, Service};

use crate::event::{
    ActorKind, AgentQuota, AgentState, Body, COORDINATOR, Event, HangNotice, Known, Level,
    MergeRequested, MergeResult, MsgSent, ProcessHog, ProcessHung, QuotaWindow, ResourceHold,
    ResourceLimit, SpawnRequested, SpawnResult, StuckCause, SweepResult, TYPE_VERSION, TaskState,
    TreesRequested, TreesResult, Unqueued, UpdateResult, WorktreeProcs, WorktreeState,
};
use crate::presence::{Agents, Move};
pub use crate::retire_state::Retire;

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct State {
    /// Id of the last event folded in.
    pub last: Option<String>,
    pub hosts: BTreeMap<String, Host>,
    #[serde(flatten)]
    #[schemars(with = "crate::presence::Wire")]
    pub agents: Agents,
    /// The cwd an agent's own host first reported for its pane (`agent.usage`), by agent id; fixed
    /// until `agent.down`, so a later `cd` does not move it. The root of an agent nobody spawned.
    #[serde(default)]
    pub first_cwd: BTreeMap<String, String>,
    /// Declared roles by agent id; kept apart from `agents`, so a role survives `agent.down`.
    #[serde(default)]
    pub roles: BTreeMap<String, Role>,
    /// Usage quotas of the agent program accounts by `<host>:<kind>`.
    #[serde(default)]
    pub quotas: BTreeMap<String, Quota>,
    pub tasks: BTreeMap<String, Task>,
    /// Open blockers by the id of their `blocker.raised`.
    pub blockers: BTreeMap<String, Blocker>,
    /// Open asks by the id of their `ask.raised`.
    pub asks: BTreeMap<String, Ask>,
    /// Asks answered on the board, by the id of their `ask.raised`; kept for 24 h after the ack.
    #[serde(default)]
    pub answers: BTreeMap<String, Answered>,
    /// Asks withdrawn (`ask.withdrawn`), by the id of their `ask.raised`; kept for 24 h.
    #[serde(default)]
    pub withdrawn: BTreeMap<String, Withdrawn>,
    /// Undelivered doorbells by the id of their `msg.sent`.
    /// Required: an older hub's `/state` must fail to parse, not read as an empty inbox.
    pub mail: BTreeMap<String, Mail>,
    /// Each agent's open `BLOCKED`/`QUESTION` to its lead, until answered (see `Waiting`).
    #[serde(default)]
    pub waiting: BTreeMap<String, Waiting>,
    /// Each up agent's last `msg.sent`, what `IDLE` quotes and `auto_retire` reads (`MERGED`).
    #[serde(default)]
    pub reports: BTreeMap<String, Report>,
    /// When anyone but a host last told each agent anything: new work after a `MERGED`, so
    /// `auto_retire` waits for a fresh report. Gone when the agent goes down.
    #[serde(default)]
    pub told: BTreeMap<String, DateTime<Utc>>,
    /// The first `READY` each up agent sent in this incarnation: what it delivered. One
    /// implementer, one PR: the hub assigns an implementer that delivered no other task (#457).
    /// Gone when the agent goes down.
    #[serde(default)]
    pub delivered: BTreeMap<String, Delivered>,
    /// What each up agent's idle episode has said to its lead (see `idle_state`).
    #[serde(flatten, with = "crate::idle_state::wire")]
    #[schemars(with = "crate::idle_state::Wire")]
    pub idle: BTreeMap<String, Episode>,
    /// Tells handed back to their sender as `UNREAD` (`escalations`), kept while they are queued.
    #[serde(default)]
    pub escalated: BTreeSet<String>,
    /// Agents' tells of the last `broadcast::LOOP_WINDOW`, for the same-text loop guard.
    #[serde(default)]
    pub recent_tells: Vec<RecentTell>,
    /// Git worktrees by `<host>:<path>`.
    pub worktrees: BTreeMap<String, Worktree>,
    /// Processes running in worktrees (or orphaned beside them) by `<host>:<path>`.
    pub worktree_procs: BTreeMap<String, Procs>,
    /// Trees a retire owns now (`worktree.retiring`, until `worktree.retire_ended`), by
    /// `<host>:<path>` (#505).
    #[serde(default)]
    pub retiring: BTreeMap<String, RetiringTree>,
    /// Single-path requests, including the exact durable attempt that took them.
    #[serde(default)]
    pub path_retires: BTreeMap<String, PathRetire>,
    /// When each tree was last reported gone (`worktree.gone`), by `<host>:<path>`: a
    /// `worktree.state` observed before it does not bring the tree back (the table's `Gone`
    /// refuses a revival).
    #[serde(default)]
    pub gone_trees: BTreeMap<String, DateTime<Utc>>,
    /// Held or queued-for resources by `<host>:<resource>`.
    #[serde(default)]
    pub resources: BTreeMap<String, Resource>,
    /// Capacity rules by `<host>:<name>`.
    #[serde(default)]
    pub limits: BTreeMap<String, ResourceLimit>,
    /// The latest kills `agent-fleet kill` refused, oldest first; at most `MAX_REFUSED`.
    #[serde(default)]
    pub refused_kills: Vec<RefusedKill>,
    /// Historical writes into another agent's pane refused by `hook bash`, oldest first; at
    /// most `MAX_REFUSED`.
    #[serde(default)]
    pub refused_panes: Vec<RefusedPane>,
    /// Spawn requests by their `spawn.requested` id; answered ones are kept for 24 h.
    #[serde(default)]
    pub spawns: BTreeMap<String, Spawn>,
    /// Answers whose request has not folded yet, by that request's id: replica order is not
    /// causal, so an early answer waits here and the request's fold applies the first valid one.
    #[serde(default)]
    pub early_spawn_results: BTreeMap<String, Vec<EarlySpawnResult>>,
    /// The `spawn.started` of each spawn its host began, by the request id; pruned with it (#503).
    /// The wire copy of `Running` (#573): older peers read it, `read_starts` reads it back.
    #[serde(default)]
    pub spawn_started: BTreeMap<String, SpawnStart>,
    /// Spawns refused for machine pressure and waiting to start, by their `spawn.queued` id;
    /// one that `Left` is kept `SPAWN_KEPT` like an answered spawn.
    #[serde(default)]
    pub queued: BTreeMap<String, crate::queued::Queued>,
    /// Events naming a `spawn.queued` in `re` that folded before it did (replica order is not
    /// causal): they replay, oldest first, when the entry itself folds.
    #[serde(default)]
    pub early_queue_events: BTreeMap<String, Vec<EarlyQueueEvent>>,
    /// Every agent a spawn answered `ok`, kept after the request itself prunes: the compact,
    /// indefinite proof cache attribution uses without retaining briefs and worktree details.
    #[serde(default)]
    pub spawned: BTreeSet<String>,
    /// Retire requests by their `retire.requested` id, kept for 24 h.
    #[serde(default)]
    pub retires: BTreeMap<String, Retire>,
    /// Merge requests by their `merge.requested` id, kept for 24 h.
    #[serde(default)]
    pub merges: BTreeMap<String, Merge>,
    /// The canonical lifecycle of each `<owner/repo>#<pr>`, from READY evidence through
    /// independent review, verdict and merge. Terminal `Ended` refuses late events of the
    /// merged or closed attempt.
    #[serde(default)]
    pub prs: BTreeMap<String, crate::pr_lifecycle::PrLifecycle>,
    /// Tree sweeps a retire asked of other hosts, by their `trees.requested` id, kept for 24 h.
    #[serde(default)]
    pub sweeps: BTreeMap<String, Sweep>,
    /// Self-update requests by their `update.requested` id, kept for 24 h.
    #[serde(default)]
    pub updates: BTreeMap<String, Update>,
    /// Disk sweeps `agent-fleet sweep` asked for, by their `sweep.requested` id, kept for 24 h.
    #[serde(default)]
    pub disk_sweeps: BTreeMap<String, DiskSweep>,
    /// Unmanaged agent programs on each host, keyed `<host>:<pid>`.
    #[serde(default)]
    pub unmanaged: BTreeMap<String, Unmanaged>,
    /// Orphan proof and kill permission for process attempts, keyed `<host>:<pid>`. The
    /// record is one explicit state machine: scan proof (killable or report-only), keep or
    /// service claim, or an `Unproved` tombstone that refuses a late event of its attempt.
    #[serde(default)]
    proofs: BTreeMap<String, ProcProof>,
    /// Detached groups `run --detach` started, keyed `<host>:<leader pid>` — the group id.
    #[serde(default)]
    pub detached: BTreeMap<String, Detached>,
    /// The sessions `run --detach` jobs started in, keyed `<host>:<sid>` (#470): kept when the
    /// group's record clears, so a job that left its group and hides its environment is still
    /// its agent's; dropped on that agent's `agent.down`.
    #[serde(default)]
    pub job_sessions: BTreeMap<String, JobSession>,
    /// Hot process groups no agent or lock owns, keyed `<host>:<pgid>`.
    #[serde(default)]
    pub hogs: BTreeMap<String, Hog>,
    /// Hung processes by `<host>:<pid>` of the topmost one, `since` always set.
    #[serde(default)]
    pub hung: BTreeMap<String, ProcessHung>,
    /// Each stopped agent's episode — the one record `agent.stuck` and `agent.signal` write,
    /// keyed by agent id; `next_episode` is its only transition table. A running agent has
    /// no row. `prompt`/`turn_end`/`resumed` signals and a `working` state end the stop; an
    /// `agent.down` or another incarnation ends the episode.
    #[serde(default)]
    pub episodes: BTreeMap<String, Stop>,
    /// Each up agent's stall push/escalation ladder (`Classified -> Pushed -> Escalated`),
    /// keyed by full agent id and guarded by its `agent.up` session; absent is `Ladder::None`.
    /// `crate::stall::next_ladder` is its only transition table (#659).
    #[serde(default)]
    pub stalls: BTreeMap<String, crate::stall::Ladder>,
    /// Each up agent's never-started lifecycle (`Waiting -> QuotaTold | RequesterTold | LeadTold
    /// -> Reported`, or terminal `Started`), keyed by full agent id and guarded by its `agent.up`
    /// session. `crate::stall::next_never_started` is its only transition table (#659).
    #[serde(default)]
    pub never_started: BTreeMap<String, crate::stall::NeverStarted>,
    /// `episodes` in the shape served before it, so an older `ps`, `tui` or board still reads
    /// this hub. Written by `episode_move` only; nothing here reads them.
    #[serde(default)]
    pub stuck: BTreeMap<String, Stuck>,
    #[serde(default)]
    pub signals: BTreeMap<String, Signal>,
    /// When an agent of each program on each host last ended a turn (`agent.signal` `turn_end`),
    /// by `<host>:<program>`: one host's program runs on one login, so a turn ending after an
    /// agent stopped on its account proves that login works again (#460).
    #[serde(default)]
    pub turns: BTreeMap<String, DateTime<Utc>>,
    /// #457: each up agent's automatic context compactions this incarnation (`agent.signal`
    /// `compacting`): how many, and when the latest began. Gone when the agent goes down.
    #[serde(default)]
    pub compactions: BTreeMap<String, Compactions>,
    /// Each agent's coordinator-rotation projection this incarnation. Events of an older
    /// session or attempt are refused by `next_rotation`; a new `agent.up` resets to `Fresh`.
    #[serde(default)]
    pub rotations: BTreeMap<String, Rotation>,
    /// Events this binary cannot fold (an unknown type, or a known type at a newer `v`): kept in
    /// the log, skipped here.
    pub unknown: u64,
}

/// What the fleet assigned an agent on a host: its worktree when one was recorded, and whether
/// an `--in-place` spawn made that checkout the agent's own home.
#[derive(Debug, Clone, PartialEq)]
pub struct AssignedWorktree {
    pub agent: String,
    pub worktree: Option<String>,
    pub in_place: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Host {
    pub disk_free: u64,
    pub disk_total: u64,
    pub agents: u32,
    /// Machine load and memory from its last `host.health`; absent before host-load heartbeats.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<crate::event::MachineStats>,
    /// When the disk numbers were sampled, and the cached breakdown of what uses them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<crate::event::DiskReport>,
    /// Repositories the host says it serves.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    /// Of those, the ones Claude Code would ask to trust there (#487); absent from an older host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_untrusted: Option<Vec<String>>,
    /// The commit its binary was built from, as its last `host.health` said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// Since when that commit has been behind `origin/main`, as its last `host.health` said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behind_since: Option<DateTime<Utc>>,
    pub ts: DateTime<Utc>,
    /// When the host process started: that report's time less its `uptime_s`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
}

impl Host {
    /// The 5-minute load average divided by online cores; absent when the host cannot read it.
    pub fn load5_per_core(&self) -> Option<f64> {
        let m = self.machine.as_ref()?;
        (m.cores > 0).then_some(m.load5 / m.cores as f64)
    }

    /// Why this host is under too much pressure for a new spawn. Empty means the measurements
    /// present in its last heartbeat are under every limit; missing measurements do not
    /// condemn it.
    pub fn pressure(&self, limits: &Limits) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(m) = &self.machine
            && m.cores > 0
            && m.load5 > limits.max_load_per_core * m.cores as f64
        {
            out.push(format!(
                "5-minute load {:.1} on {} cores ({:.1}/core, limit {:.1}/core)",
                m.load5,
                m.cores,
                m.load5 / m.cores as f64,
                limits.max_load_per_core
            ));
        }
        if self.disk_total > 0 && self.disk_free < limits.min_disk_free {
            out.push(format!(
                "disk free {:.1} GB below {:.1} GB",
                self.disk_free as f64 / 1e9,
                limits.min_disk_free as f64 / 1e9
            ));
        }
        if let Some(m) = &self.machine {
            if m.memory_total > 0
                && m.memory_total.saturating_sub(m.memory_used) < limits.min_memory_free
            {
                out.push(format!(
                    "memory available {:.1} GB below {:.1} GB",
                    m.memory_total.saturating_sub(m.memory_used) as f64 / 1e9,
                    limits.min_memory_free as f64 / 1e9
                ));
            }
            if m.swap_used > limits.max_swap_used {
                out.push(format!(
                    "swap used {:.1} GB over {:.1} GB",
                    m.swap_used as f64 / 1e9,
                    limits.max_swap_used as f64 / 1e9
                ));
            }
        }
        out
    }

    /// The largest cached disk-use entries, as `path 1.2 GB`.
    pub fn disk_breakdown(&self, n: usize) -> Vec<String> {
        let Some(d) = &self.disk else {
            return Vec::new();
        };
        let mut entries = d.breakdown.clone();
        entries.sort_by_key(|e| std::cmp::Reverse(e.bytes));
        entries
            .into_iter()
            .take(n)
            .map(|e| format!("{} {:.1} GB", e.path, e.bytes as f64 / 1e9))
            .collect()
    }
}

/// The machine-pressure limits a spawn holds a host to: fleet.toml's copy via
/// `FleetConfig::limits`, the defaults everywhere a board or `doctor` only reports.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    /// Max 5-minute load average per online core.
    pub max_load_per_core: f64,
    /// Min bytes free on the worktree volume.
    pub min_disk_free: u64,
    /// Min bytes the machine must have available.
    pub min_memory_free: u64,
    /// Max bytes of swap in use: past it the host is swapping, not serving.
    pub max_swap_used: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_load_per_core: crate::spawn::DEFAULT_MAX_LOAD_PER_CORE,
            min_disk_free: crate::spawn::disk_floor_bytes(crate::spawn::DEFAULT_MIN_DISK_FREE_GB),
            min_memory_free: crate::spawn::disk_floor_bytes(
                crate::spawn::DEFAULT_MIN_MEMORY_FREE_GB,
            ),
            max_swap_used: u64::MAX,
        }
    }
}

/// What one host's answer to an update request means in the fold. `Asked` is the input state:
/// an all-host request cannot enumerate its future hosts, so a missing map entry means `Asked`;
/// it is never written down as an answer.
#[derive(Debug, Clone, PartialEq)]
pub enum HostUpdate {
    Asked,
    Updated {
        commit: Option<String>,
    },
    Failed {
        commit: Option<String>,
        error: Option<String>,
    },
}

impl HostUpdate {
    /// The one transition table: `Asked` accepts the first result; every terminal state refuses
    /// a second or late one. The caller owns the actor and target-host checks.
    fn next(&self, r: &UpdateResult) -> Option<Self> {
        match self {
            Self::Asked if r.ok => Some(Self::Updated {
                commit: r.commit.clone(),
            }),
            Self::Asked => Some(Self::Failed {
                commit: r.commit.clone(),
                error: r.error.clone(),
            }),
            _ => None,
        }
    }

    pub fn commit(&self) -> Option<&str> {
        match self {
            Self::Updated { commit } => commit.as_deref(),
            Self::Asked | Self::Failed { .. } => None,
        }
    }

    pub fn failed_on(&self) -> Option<&str> {
        match self {
            Self::Failed { commit, .. } => commit.as_deref(),
            _ => None,
        }
    }

    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Failed { error, .. } => error.as_deref(),
            _ => None,
        }
    }

    pub fn ok(&self) -> bool {
        matches!(self, Self::Updated { .. })
    }
}

/// `Update.results` in `/state`, kept in the shape old binaries read (they refuse an unknown key),
/// so a hub and hosts on different builds still read each other's state.
mod results_wire {
    use std::collections::BTreeMap;

    use schemars::JsonSchema;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::HostUpdate;

    #[derive(Serialize, Deserialize, JsonSchema)]
    pub(super) struct Answer {
        host: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    }

    pub(super) fn serialize<S: Serializer>(
        results: &BTreeMap<String, HostUpdate>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_map(results.iter().map(|(host, r)| {
            let answer = Answer {
                host: host.clone(),
                ok: r.ok(),
                commit: r.commit().or(r.failed_on()).map(String::from),
                error: r.error().map(String::from),
            };
            (host, answer)
        }))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<String, HostUpdate>, D::Error> {
        Ok(BTreeMap::<String, Answer>::deserialize(d)?
            .into_iter()
            .map(|(host, a)| {
                let r = if a.ok {
                    HostUpdate::Updated { commit: a.commit }
                } else {
                    HostUpdate::Failed {
                        commit: a.commit,
                        error: a.error,
                    }
                };
                (host, r)
            })
            .collect())
    }
}

/// An `update.requested` and each host's `update.result`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Update {
    /// Who asked (the request's actor id).
    pub by: String,
    /// The request's `ts`; the update is pruned `UPDATE_KEPT` after it, unless a host still runs
    /// the commit its failed answer reports.
    pub since: DateTime<Utc>,
    /// The one host it asks, or every host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Each host's answer, by host name. A missing entry is `HostUpdate::Asked`.
    #[serde(with = "results_wire")]
    #[schemars(with = "BTreeMap<String, results_wire::Answer>")]
    pub results: BTreeMap<String, HostUpdate>,
}

/// A `sweep.requested`, with each host's answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DiskSweep {
    /// Who asked (the request's actor id).
    pub by: String,
    /// The request's `ts`; pruned `UPDATE_KEPT` after it.
    pub since: DateTime<Utc>,
    /// The one host it asks, or every host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Each host's answer, by host name.
    pub results: BTreeMap<String, SweepResult>,
}

fn respawned(spawns: &BTreeMap<String, Spawn>, agent: &str, since: DateTime<Utc>) -> bool {
    spawns
        .values()
        .any(|s| s.request.agent == agent && s.since > since && s.result().is_none_or(|r| r.ok))
}

pub const UPDATE_KEPT: chrono::Duration = chrono::Duration::hours(24);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Agent {
    pub host: String,
    pub kind: Option<String>,
    pub pane: Option<String>,
    pub state: AgentState,
    pub since: DateTime<Utc>,
    /// When it was last seen `working`; a stall is an idle stretch after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worked: Option<DateTime<Utc>>,
    /// When its state last became `done`; cleared on the next `working`. An agent that
    /// finished its turn and sits idle is parked awaiting work, not stalled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<DateTime<Utc>>,
    #[serde(default)]
    pub usage: Option<Usage>,
    /// The id of the `agent.up` that opened this session: an `agent.seen` of any other is refused.
    #[serde(default)]
    pub session: String,
    /// The id of the `agent.up` that began this incarnation. A re-up of the same pane and
    /// program (a host restart) keeps it, unlike `session`.
    #[serde(default)]
    pub life: String,
}

impl Agent {
    /// Which idle stretch this is: it moves when the agent works again. A host's ring or retire
    /// ask names it (`re`), so one decided in an older stretch is dropped.
    pub fn stretch(&self) -> DateTime<Utc> {
        self.worked.unwrap_or(self.since)
    }

    /// An older host names none.
    fn is_stretch(&self, re: Option<&str>) -> bool {
        re.and_then(|r| r.parse::<DateTime<Utc>>().ok())
            .is_none_or(|t| t == self.stretch())
    }
}

/// An agent's declared level and the lead it reports to; `by` and `since` record the
/// `agent.role` event that set it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Role {
    pub level: Level,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_role: Option<String>,
    pub lead: Option<String>,
    pub domain: Option<String>,
    /// The actor that declared it.
    pub by: String,
    pub since: DateTime<Utc>,
}

/// A program's usage quota on one host, as its last `agent.quota` reported it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Quota {
    pub windows: Vec<QuotaWindow>,
    pub plan: Option<String>,
    pub exhausted: bool,
    /// When the numbers were read at the source: how stale they are.
    pub read_at: DateTime<Utc>,
    /// When the report was folded in.
    pub ts: DateTime<Utc>,
    /// When the reports first showed the account out. Kept while the previous row was still out
    /// when the next report was read (`Quota::next`), absent while the account is not out. Read
    /// it through `Quota::state_at`: it can outlive the outage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exhausted_since: Option<DateTime<Utc>>,
}

/// An `exhausted` read stays believed this long — claude/codex only refresh while used.
pub const QUOTA_STALE: chrono::Duration = chrono::Duration::minutes(30);

/// Whether a quota row's account is out at a given time. Derived, never stored: the clock alone
/// moves an outage to `Ok` or `Stale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaState {
    Ok,
    /// A 100% window whose reset is still ahead. `since`: when this outage was first reported,
    /// unknown in a row stored without it.
    OutByWindow {
        since: Option<DateTime<Utc>>,
    },
    /// A fresh `exhausted` read with no window running out.
    OutByFlag {
        since: Option<DateTime<Utc>>,
    },
    /// An `exhausted` read too old to believe: claude/codex refresh only while used, so it
    /// must not block spawning forever.
    Stale,
}

impl Quota {
    pub fn state_at(&self, now: DateTime<Utc>) -> QuotaState {
        let since = self.exhausted_since;
        if self
            .windows
            .iter()
            .any(|w| w.used_pct >= 100.0 && w.resets_at.is_some_and(|r| r > now))
        {
            QuotaState::OutByWindow { since }
        } else if !self.exhausted {
            QuotaState::Ok
        } else if now - self.read_at <= QUOTA_STALE {
            QuotaState::OutByFlag { since }
        } else {
            QuotaState::Stale
        }
    }

    pub fn exhausted_at(&self, now: DateTime<Utc>) -> bool {
        matches!(
            self.state_at(now),
            QuotaState::OutByWindow { .. } | QuotaState::OutByFlag { .. }
        )
    }

    /// Whether an agent idle since `idle_since` stopped inside the outage running at `now`.
    pub fn stopped_by_outage(&self, idle_since: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        match self.state_at(now) {
            QuotaState::OutByWindow { since } | QuotaState::OutByFlag { since } => {
                since.is_none_or(|t| idle_since >= t)
            }
            QuotaState::Ok | QuotaState::Stale => false,
        }
    }

    /// The one transition: the row after report `d`, or `None` to refuse a read older than the
    /// kept one (quota events cross network and spool boundaries). `since` carries over only
    /// while the previous outage had not lapsed when `d` was read.
    fn next(prev: Option<&Quota>, d: &AgentQuota, ts: DateTime<Utc>) -> Option<Quota> {
        if prev.is_some_and(|q| q.read_at > d.read_at) {
            return None;
        }
        let out = d.exhausted || d.windows.iter().any(|w| w.used_pct >= 100.0);
        Some(Quota {
            windows: d.windows.clone(),
            plan: d.plan.clone(),
            exhausted: d.exhausted,
            read_at: d.read_at,
            ts,
            exhausted_since: out.then(|| {
                prev.filter(|q| q.exhausted_at(d.read_at))
                    .and_then(|q| q.exhausted_since)
                    .unwrap_or(ts)
            }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Usage {
    pub rss_kb: Option<u64>,
    pub cpu_pct: Option<u32>,
    pub procs: Option<u32>,
    pub cwd: Option<String>,
    pub ts: DateTime<Utc>,
}

/// Whether a retire owns the tree this spawn claims: by its worktree path — inside the
/// retiring tree counts, since removing the outer tree removes it too — or by the agent the
/// retire marked the tree with. A success for it is refused (#505); a failure launches nothing
/// and is taken, so the claim can be resolved while the retire runs.
pub fn retire_owns(retiring: &BTreeMap<String, RetiringTree>, r: &SpawnRequested) -> bool {
    match r.worktree.as_deref() {
        // A spawn that names its tree is owned by a retire of that tree or one containing it,
        // never by an agent-marked retire of another path. Containment is component-wise.
        Some(w) => retire_owns_path(retiring, &r.host, w),
        None => retiring.iter().any(|(k, t)| {
            k.starts_with(&format!("{}:", r.host)) && t.agent.as_deref() == Some(&r.agent)
        }),
    }
}

/// Whether a retire on `host` owns `claimed`: exactly, or by owning a tree that contains it.
fn retire_owns_path(retiring: &BTreeMap<String, RetiringTree>, host: &str, claimed: &str) -> bool {
    let claimed = std::path::Path::new(claimed);
    let prefix = format!("{host}:");
    retiring.keys().any(|k| {
        k.strip_prefix(&prefix)
            .is_some_and(|path| claimed.starts_with(std::path::Path::new(path)))
    })
}

/// Whether a retire owns the tree an ok answer is for: by the answer's spelling, or by the
/// request's claim. A handoff request may spell its tree through a symlink; the host answers
/// with the canonical spelling a retire's claim keys by.
pub(crate) fn retire_owns_landed(
    retiring: &BTreeMap<String, RetiringTree>,
    r: &SpawnRequested,
    landed: Option<&str>,
) -> bool {
    landed.is_some_and(|w| retire_owns_path(retiring, &r.host, w)) || retire_owns(retiring, r)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RetiringTree {
    pub by: String,
    pub at: DateTime<Utc>,
    pub agent: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Worktree {
    pub state: WorktreeState,
    /// When it last changed.
    pub since: DateTime<Utc>,
    /// When its last worker went down (#455): the agentless-since clock of an orphan. Kept
    /// across its data changes; a tree no worker was seen in has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orphaned: Option<DateTime<Utc>>,
}

impl Worktree {
    /// Since when no agent has worked in it, as far as the log knows: its last worker's
    /// `agent.down`, else when it was last seen changed.
    pub fn agentless_since(&self) -> DateTime<Utc> {
        self.orphaned.unwrap_or(self.since)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Procs {
    pub procs: WorktreeProcs,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Resource {
    pub host: String,
    pub resource: String,
    pub holder: Option<Hold>,
    /// Oldest first.
    pub waiting: Vec<Hold>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Hold {
    pub pid: u32,
    pub cwd: Option<String>,
    pub scope: Option<String>,
    pub since: DateTime<Utc>,
}

impl From<&ResourceHold> for Hold {
    fn from(d: &ResourceHold) -> Self {
        Self {
            pid: d.pid,
            cwd: d.cwd.clone(),
            scope: d.scope.clone(),
            since: d.since,
        }
    }
}

/// One agent's `msg.sent`, kept for `broadcast::LOOP_WINDOW`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RecentTell {
    pub from: String,
    pub to: String,
    pub kind: String,
    #[serde(rename = "ref", default)]
    pub reference: String,
    pub text: String,
    pub ts: DateTime<Utc>,
}

/// Most `recent_tells` kept; the oldest go first.
const MAX_RECENT_TELLS: usize = 500;

pub const MAX_REFUSED: usize = 20;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RefusedKill {
    pub by: String,
    pub host: String,
    pub pid: u32,
    pub name: String,
    pub reason: String,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RefusedPane {
    pub by: String,
    pub host: String,
    pub pane: String,
    pub agent: String,
    pub command: String,
    pub ts: DateTime<Utc>,
}

/// State keys compare the exact path spelling an event carries. Current writers canonicalize a
/// spawn's worktree before logging it when they run on that filesystem, but pre-canonical logs —
/// and a handoff written away from its host — may carry a symlink spelling in the request and the
/// canonical one in its answer. Tree identity across such a chain is therefore judged against the
/// chain's known spellings rather than by rewriting history.
pub fn worktree_key(host: &str, path: &str) -> String {
    format!("{host}:{path}")
}

/// The open states an owned or released task can be in. `submitted` is no state of an owned
/// task: it is what `Queued` means, so the impossible pair cannot be written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum OpenTaskState {
    Working,
    InputRequired,
}

/// How a task finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum TaskOutcome {
    Completed,
    Failed,
    Canceled,
}

/// Task ownership as one explicit state. The id of the `task.assigned` that opened the current
/// or last ownership is the attempt: state and release events name it in `re`, so a late event
/// of an older ownership cannot change the task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum TaskPhase {
    /// Submitted work nobody has claimed.
    Queued,
    Owned {
        owner: String,
        assignment: String,
        assigned_at: DateTime<Utc>,
        sub: OpenTaskState,
    },
    /// Owned once, now released or its owner ended. The sub-state is kept for the next owner.
    Orphaned {
        last_owner: String,
        assignment: String,
        sub: OpenTaskState,
    },
    Finished {
        outcome: TaskOutcome,
        /// Who owned the task when it finished; kept as history, never as a live claim.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_owner: Option<String>,
        by: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        assignment: Option<String>,
        /// The id of the `task.state` event that closed the task; a reclaim names it in `re`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal: Option<String>,
    },
}

fn task_compatibility_schema(schema: &mut schemars::Schema) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    let Some(serde_json::Value::Object(properties)) = object.get_mut("properties") else {
        return;
    };
    let mut state = schemars::schema_for!(TaskState).to_value();
    if let Some(object) = state.as_object_mut() {
        object.remove("$schema");
        object.insert(
            "description".to_string(),
            "Compatibility view of `phase` for readers before the task phase.".into(),
        );
    }
    properties.insert("state".to_string(), state);
    properties.insert(
        "owner".to_string(),
        serde_json::json!({
            "type": ["string", "null"],
            "description": "Compatibility view of the current owner, or the owner a finished task had."
        }),
    );
    properties.insert(
        "assigned_at".to_string(),
        serde_json::json!({
            "format": "date-time",
            "type": ["string", "null"],
            "description": "Compatibility view of when the current owner's `task.assigned` was written."
        }),
    );
    if let Some(serde_json::Value::Array(required)) = object.get_mut("required") {
        required.push("state".into());
    }
}

#[derive(Debug, Clone, PartialEq, JsonSchema)]
#[schemars(transform = task_compatibility_schema)]
pub struct Task {
    pub project: String,
    pub title: String,
    pub url: Option<String>,
    phase: TaskPhase,
    pub since: DateTime<Utc>,
    pub lead: Option<String>,
    /// The expected open time the current task carries; an assignment without one leaves it unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<crate::event::Expect>,
    pub blocked_by: BTreeSet<String>,
    /// Ids of `handoff` events, oldest first.
    pub handoffs: Vec<String>,
}

/// `/state` keeps the flat fields readers before `TaskPhase` needed. `phase` is authoritative
/// for new readers; the flat fields are a compatibility view of it, so host agents and CLIs can
/// still upgrade independently of the hub.
impl Serialize for Task {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let mut out = serializer.serialize_map(None)?;
        out.serialize_entry("project", &self.project)?;
        out.serialize_entry("title", &self.title)?;
        out.serialize_entry("url", &self.url)?;
        out.serialize_entry("phase", &self.phase)?;
        out.serialize_entry("since", &self.since)?;
        out.serialize_entry("owner", &self.owner_or_finisher())?;
        out.serialize_entry("lead", &self.lead)?;
        out.serialize_entry("assigned_at", &self.assigned_at())?;
        if let Some(expect) = &self.expect {
            out.serialize_entry("expect", expect)?;
        }
        out.serialize_entry("blocked_by", &self.blocked_by)?;
        out.serialize_entry("handoffs", &self.handoffs)?;
        out.serialize_entry("state", &self.state())?;
        out.end()
    }
}

const LEGACY_ASSIGNMENT: &str = "legacy-assignment";
const LEGACY_UNKNOWN_OWNER: &str = "unknown";

/// The phase of a task in a `/state` document written before ownership became explicit. The old
/// document had no assignment id, so the compatibility value is a marker: it is never the id of
/// an event a new hub sequenced. A legacy `submitted` pair with an owner was already impossible;
/// keeping it owned preserves the live claim the old document still made.
fn legacy_task_phase(
    state: TaskState,
    owner: Option<String>,
    assigned_at: Option<DateTime<Utc>>,
    since: DateTime<Utc>,
) -> TaskPhase {
    let at = assigned_at.unwrap_or(since);
    let assignment = || LEGACY_ASSIGNMENT.to_string();
    let unknown = || LEGACY_UNKNOWN_OWNER.to_string();
    match state {
        TaskState::Submitted => match owner {
            None => TaskPhase::Queued,
            Some(owner) => TaskPhase::Owned {
                owner,
                assignment: assignment(),
                assigned_at: at,
                sub: OpenTaskState::Working,
            },
        },
        TaskState::Working | TaskState::InputRequired => {
            let sub = match state {
                TaskState::Working => OpenTaskState::Working,
                TaskState::InputRequired => OpenTaskState::InputRequired,
                _ => unreachable!(),
            };
            match owner {
                Some(owner) => TaskPhase::Owned {
                    owner,
                    assignment: assignment(),
                    assigned_at: at,
                    sub,
                },
                None => TaskPhase::Orphaned {
                    last_owner: unknown(),
                    assignment: assignment(),
                    sub,
                },
            }
        }
        TaskState::Completed | TaskState::Failed | TaskState::Canceled => {
            let outcome = match state {
                TaskState::Completed => TaskOutcome::Completed,
                TaskState::Failed => TaskOutcome::Failed,
                TaskState::Canceled => TaskOutcome::Canceled,
                _ => unreachable!(),
            };
            let had_owner = owner.is_some() || assigned_at.is_some();
            TaskPhase::Finished {
                outcome,
                by: owner.clone().unwrap_or_else(unknown),
                last_owner: owner,
                assignment: had_owner.then(assignment),
                terminal: None,
            }
        }
    }
}

#[derive(Deserialize)]
struct TaskJson {
    project: String,
    title: String,
    url: Option<String>,
    phase: Option<TaskPhase>,
    state: Option<TaskState>,
    since: DateTime<Utc>,
    owner: Option<String>,
    assigned_at: Option<DateTime<Utc>>,
    lead: Option<String>,
    expect: Option<crate::event::Expect>,
    #[serde(default)]
    blocked_by: BTreeSet<String>,
    #[serde(default)]
    handoffs: Vec<String>,
}

impl<'de> Deserialize<'de> for Task {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let t = TaskJson::deserialize(deserializer)?;
        let phase = match (t.phase, t.state) {
            (Some(phase), _) => phase,
            (None, Some(state)) => legacy_task_phase(state, t.owner, t.assigned_at, t.since),
            (None, None) => return Err(serde::de::Error::missing_field("phase")),
        };
        Ok(Task {
            project: t.project,
            title: t.title,
            url: t.url,
            phase,
            since: t.since,
            lead: t.lead,
            expect: t.expect,
            blocked_by: t.blocked_by,
            handoffs: t.handoffs,
        })
    }
}

impl Task {
    /// The A2A lifecycle state this ownership phase presents.
    pub fn state(&self) -> TaskState {
        match &self.phase {
            TaskPhase::Queued => TaskState::Submitted,
            TaskPhase::Owned { sub, .. } | TaskPhase::Orphaned { sub, .. } => match sub {
                OpenTaskState::Working => TaskState::Working,
                OpenTaskState::InputRequired => TaskState::InputRequired,
            },
            TaskPhase::Finished { outcome, .. } => match outcome {
                TaskOutcome::Completed => TaskState::Completed,
                TaskOutcome::Failed => TaskState::Failed,
                TaskOutcome::Canceled => TaskState::Canceled,
            },
        }
    }

    /// The current owner. A finished task has a finisher in its phase, not an owner.
    pub fn owner(&self) -> Option<&str> {
        match &self.phase {
            TaskPhase::Owned { owner, .. } => Some(owner),
            _ => None,
        }
    }

    /// When the current ownership started.
    pub fn assigned_at(&self) -> Option<DateTime<Utc>> {
        match &self.phase {
            TaskPhase::Owned { assigned_at, .. } => Some(*assigned_at),
            _ => None,
        }
    }

    /// The owner while the task is open, or the owner it finished with. This is the view the
    /// fleet's finished-work logic reads; it is never a claim the hub protects.
    pub fn owner_or_finisher(&self) -> Option<&str> {
        match &self.phase {
            TaskPhase::Owned { owner, .. } => Some(owner),
            TaskPhase::Finished { last_owner, .. } => last_owner.as_deref(),
            _ => None,
        }
    }

    /// The owner now, or the owner it was last released or finished from: the exemption the
    /// one-implementer-one-PR rule gives work already bound to this agent.
    pub(crate) fn owner_or_last_owner(&self) -> Option<&str> {
        match &self.phase {
            TaskPhase::Owned { owner, .. } => Some(owner),
            TaskPhase::Orphaned { last_owner, .. } => Some(last_owner),
            TaskPhase::Finished { last_owner, .. } => last_owner.as_deref(),
            TaskPhase::Queued => None,
        }
    }

    /// The assignment attempt a state or release event must name in `re`. A task read from a
    /// pre-attempt `/state` document has a compatibility marker here, not an event id; its
    /// writer sends no `re`, exactly as a writer before attempts did.
    pub fn attempt(&self) -> Option<&str> {
        match &self.phase {
            TaskPhase::Owned { assignment, .. } | TaskPhase::Orphaned { assignment, .. } => {
                (assignment != LEGACY_ASSIGNMENT).then_some(assignment)
            }
            _ => None,
        }
    }

    /// The terminal `task.state` a deliberate reclaim names in `re`: proof the claim was made
    /// after the finish it reopens, not on a view from before it.
    pub fn terminal(&self) -> Option<&str> {
        match &self.phase {
            TaskPhase::Finished {
                terminal: Some(terminal),
                ..
            } => Some(terminal),
            _ => None,
        }
    }
}

#[cfg(test)]
pub(crate) fn task_phase_for_test(
    state: TaskState,
    owner: Option<String>,
    since: DateTime<Utc>,
) -> TaskPhase {
    let owned = |owner: String, sub| TaskPhase::Owned {
        owner,
        assignment: "test-assignment".into(),
        assigned_at: since,
        sub,
    };
    match (state, owner) {
        (TaskState::Submitted, None) => TaskPhase::Queued,
        (TaskState::Working, Some(owner)) => owned(owner, OpenTaskState::Working),
        (TaskState::InputRequired, Some(owner)) => owned(owner, OpenTaskState::InputRequired),
        (TaskState::Working, None) => TaskPhase::Orphaned {
            last_owner: "agent:h/s/tester".into(),
            assignment: "test-assignment".into(),
            sub: OpenTaskState::Working,
        },
        (TaskState::InputRequired, None) => TaskPhase::Orphaned {
            last_owner: "agent:h/s/tester".into(),
            assignment: "test-assignment".into(),
            sub: OpenTaskState::InputRequired,
        },
        (TaskState::Completed | TaskState::Failed | TaskState::Canceled, owner) => {
            TaskPhase::Finished {
                outcome: match state {
                    TaskState::Completed => TaskOutcome::Completed,
                    TaskState::Failed => TaskOutcome::Failed,
                    TaskState::Canceled => TaskOutcome::Canceled,
                    _ => unreachable!(),
                },
                last_owner: owner.clone(),
                by: owner.clone().unwrap_or_else(|| "agent:h/s/tester".into()),
                assignment: owner.map(|_| "test-assignment".into()),
                terminal: Some("test-terminal".into()),
            }
        }
        (TaskState::Submitted, Some(_)) => panic!("a submitted owner is an impossible task"),
    }
}

#[cfg(test)]
pub(crate) fn task_for_test(
    project: &str,
    title: &str,
    state: TaskState,
    owner: Option<String>,
    since: DateTime<Utc>,
) -> Task {
    Task {
        project: project.into(),
        title: title.into(),
        url: None,
        phase: task_phase_for_test(state, owner, since),
        since,
        lead: None,
        expect: None,
        blocked_by: Default::default(),
        handoffs: vec![],
    }
}

/// What moves a task. Ownership end is part of the same table as the events: `agent.down` and a
/// successful retire do not write fields behind its back.
enum TaskMove<'a> {
    Event(&'a Event),
    OwnerEnded(&'a str),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Blocker {
    pub task: Option<String>,
    pub what: String,
    pub owner: Option<String>,
    pub unblocks_when: Option<String>,
    /// The process it waits on, on the raiser's host, and when that process started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
    pub by: String,
    pub since: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Ask {
    #[serde(default)]
    pub project: String,
    pub task: Option<String>,
    pub by: String,
    pub question: String,
    pub options: Vec<String>,
    pub recommendation: Option<String>,
    pub context: Option<String>,
    /// A host's escalation (#567): `<cause>@<host>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    pub since: DateTime<Utc>,
}

/// An ask the operator answered on the board, and how far the answer got.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Answered {
    pub ask: Ask,
    pub answer: String,
    pub approve: bool,
    /// For an approval: the exact question text it applies to.
    pub approves: Option<String>,
    /// The `msg.sent` that carries the answer to the asker.
    pub msg: String,
    pub at: DateTime<Utc>,
    /// When the host saw the asker take the message; `None` while it is only sent.
    pub acked: Option<DateTime<Utc>>,
}

/// An ask withdrawn unanswered (`ask.withdrawn`): it decided nothing, so it is kept for the
/// record alone — who wrote it and why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Withdrawn {
    pub ask: Ask,
    pub reason: String,
    /// The actor that wrote the `ask.withdrawn`.
    pub by: String,
    pub at: DateTime<Utc>,
}

/// How long an acked answer stays in the state, measured against later events' `ts`.
pub const ANSWER_KEPT: chrono::Duration = chrono::Duration::hours(24);

/// One Inbox row: a question from a lead or the root coordinator, open or answered.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InboxItem {
    /// The `ask.raised` id.
    pub id: String,
    pub level: Level,
    pub ask: Ask,
    pub answer: Option<Answered>,
}

/// Why a stopped agent is stopped — an `agent.stuck` cause or a program signal's stop kind,
/// the reset only on the two causes that name one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "cause", rename_all = "snake_case")]
pub enum EpisodeCause {
    /// The program's account is out of quota: `until` its reset when one is known.
    Quota {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<DateTime<Utc>>,
    },
    /// A short rate-limit wait: `until` when to retry.
    RateLimit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<DateTime<Utc>>,
    },
    /// A prompt sits in the input box, never sent.
    Unsent,
    /// The program's context is nearly full.
    ContextFull,
    /// The program is compacting its context (a `compacting` signal; reads as `ContextFull`).
    Compacting,
    /// An error on screen waits on a nudge or a human.
    Error,
    /// A permission or trust prompt waits.
    Permission,
    /// The program is asking the operator something.
    Question,
    /// The program reports an account problem (billing, hold, auth).
    Account,
    /// Its worktree holds or waits on a resource.
    Resource,
    /// Its task is deliberately held.
    Held,
    /// Idle after working, nothing blocking.
    Waiting,
    /// None of the above matched.
    Unknown,
}

impl EpisodeCause {
    /// The cause's `agent.stuck` name.
    pub fn kind(self) -> StuckCause {
        match self {
            Self::Quota { .. } => StuckCause::Quota,
            Self::RateLimit { .. } => StuckCause::RateLimit,
            Self::Unsent => StuckCause::Unsent,
            Self::ContextFull | Self::Compacting => StuckCause::ContextFull,
            Self::Error => StuckCause::Error,
            Self::Permission => StuckCause::Permission,
            Self::Question => StuckCause::Question,
            Self::Account => StuckCause::Account,
            Self::Resource => StuckCause::Resource,
            Self::Held => StuckCause::Held,
            Self::Waiting => StuckCause::Waiting,
            Self::Unknown => StuckCause::Unknown,
        }
    }

    /// When the condition lifts; only the two limit causes ever name one.
    pub fn until(self) -> Option<DateTime<Utc>> {
        match self {
            Self::Quota { until } | Self::RateLimit { until } => until,
            _ => None,
        }
    }

    /// The cause an `agent.stuck` record names; `until` belongs to the limit causes only.
    pub fn of(kind: StuckCause, until: Option<DateTime<Utc>>) -> Self {
        match kind {
            StuckCause::Quota => Self::Quota { until },
            StuckCause::RateLimit => Self::RateLimit { until },
            StuckCause::Unsent => Self::Unsent,
            StuckCause::ContextFull => Self::ContextFull,
            StuckCause::Error => Self::Error,
            StuckCause::Permission => Self::Permission,
            StuckCause::Question => Self::Question,
            StuckCause::Account => Self::Account,
            StuckCause::Resource => Self::Resource,
            StuckCause::Held => Self::Held,
            StuckCause::Waiting => Self::Waiting,
            StuckCause::Unknown => Self::Unknown,
        }
    }
}

/// The `Stop` a `signal` of `program` with `detail` writes at `at`; `None` for a signal that
/// opens a new episode or names no stop. Fixture builder: the fold derives it the same way.
#[cfg(test)]
pub(crate) fn signalled(
    signal: &str,
    detail: Option<&str>,
    program: &str,
    at: DateTime<Utc>,
) -> Option<Stop> {
    SignalKind::parse(signal)
        .stop_cause(detail, at)
        .map(|cause| Stop {
            cause,
            detail: detail.unwrap_or_default().to_string(),
            program: Some(Program {
                name: program.to_string(),
                cause,
                detail: detail.unwrap_or_default().to_string(),
                since: at,
            }),
            recorded: false,
            since: at,
            session: String::new(),
        })
}

/// The `Stop` a screen-read `agent.stuck` of `cause` with `detail`/`until` writes at `at`.
/// Fixture builder: the fold derives it the same way.
#[cfg(test)]
pub(crate) fn recorded(
    cause: StuckCause,
    detail: &str,
    until: Option<DateTime<Utc>>,
    at: DateTime<Utc>,
) -> Stop {
    Stop {
        cause: EpisodeCause::of(cause, until),
        detail: detail.to_string(),
        program: None,
        recorded: true,
        since: at,
        session: String::new(),
    }
}

/// An `agent.signal`'s `signal` field, typed. Anything the schema does not name is `Other`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalKind {
    RateLimit,
    Quota,
    Error,
    Account,
    Permission,
    Question,
    ContextFull,
    Compacting,
    /// A compaction finished: ends a `Compacting` stop and no other one (#651).
    Compacted,
    Idle,
    Resumed,
    Prompt,
    TurnEnd,
    Other,
}

impl SignalKind {
    pub fn parse(signal: &str) -> Self {
        match signal {
            "rate_limit" => Self::RateLimit,
            "quota" => Self::Quota,
            "error" => Self::Error,
            "account" => Self::Account,
            "permission" => Self::Permission,
            "question" => Self::Question,
            "context_full" => Self::ContextFull,
            "compacting" => Self::Compacting,
            "compacted" => Self::Compacted,
            "idle" => Self::Idle,
            "resumed" => Self::Resumed,
            "prompt" => Self::Prompt,
            "turn_end" => Self::TurnEnd,
            _ => Self::Other,
        }
    }

    /// The stop kind this signal is, with the reset its `detail` names read against `at`:
    /// a `rate_limit` with no readable wait retries in 5 min, a `quota` names one or none.
    fn stop_cause(&self, detail: Option<&str>, at: DateTime<Utc>) -> Option<EpisodeCause> {
        let wait = || detail.and_then(crate::stuck::retry_in);
        Some(match self {
            Self::RateLimit => EpisodeCause::RateLimit {
                until: Some(at + wait().unwrap_or(crate::stuck::RL_DEFAULT)),
            },
            Self::Quota => EpisodeCause::Quota {
                until: wait().map(|w| at + w),
            },
            Self::Error => EpisodeCause::Error,
            Self::Account => EpisodeCause::Account,
            Self::Permission => EpisodeCause::Permission,
            Self::Question => EpisodeCause::Question,
            Self::ContextFull => EpisodeCause::ContextFull,
            Self::Compacting => EpisodeCause::Compacting,
            _ => return None,
        })
    }
}

/// A program's own stop signal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Program {
    pub name: String,
    #[serde(flatten)]
    pub cause: EpisodeCause,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    pub since: DateTime<Utc>,
}

/// The served `stuck` row of an older binary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Stuck {
    pub cause: StuckCause,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    pub since: DateTime<Utc>,
}

/// The served `signals` row of an older binary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Signal {
    pub signal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub program: String,
    pub since: DateTime<Utc>,
}

/// An agent's stopped episode — the one record `agent.stuck` and `agent.signal` write.
/// `until` lives on the cause; `session` is the `agent.up` the stop belongs to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Stop {
    #[serde(flatten)]
    pub cause: EpisodeCause,
    /// What the screen showed, or what the program said.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// What the program's own signal said, kept apart from the host's classification so that
    /// a hold or a dialog recorded over it does not lose it; absent on a pure screen read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<Program>,
    /// The host's classified `agent.stuck` of this stop has folded.
    #[serde(default)]
    pub recorded: bool,
    /// When this record was written.
    pub since: DateTime<Utc>,
    /// The `agent.up` id of the session the stop belongs to.
    #[serde(default)]
    pub session: String,
}

/// The episode a `Stop` is one state of: an agent is `Running` until a record or a
/// stop-kind signal stops it. `episodes` holds only the stopped ones.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum StopState {
    Running,
    Stopped(Stop),
}

/// One event's bearing on the episode. Session-vs-agent and episode-epoch guards that bind
/// the event to the agent happen at the fold site; the table owns the rest.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EpisodeInput {
    /// `agent.stuck` classified a cause; `session` is the agent's live `agent.up` id.
    Stuck {
        cause: EpisodeCause,
        detail: String,
        session: String,
        at: DateTime<Utc>,
    },
    /// `agent.stuck` cleared the stop.
    Unstuck { at: DateTime<Utc> },
    /// `agent.signal`. Signals name no session: `run` is when the agent last started working —
    /// an earlier signal is a replay of a stretch already left (one written just before the
    /// agent turned idle may fold after that state, and counts) — and `session` the live
    /// `agent.up` id. A previous incarnation's hook is refused at the fold: the event's own
    /// id predates the incarnation's `agent.up` id, whatever `ts` claims.
    Signal {
        kind: SignalKind,
        detail: Option<String>,
        program: String,
        run: DateTime<Utc>,
        session: String,
        at: DateTime<Utc>,
    },
    /// The agent worked again (`agent.state`, `agent.seen` or `agent.up` `working`).
    Working,
    /// A re-`agent.up` of the same incarnation: the stop stands, `session` follows.
    ReUp { session: String },
    /// A new incarnation (`agent.up` of another pane or program) or an `agent.down`.
    Gone,
}

/// The stopped-episode transition table: `None` refuses the move — a record or signal older
/// than the standing one, a previous incarnation's hook, an `idle` that must not replace an
/// `account` stop (#460).
pub(crate) fn next_episode(from: &StopState, input: &EpisodeInput) -> Option<StopState> {
    use EpisodeInput as I;
    use StopState as E;
    match (from, input) {
        (_, I::Gone) => Some(E::Running),
        (E::Stopped(s), I::ReUp { session }) => Some(E::Stopped(Stop {
            session: session.clone(),
            ..s.clone()
        })),
        (E::Running, I::ReUp { .. }) => None,
        (E::Stopped(_), I::Working) => Some(E::Running),
        (E::Running, I::Working) => None,
        // The host's classification goes; what the program said stands. With no record
        // folded there is nothing of the host's to clear.
        (E::Stopped(s), I::Unstuck { at }) if s.recorded && at >= &s.since => {
            Some(match &s.program {
                Some(p) => E::Stopped(Stop {
                    cause: p.cause,
                    detail: p.detail.clone(),
                    recorded: false,
                    since: p.since,
                    ..s.clone()
                }),
                None => E::Running,
            })
        }
        (_, I::Unstuck { .. }) => None,
        (E::Stopped(s), I::Stuck { at, .. }) if at < &s.since => None,
        (
            _,
            I::Stuck {
                cause,
                detail,
                session,
                at,
            },
        ) => Some(E::Stopped(Stop {
            cause: *cause,
            detail: detail.clone(),
            // A record landing on a program's stop keeps its provenance — the signal still
            // names the cause on the next pass.
            program: match from {
                E::Stopped(s) => s.program.clone(),
                E::Running => None,
            },
            recorded: true,
            since: *at,
            session: session.clone(),
        })),
        (_, I::Signal { at, run, .. }) if at < run => None,
        // A program's idle note never moves the stop — an account stop least of all (#460).
        (
            _,
            I::Signal {
                kind: SignalKind::Idle,
                ..
            },
        ) => None,
        (E::Stopped(s), I::Signal { at, .. })
            if s.program.as_ref().is_some_and(|p| at < &p.since) =>
        {
            None
        }
        (
            E::Stopped(Stop {
                program:
                    Some(Program {
                        cause: EpisodeCause::Compacting,
                        ..
                    }),
                ..
            }),
            I::Signal {
                kind: SignalKind::Compacted,
                ..
            },
        ) => Some(E::Running),
        (
            E::Stopped(_),
            I::Signal {
                kind:
                    SignalKind::Prompt | SignalKind::TurnEnd | SignalKind::Resumed | SignalKind::Other,
                ..
            },
        ) => Some(E::Running),
        (
            E::Running,
            I::Signal {
                kind:
                    SignalKind::Prompt | SignalKind::TurnEnd | SignalKind::Resumed | SignalKind::Other,
                ..
            },
        ) => None,
        (
            _,
            I::Signal {
                kind,
                detail,
                program,
                session,
                at,
                ..
            },
        ) => kind.stop_cause(detail.as_deref(), *at).map(|cause| {
            E::Stopped(Stop {
                cause,
                detail: detail.clone().unwrap_or_default(),
                program: Some(Program {
                    name: program.clone(),
                    cause,
                    detail: detail.clone().unwrap_or_default(),
                    since: *at,
                }),
                recorded: false,
                since: *at,
                session: session.clone(),
            })
        }),
    }
}

/// A `proc.detached` fold: a `run --detach` group — its leader's pid is the group id —
/// and the agent whose retire stops it. `started` pins the leader against pid reuse.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Detached {
    pub host: String,
    /// The leader's pid — also its process-group id.
    pub pid: u32,
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<String>,
    pub started: DateTime<Utc>,
    /// First recorded.
    pub since: DateTime<Utc>,
}

/// The session a detached job started in (#470).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JobSession {
    pub agent: String,
    /// The earliest job's start in it: nothing older is that job's.
    pub started: DateTime<Utc>,
}

/// A hot process-group report and when it was last refreshed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Hog {
    pub hog: ProcessHog,
    pub ts: DateTime<Utc>,
}

/// How long a hog report stays in the state, measured against later events' `ts`.
pub const HOG_KEPT: chrono::Duration = chrono::Duration::hours(24);

/// How long a `run --detach` record stays: a long job runs days; a record whose host is
/// down cannot be cleared, so it ages out instead of pinning a pgid forever.
pub const DETACHED_KEPT: chrono::Duration = chrono::Duration::days(7);

/// An unmanaged agent program seen by the host scan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Unmanaged {
    pub host: String,
    pub pid: u32,
    pub program: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// First seen unmanaged.
    pub since: DateTime<Utc>,
}

/// A `spawn.requested` and the explicit phase it is in (#503, #573). `by` and `project` come
/// from the request's envelope. The answer's result and time live together on the terminal
/// phase, and the host run lives on `Running`: no combination the machine cannot reach is
/// representable.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(from = "SpawnWire", into = "SpawnWire")]
#[schemars(with = "SpawnWire")]
pub struct Spawn {
    pub request: SpawnRequested,
    /// Who asked (the request's actor id).
    pub by: String,
    pub project: String,
    /// The request's `ts`.
    pub since: DateTime<Utc>,
    phase: SpawnPhase,
    /// The replacement of this spawn's agent incarnation (#640), keyed on this record so a
    /// later incarnation of the same agent id starts at `None`.
    #[serde(default)]
    pub handoff: crate::handoff::Handoff,
}

impl Spawn {
    pub fn requested(
        request: SpawnRequested,
        by: String,
        project: String,
        since: DateTime<Utc>,
    ) -> Self {
        Self {
            request,
            by,
            project,
            since,
            phase: SpawnPhase::Requested,
            handoff: crate::handoff::Handoff::None,
        }
    }

    /// The answer's result, once a terminal phase carries one.
    pub fn result(&self) -> Option<&SpawnResult> {
        match &self.phase {
            SpawnPhase::Up { answer }
            | SpawnPhase::Failed { answer }
            | SpawnPhase::Expired { answer } => Some(&answer.result),
            SpawnPhase::Requested | SpawnPhase::Running { .. } => None,
        }
    }

    /// The answering event's `ts`; finished spawns are pruned 24 h after it.
    pub fn answered(&self) -> Option<DateTime<Utc>> {
        match &self.phase {
            SpawnPhase::Up { answer }
            | SpawnPhase::Failed { answer }
            | SpawnPhase::Expired { answer } => Some(answer.at),
            SpawnPhase::Requested | SpawnPhase::Running { .. } => None,
        }
    }

    /// The host process and time on `Running`.
    pub fn start(&self) -> Option<&SpawnStart> {
        match &self.phase {
            SpawnPhase::Running { start } => Some(start),
            _ => None,
        }
    }

    /// Fixtures only: put the record on `Running`.
    #[cfg(test)]
    pub(crate) fn set_start_for_test(&mut self, run: &str, at: DateTime<Utc>) {
        self.phase = SpawnPhase::Running {
            start: SpawnStart {
                run: run.into(),
                at,
            },
        };
    }

    /// Fixtures only: give the record the terminal phase its answer describes.
    #[cfg(test)]
    pub(crate) fn with_answer_for_test(
        mut self,
        result: Option<SpawnResult>,
        answered: Option<DateTime<Utc>>,
    ) -> Self {
        self.set_answer_for_test(result, answered);
        self
    }

    /// Fixtures only: mutate the answer without pretending the machine took a move.
    #[cfg(test)]
    pub(crate) fn set_answer_for_test(
        &mut self,
        result: Option<SpawnResult>,
        answered: Option<DateTime<Utc>>,
    ) {
        self.phase = match result {
            Some(result) => terminal_answer(result, answered.unwrap_or(self.since)),
            None => SpawnPhase::Requested,
        };
    }

    /// Fixtures only: edit the terminal answer's result in place.
    #[cfg(test)]
    pub(crate) fn result_mut_for_test(&mut self) -> Option<&mut SpawnResult> {
        match &mut self.phase {
            SpawnPhase::Up { answer }
            | SpawnPhase::Failed { answer }
            | SpawnPhase::Expired { answer } => Some(&mut answer.result),
            SpawnPhase::Requested | SpawnPhase::Running { .. } => None,
        }
    }

    /// Fixtures only: replace just the answer's result, keeping its time when there is one.
    #[cfg(test)]
    pub(crate) fn set_result_for_test(&mut self, result: Option<SpawnResult>) {
        let at = self.answered().unwrap_or(self.since);
        self.set_answer_for_test(result, Some(at));
    }

    /// Fixtures only: move the answer's time when the record carries one.
    #[cfg(test)]
    pub(crate) fn set_answered_for_test(&mut self, at: Option<DateTime<Utc>>) {
        if let (Some(result), Some(at)) = (self.result().cloned(), at) {
            self.set_answer_for_test(Some(result), Some(at));
        }
    }
}

/// The answer a terminal spawn phase carries: one value, never a result and its time in two
/// independent fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SpawnAnswer {
    pub result: SpawnResult,
    /// The answering event's `ts`.
    pub at: DateTime<Utc>,
}

/// What `/state` shows: the shape older peers read and write; the start of a running spawn is
/// `State::spawn_started`. Inside the reducer it is one phase.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(rename = "Spawn")]
pub struct SpawnWire {
    pub request: SpawnRequested,
    /// Who asked (the request's actor id).
    pub by: String,
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<SpawnResult>,
    /// The request's `ts`.
    pub since: DateTime<Utc>,
    /// The answering event's `ts`; finished spawns are pruned 24 h after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered: Option<DateTime<Utc>>,
    /// The replacement of this spawn's agent incarnation (#640), keyed on this record so a
    /// later incarnation of the same agent id starts at `None`.
    #[serde(default, skip_serializing_if = "crate::handoff::Handoff::is_none")]
    pub handoff: crate::handoff::Handoff,
}

fn terminal_answer(result: SpawnResult, at: DateTime<Utc>) -> SpawnPhase {
    let up = result.ok;
    let expired = result.error.as_deref() == Some(SPAWN_EXPIRED);
    let answer = SpawnAnswer { result, at };
    if up {
        SpawnPhase::Up { answer }
    } else if expired {
        SpawnPhase::Expired { answer }
    } else {
        SpawnPhase::Failed { answer }
    }
}

impl From<SpawnWire> for Spawn {
    fn from(w: SpawnWire) -> Self {
        let phase = match w.result {
            Some(result) => terminal_answer(result, w.answered.unwrap_or(w.since)),
            None => SpawnPhase::Requested,
        };
        Self {
            request: w.request,
            by: w.by,
            project: w.project,
            since: w.since,
            phase,
            handoff: w.handoff,
        }
    }
}

impl From<Spawn> for SpawnWire {
    fn from(s: Spawn) -> Self {
        let (result, answered) = match s.phase {
            SpawnPhase::Up { answer }
            | SpawnPhase::Failed { answer }
            | SpawnPhase::Expired { answer } => (Some(answer.result), Some(answer.at)),
            SpawnPhase::Running { .. } | SpawnPhase::Requested => (None, None),
        };
        Self {
            request: s.request,
            by: s.by,
            project: s.project,
            result,
            since: s.since,
            answered,
            handoff: s.handoff,
        }
    }
}

/// A `spawn.result` that folded before the request it answers. Whether its writer may answer is
/// decidable only once the request is known, so every early answer carries writer and time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EarlySpawnResult {
    pub result: SpawnResult,
    /// The answering event's actor id.
    pub by: String,
    /// The answering event's `ts`.
    pub at: DateTime<Utc>,
}

/// The `answered` error of a spawn that ran out of time before its host began it.
pub const SPAWN_EXPIRED: &str = "expired";

/// Where a spawn request stands (#503). This is the stored machine value: the data of a state
/// exists only on that state. `SpawnPhaseKind` is its data-free projection for the transition
/// table and readers that compare states.
#[derive(Debug, Clone, PartialEq)]
pub enum SpawnPhase {
    Requested,
    Running { start: SpawnStart },
    Up { answer: SpawnAnswer },
    Failed { answer: SpawnAnswer },
    Expired { answer: SpawnAnswer },
}

impl SpawnPhase {
    pub fn kind(&self) -> SpawnPhaseKind {
        match self {
            Self::Requested => SpawnPhaseKind::Requested,
            Self::Running { .. } => SpawnPhaseKind::Running,
            Self::Up { .. } => SpawnPhaseKind::Up,
            Self::Failed { .. } => SpawnPhaseKind::Failed,
            Self::Expired { .. } => SpawnPhaseKind::Expired,
        }
    }
}

/// The data-free spawn state the transition table matches on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnPhaseKind {
    Requested,
    Running,
    Up,
    Failed,
    Expired,
}

/// What a writer tries to do to a spawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnStep {
    Start,
    Ok,
    Fail,
    Expire,
}

/// The spawn transition table. A pair it does not list is refused; no side effects.
pub fn spawn_next(from: SpawnPhaseKind, step: SpawnStep) -> Option<SpawnPhaseKind> {
    use SpawnPhaseKind as P;
    use SpawnStep as T;
    match (from, step) {
        (P::Requested, T::Start) => Some(P::Running),
        (P::Requested | P::Running, T::Ok) => Some(P::Up),
        (P::Requested | P::Running, T::Fail) => Some(P::Failed),
        (P::Requested | P::Running, T::Expire) => Some(P::Expired),
        // The pane came up after all: a correction, not a second answer.
        (P::Failed | P::Expired, T::Ok) => Some(P::Up),
        _ => None,
    }
}

/// When a host began a spawn: the `spawn.started` that named it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SpawnStart {
    /// The host process that began it.
    pub run: String,
    pub at: DateTime<Utc>,
}

/// A `trees.requested` and the `trees.result` that answered it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Sweep {
    pub request: TreesRequested,
    /// Who asked (the request's actor id).
    pub by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<TreesResult>,
    /// The request's `ts`.
    pub since: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum PathRetirePhase {
    Requested,
    Running {
        at: DateTime<Utc>,
    },
    Finished {
        result: crate::event::WorktreePathRetireResult,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PathRetire {
    pub request: crate::event::WorktreePathRetireRequested,
    pub by: String,
    pub since: DateTime<Utc>,
    pub phase: PathRetirePhase,
}

/// A `merge.requested` and the `merge.result` that answered it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Merge {
    pub request: MergeRequested,
    /// Who asked (the request's actor id).
    pub by: String,
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<MergeResult>,
    /// The request's `ts`.
    pub since: DateTime<Utc>,
}

/// A `re`-linked event held for a `spawn.queued` that has not folded yet; `actor` and `at`
/// are its envelope's, so the writer check and the replay order match the log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EarlyQueueEvent {
    pub at: DateTime<Utc>,
    pub actor: String,
    pub kind: EarlyQueueKind,
}

/// What an `EarlyQueueEvent` carries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EarlyQueueKind {
    /// `spawn.retry`: the host's claim of attempt `attempt`.
    Retry { attempt: u32 },
    /// `spawn.unqueued`: an outcome for the entry.
    Unqueued {
        outcome: Unqueued,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        detail: String,
    },
    /// The retry's `spawn.requested`: inserted as a spawn only while the entry is open.
    Requested {
        id: String,
        request: Box<SpawnRequested>,
        project: String,
    },
}

/// How long an answered spawn stays in the state, measured against later events' `ts` (the
/// reducer has no clock).
pub const SPAWN_KEPT: chrono::Duration = chrono::Duration::hours(24);

/// How long an `until`-less keep holds past its owner's `agent.down`: a little over two
/// host scans (`SCAN_EVERY`), so a restart or reboot gap cannot orphan what it covers.
pub const KEEP_DOWN_GRACE: chrono::Duration = chrono::Duration::minutes(11);

/// How long an `Unproved` proof tombstone is kept to refuse a late event of its attempt.
/// Bounding it keeps one record per cleared pid from accumulating forever; kill permission
/// still fails closed on the live process start after it prunes.
pub const PROOF_TOMBSTONE_KEPT: chrono::Duration = chrono::Duration::hours(24);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Msg {
    pub from: String,
    pub to: String,
    pub kind: String,
    #[serde(rename = "ref")]
    pub reference: String,
    pub text: String,
    pub since: DateTime<Utc>,
}

/// An agent's last `BLOCKED` or `QUESTION`, open until the lead tells it anything or it works.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Waiting {
    /// The id of the `msg.sent`.
    pub id: String,
    pub to: String,
    pub kind: String,
    pub text: String,
    pub since: DateTime<Utc>,
    /// The host already re-rang the lead (`STILL-WAITING`).
    #[serde(default)]
    pub rung: bool,
}

/// What an implementer delivered (#457).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Delivered {
    /// `READY <ref>`: the PR it delivered.
    pub what: String,
    pub since: DateTime<Utc>,
}

/// An agent's automatic context compactions (#457).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Compactions {
    pub count: u32,
    pub last: DateTime<Utc>,
}

/// The reducer's projection of one agent's coordinator rotation. The authoritative machine is
/// the rotating machine's `coordinator-rotation.json`; this projection folds the same attempt
/// and session facts so a late event of an old incarnation cannot mark a fresh one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Rotation {
    Fresh {
        session: String,
        last_attempt: u32,
    },
    Nudged {
        session: String,
        last_attempt: u32,
        at: DateTime<Utc>,
    },
    Rotating {
        session: String,
        attempt: u32,
        started: DateTime<Utc>,
    },
    Failed {
        session: String,
        attempt: u32,
        reason: String,
        at: DateTime<Utc>,
        at_shell: bool,
    },
}

impl Rotation {
    pub fn session(&self) -> &str {
        match self {
            Self::Fresh { session, .. }
            | Self::Nudged { session, .. }
            | Self::Rotating { session, .. }
            | Self::Failed { session, .. } => session,
        }
    }

    pub fn last_attempt(&self) -> u32 {
        match self {
            Self::Fresh { last_attempt, .. } | Self::Nudged { last_attempt, .. } => *last_attempt,
            Self::Rotating { attempt, .. } | Self::Failed { attempt, .. } => *attempt,
        }
    }
}

/// One rotation fact as the fold sees it. Session and attempt guards live in the table, not at
/// the writers' call sites.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RotationInput {
    Nudge {
        session: String,
        at: DateTime<Utc>,
    },
    Start {
        session: String,
        attempt: u32,
        at: DateTime<Utc>,
    },
    Fail {
        session: String,
        attempt: u32,
        reason: String,
        at: DateTime<Utc>,
        at_shell: bool,
    },
    NewIncarnation {
        session: String,
    },
}

/// The one reducer-side rotation transition table. `None` refuses the move and the fold changes
/// nothing, exactly as for every other late event it reads.
pub(crate) fn next_rotation(from: &Rotation, input: &RotationInput) -> Option<Rotation> {
    use RotationInput as I;
    match (from, input) {
        (_, I::NewIncarnation { session }) if session != from.session() => Some(Rotation::Fresh {
            session: session.clone(),
            last_attempt: from.last_attempt(),
        }),
        (
            Rotation::Fresh { .. } | Rotation::Nudged { .. } | Rotation::Failed { .. },
            I::Nudge { session, at },
        ) if session == from.session() => Some(Rotation::Nudged {
            session: session.clone(),
            last_attempt: from.last_attempt(),
            at: *at,
        }),
        // Any newer attempt, not only the next: a best-effort `rotate.started` or
        // `rotate.failed` that never landed must not blind the fold for good.
        (
            _,
            I::Start {
                session,
                attempt,
                at,
            },
        ) if session == from.session() && *attempt > from.last_attempt() => {
            Some(Rotation::Rotating {
                session: session.clone(),
                attempt: *attempt,
                started: *at,
            })
        }
        (
            _,
            I::Fail {
                session,
                attempt,
                reason,
                at,
                at_shell,
            },
        ) if session == from.session() && *attempt > from.last_attempt() => {
            Some(Rotation::Failed {
                session: session.clone(),
                attempt: *attempt,
                reason: reason.clone(),
                at: *at,
                at_shell: *at_shell,
            })
        }
        (
            Rotation::Rotating {
                attempt: current, ..
            },
            I::Fail {
                session,
                attempt,
                reason,
                at,
                at_shell,
            },
        ) if session == from.session() && attempt == current => Some(Rotation::Failed {
            session: session.clone(),
            attempt: *attempt,
            reason: reason.clone(),
            at: *at,
            at_shell: *at_shell,
        }),
        _ => None,
    }
}

/// An agent's last `msg.sent`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Report {
    pub kind: String,
    /// The tell's `ref`, e.g. `owner/repo#12`: the PR a `READY` names (`review::due`).
    #[serde(default, rename = "ref")]
    pub reference: String,
    pub text: String,
    pub since: DateTime<Utc>,
}

/// An agent that works owes nobody an answer or an idle ring.
fn clear_asks(
    waiting: &mut BTreeMap<String, Waiting>,
    idle: &mut BTreeMap<String, Episode>,
    agent: &str,
) {
    waiting.remove(agent);
    reset_ring(idle, agent);
}

fn reset_ring(idle: &mut BTreeMap<String, Episode>, agent: &str) {
    if let Some(e) = idle.get_mut(agent) {
        e.apply(RingEvent::Reset, false);
    }
}

/// A delivered doorbell not read yet, as `State::unread` lists it.
#[derive(Debug, Clone, Copy)]
pub struct Unread<'a> {
    pub msg: &'a Msg,
    /// The last delivery's `ts`: the retransmit clock starts here.
    pub delivered: DateTime<Utc>,
    /// Deliveries so far, the first one included.
    pub rings: u32,
}

/// Where a doorbell is, as its sender sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MailStatus {
    Sent,
    Delivered,
    Read,
    #[serde(rename = "dead-lettered")]
    DeadLettered,
    Dropped,
}

/// A read doorbell is kept this long after the read, for its sender to see.
pub const READ_KEPT: chrono::Duration = chrono::Duration::hours(24);

/// A status report (`MERGED`, `DONE`, `RETIRE`, `OPEN`, `FIX`) still undelivered this long
/// after it was sent is history: its host was away, and what it announced has long been acted on.
pub const MSG_FRESH: chrono::Duration = chrono::Duration::hours(6);

/// Any doorbell still unread this long after it was sent has expired: it is no longer rung, and
/// its recipient's host hands it to the coordinator as a dead letter. Nothing is dropped.
pub const MSG_EXPIRE: chrono::Duration = chrono::Duration::hours(24);

/// Whether an agent of this program takes a prompt typed mid-turn: Claude Code queues it and
/// reads it at the next turn boundary. Any other program is never typed into while busy.
pub fn queues_input(kind: Option<&str>) -> bool {
    kind == Some("claude")
}

impl Msg {
    /// Why ringing this doorbell now would be a false alarm, if it would: a status report that
    /// waited out a host reconnect. Questions and instructions (`ASK`, `BLOCKED`, ...) never go
    /// stale; past `MSG_EXPIRE` every tell goes to the coordinator instead (`dead_letters`).
    pub fn stale(&self, now: DateTime<Utc>) -> Option<String> {
        (STATUS_KINDS.contains(&self.kind.as_str()) && now - self.since > MSG_FRESH).then(|| {
            format!(
                "{} sent {}h ago, before this host came back",
                self.kind,
                (now - self.since).num_hours()
            )
        })
    }
}

impl Msg {
    /// Unread `MSG_EXPIRE` after it was sent: no longer rung, it goes to the coordinator. A dead
    /// letter itself never expires.
    pub fn expired(&self, now: DateTime<Utc>) -> bool {
        self.kind != DEADLETTER && now - self.since > MSG_EXPIRE
    }
}

/// The kind of the tell that hands an expired or orphaned tell to the coordinator.
pub const DEADLETTER: &str = "DEADLETTER";

/// The kind of the host-written tell that represents a batch of relayed tells to the coordinator.
pub const TELL_DIGEST: &str = "TELL-DIGEST";

/// Relayed kinds that may wait for the digest window. Anything else is treated as urgent and
/// flushes the batch at the next delivery pass: a kind not listed here must never wait unnoticed.
const DIGEST_CALM_KINDS: [&str; 14] = [
    "ACK",
    "INFO",
    "FYI",
    "REPORT",
    "OPEN",
    "DONE",
    "IDLE",
    "HELD",
    "UNMANAGED",
    "MERGED",
    "RETIRE",
    "FIX",
    "DIGEST",
    "orphan-pr",
];

/// What the delivery loop must do with relayed tells to the coordinator. `held` are not rung on
/// their own; once `digest` is `Some`, the digest represents every id it lists.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct TellDigestPlan {
    pub held: BTreeSet<String>,
    pub digest: Option<(Vec<String>, MsgSent)>,
}

/// The kind of the tell that tells a sender its tell to a working agent is still unread.
pub const UNREAD: &str = "UNREAD";

/// The kind of the tell that re-rings a lead whose agent's BLOCKED or QUESTION got no reply.
pub const STILL_WAITING: &str = "STILL-WAITING";

/// A tell to a working agent still unread this long after its send goes back to its sender.
pub const UNREAD_ESCALATE: chrono::Duration = chrono::Duration::minutes(10);
/// What a `proc.hung` record does to the stored report of its pid.
#[derive(Debug, PartialEq)]
enum HangMove {
    Store(ProcessHung),
    Clear,
}

fn hang_rank(n: Option<HangNotice>) -> u8 {
    match n {
        None | Some(HangNotice::Untold) => 0,
        Some(HangNotice::OwnerTold { .. }) => 1,
        Some(HangNotice::Escalated { .. }) => 2,
    }
}

/// The transition table of one hung-process report, keyed by pid and process start. A report
/// that names no `started`, or lands on a stored one that names none, is of the stored process
/// (a tick that could not read the start time must not reset the episode); two different
/// `started` values are two processes, and a report of another process starts a new episode
/// (an older one too: a start time read a second off must not freeze the record). A clear
/// naming an older `started` than the stored one is a late clear of a reused pid and is
/// refused. Within one process the report dates from its first sighting and its notice only
/// moves forward: `None` and `Untold` both mean untold, a higher step replaces the stored one
/// (skipping `OwnerTold` is legal: a lead told while the owner's tell was lost), anything else
/// keeps it, and a report without a notice (an older writer) keeps it. A clear that names no
/// `started` (an older writer) clears whatever stands. `None`: refused.
fn hang_next(stored: Option<&ProcessHung>, d: &ProcessHung, ts: DateTime<Utc>) -> Option<HangMove> {
    if d.evidence.is_none() {
        let older = stored
            .and_then(|h| h.started.zip(d.started))
            .is_some_and(|(have, got)| got < have);
        return (!older).then_some(HangMove::Clear);
    }
    let same =
        stored.filter(|h| h.started.is_none() || d.started.is_none() || h.started == d.started);
    let notice = match same {
        Some(h) if h.notice.is_some() && hang_rank(d.notice) <= hang_rank(h.notice) => h.notice,
        _ => d.notice,
    };
    Some(HangMove::Store(ProcessHung {
        since: same.and_then(|h| h.since).or(d.since).or(Some(ts)),
        started: d.started.or(same.and_then(|h| h.started)),
        notice,
        ..d.clone()
    }))
}

/// A `working` agent with no turn boundary this long is likely hung: unread tells to it go back.
pub const WORKING_HUNG: chrono::Duration = chrono::Duration::minutes(60);

/// Status reports: nothing for the recipient to act on now, nor for their sender if unread.
const STATUS_KINDS: [&str; 5] = ["MERGED", "DONE", "RETIRE", "OPEN", "FIX"];

/// Informational tells: nothing for the recipient to act on, nor for their sender if unread.
const INFORMATIONAL_KINDS: [&str; 3] = ["ACK", "INFO", "FYI"];

/// A tell whose recipient is not up this long after it was sent goes to the coordinator.
pub const GONE_AFTER: chrono::Duration = chrono::Duration::minutes(10);

/// The host part of `agent:<host>/<session>/<name>`.
pub(crate) fn agent_host(id: &str) -> Option<&str> {
    id.strip_prefix("agent:")?.split('/').next()
}

impl State {
    /// Tells not rung yet, by id.
    // ponytail: built per call, the fleet holds tens of tells; index by state if it grows.
    pub fn msgs(&self) -> BTreeMap<String, &Msg> {
        self.mail
            .iter()
            .filter(|(_, m)| *m.state() == MailState::Sent)
            .map(|(id, m)| (id.clone(), &m.msg))
            .collect()
    }

    /// Tells rung and not read, by id.
    pub fn unread(&self) -> BTreeMap<String, Unread<'_>> {
        self.mail
            .iter()
            .filter_map(|(id, m)| match m.state() {
                MailState::Delivered { at, rings, to } => Some((
                    id.clone(),
                    Unread {
                        msg: &m.msg,
                        delivered: *at,
                        // Those of another holder of its role are not this one's.
                        rings: match to {
                            Some(to) if self.recipient(&m.msg.to) != Some(to) => 0,
                            _ => *rings,
                        },
                    },
                )),
                _ => None,
            })
            .collect()
    }

    /// The last ring of the tell `id`, or of the digest standing for it.
    pub fn delivered_at(&self, id: &str) -> Option<DateTime<Utc>> {
        match self.mail.get(id)?.state() {
            MailState::Delivered { at, .. } => Some(*at),
            MailState::Digested { digest } => self.delivered_at(digest),
            _ => None,
        }
    }

    /// Every tell still on its way (`Mail::queued`), by id.
    pub fn queued(&self) -> impl Iterator<Item = (&String, &Mail)> {
        self.mail.iter().filter(|(_, m)| m.queued())
    }

    /// The one writer of a tell's state: `false` when there is no such tell or the table
    /// refuses the move.
    fn move_mail(&mut self, id: &str, event: MailEvent) -> bool {
        self.mail.get_mut(id).is_some_and(|m| m.apply(event))
    }

    /// The tells the digest `digest` stands for.
    fn batched(&self, digest: &str) -> Vec<String> {
        self.mail
            .iter()
            .filter(|(_, m)| matches!(m.state(), MailState::Digested { digest: d } if d == digest))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Tells `host` must hand to the coordinator now, as `(id, dead letter)`: unread (delivered or
    /// not) `MSG_EXPIRE` after the send, or to an agent down (`agent.down`) for `GONE_AFTER`. The
    /// recipient's host hands them over; an expired one also the coordinator's host, for a
    /// recipient whose host is gone (both write the same event). A tell to a role nobody holds waits.
    pub fn dead_letters(&self, host: &str, now: DateTime<Utc>) -> Vec<(String, MsgSent)> {
        self.queued()
            .filter(|(_, m)| m.msg.kind != DEADLETTER)
            .filter_map(|(id, mail)| {
                let m = &mail.msg;
                // An undelivered stale report goes in the digest (`report_digest`) instead.
                if *mail.state() == MailState::Sent && m.stale(now).is_some() {
                    return None;
                }
                let to = self.recipient(&m.to)?;
                let mine = agent_host(to) == Some(host);
                let why = if m.expired(now) && (mine || self.coordinator_on(host)) {
                    "expired"
                } else if mine
                    && !self.agents.contains_key(to)
                    && self
                        .agents
                        .away_since(to)
                        .is_some_and(|at| now - at >= GONE_AFTER)
                {
                    "recipient gone"
                } else {
                    return None;
                };
                let age = now - m.since;
                let text = format!(
                    "[{why}, queued {}h{:02}m ago from {} to {}, sent {}] {}",
                    age.num_hours(),
                    age.num_minutes() % 60,
                    m.from,
                    m.to,
                    m.since.format("%Y-%m-%d %H:%MZ"),
                    m.text
                );
                Some((
                    id.clone(),
                    MsgSent {
                        to: COORDINATOR.into(),
                        kind: DEADLETTER.into(),
                        reference: m.reference.clone(),
                        text,
                        closes: Vec::new(),
                        group: None,
                    },
                ))
            })
            .collect()
    }

    /// Agents on `host` that asked (`BLOCKED`/`QUESTION`) at least `min` ago, sit not working, and
    /// whose lead has told them nothing since: `(agent, ask)`. A host's `STILL-WAITING` marks `rung`.
    pub fn unanswered(
        &self,
        host: &str,
        now: DateTime<Utc>,
        min: chrono::Duration,
    ) -> Vec<(&String, &Waiting)> {
        self.waiting
            .iter()
            .filter(|(id, w)| {
                !w.rung
                    && now - w.since >= min
                    && self
                        .agents
                        .get(id)
                        .is_some_and(|a| a.host == host && a.state != AgentState::Working)
            })
            .collect()
    }

    /// Tells on `host` still unread `UNREAD_ESCALATE` after the send, by a recipient that is not
    /// visibly working (idle, blocked, done: and `UNREAD_ESCALATE` after the delivery) or that has been `working` `WORKING_HUNG` without a
    /// turn boundary (likely hung): one `UNREAD` letter back to each sender that is up per
    /// recipient, naming every such tell, as `(first tell id, letter)`; the letter's `closes` holds
    /// the other tells. Each tell goes back once (`escalated`) and stays queued. A recipient that
    /// is mid-turn is never bounced for it. Status reports, informational tells and the fleet's own
    /// letters never go back.
    pub fn escalations(&self, host: &str, now: DateTime<Utc>) -> Vec<(String, MsgSent)> {
        type Group<'a> = (String, Vec<(&'a String, &'a Msg)>);
        let mut groups: BTreeMap<(&str, &str), Group> = BTreeMap::new();
        for (id, m, delivered) in self
            .queued()
            .map(|(id, m)| match *m.state() {
                MailState::Delivered { at, .. } => (id, &m.msg, Some(at)),
                _ => (id, &m.msg, None),
            })
            .filter(|(id, m, _)| {
                !self.escalated.contains(*id)
                    && ![DEADLETTER, UNREAD].contains(&m.kind.as_str())
                    && !STATUS_KINDS.contains(&m.kind.as_str())
                    && !INFORMATIONAL_KINDS.contains(&m.kind.as_str())
                    && now - m.since >= UNREAD_ESCALATE
                    && !m.expired(now)
                    && self.agents.contains_key(&m.from)
                    // A pane outside the fleet tree is never rung on the fleet's own
                    // initiative.
                    && self.in_tree(&m.from)
            })
        {
            let Some(to) = self.recipient(&m.to) else {
                continue;
            };
            let Some(a) = self.agents.get(to) else {
                continue;
            };
            // An agent stopped on its account cannot read until a human logs in (#460).
            if a.host != host || m.from == to || self.stopped_on_account(to) {
                continue;
            }
            // An agent that just turned idle or blocked has had no chance to read yet: give it
            // `UNREAD_ESCALATE` from the delivery (which working<->idle flaps do not reset). A tell
            // never delivered is still to be rung.
            let grace = delivered.is_some_and(|d| now - d >= UNREAD_ESCALATE);
            let why = match a.state {
                AgentState::Working if now - a.since >= WORKING_HUNG => {
                    let t = now - a.since;
                    format!(
                        "working with no turn boundary for {}h{:02}m",
                        t.num_hours(),
                        t.num_minutes() % 60
                    )
                }
                // Mid-turn: it cannot take mail until the turn ends, and the tell is retransmitted.
                AgentState::Working => continue,
                AgentState::Blocked if grace => "blocked".into(),
                // A dialog keeps the ring from ever being typed: measured from the later of the
                // send and the block.
                AgentState::Blocked
                    if delivered.is_none() && now - m.since.max(a.since) >= UNREAD_ESCALATE =>
                {
                    "blocked (ring not delivered)".into()
                }
                // Its screen is unreadable: it may be mid-turn, so keep retransmitting.
                AgentState::Unknown => continue,
                AgentState::Idle | AgentState::Done if grace => "idle".into(),
                AgentState::Blocked | AgentState::Idle | AgentState::Done => continue,
            };
            groups
                .entry((m.from.as_str(), to))
                .or_insert_with(|| (why, Vec::new()))
                .1
                .push((id, m));
        }
        groups
            .into_iter()
            .map(|((from, to), (why, mut tells))| {
                tells.sort_by_key(|(id, m)| (m.since, *id));
                let line = |(_, m): &(&String, &Msg)| {
                    let age = now - m.since;
                    format!(
                        "{} {} ({}h{:02}m): {}",
                        m.kind,
                        m.reference,
                        age.num_hours(),
                        age.num_minutes() % 60,
                        m.text
                    )
                };
                let text = if let [(_, m)] = tells.as_slice() {
                    let age = now - m.since;
                    format!(
                        "[unread {}h{:02}m: {to} is {why} and has not read it] {} {}: {}",
                        age.num_hours(),
                        age.num_minutes() % 60,
                        m.kind,
                        m.reference,
                        m.text
                    )
                } else {
                    let lines: Vec<String> = tells.iter().map(line).collect();
                    format!(
                        "[unread: {to} is {why} and has not read {} tells]\n{}",
                        tells.len(),
                        lines.join("\n")
                    )
                };
                let first = tells[0];
                let letter = MsgSent {
                    to: from.into(),
                    kind: UNREAD.into(),
                    reference: first.1.reference.clone(),
                    text,
                    closes: tells[1..].iter().map(|(id, _)| (*id).clone()).collect(),
                    group: None,
                };
                (first.0.clone(), letter)
            })
            .collect()
    }

    /// The oldest tell to `id` rung at least twice and still unread `min` after its send: the
    /// agent had a ring and the retransmit wait to read it and did not (#348). Status reports,
    /// informational tells, `DEADLETTER`/`UNREAD` and its own tells never count.
    pub fn unheeded(&self, id: &str, now: DateTime<Utc>, min: chrono::Duration) -> Option<&Msg> {
        self.unread()
            .into_values()
            .filter(|u| {
                u.rings >= 2
                    && now - u.msg.since >= min
                    && self.recipient(&u.msg.to) == Some(id)
                    && u.msg.from != id
                    && ![DEADLETTER, UNREAD].contains(&u.msg.kind.as_str())
                    && !STATUS_KINDS.contains(&u.msg.kind.as_str())
                    && !INFORMATIONAL_KINDS.contains(&u.msg.kind.as_str())
                    && !u.msg.expired(now)
            })
            .map(|u| u.msg)
            .min_by_key(|m| m.since)
    }

    /// Whether the agent holding the coordinator role is up on `host`.
    fn coordinator_on(&self, host: &str) -> bool {
        self.coordinator()
            .and_then(|c| self.agents.get(c))
            .is_some_and(|c| c.host == host)
    }

    /// Whether a tell is a relay the coordinator digest may hold. A human's answer, a forced
    /// report, a standing lead's ASK/BUG, the host's ROTATE nudge (acked by kind when the
    /// coordinator rotates, #414) and the scheduler's TICK wake (its pending kind is the
    /// dedupe) always go direct; the digest itself never nests.
    fn tell_digestible(&self, m: &Msg) -> bool {
        if m.kind == TELL_DIGEST
            || m.kind == crate::rotate::NUDGE_KIND
            || m.kind == crate::tick::TICK_KIND
            || m.from.starts_with("human:")
            || m.text.contains("[forced past ")
        {
            return false;
        }
        let standing_lead = self
            .roles
            .get(&m.from)
            .is_some_and(|r| matches!(r.level, Level::DomainLead | Level::RootCoordinator));
        !(standing_lead && ["ASK", "BUG"].contains(&m.kind.as_str()))
    }

    /// Relayed tells to the root coordinator held for one digest, so the coordinator wakes once
    /// per window, not once per tell. Calm kinds wait out `window`, even a lone one to an idle
    /// coordinator; anything else flushes the batch now, and a lone urgent tell to an idle
    /// coordinator goes direct. The digest lists sender, kind,
    /// ref, text and event id, oldest first, and `closes` every tell it represents.
    pub fn tell_digest(
        &self,
        host: &str,
        now: DateTime<Utc>,
        window: chrono::Duration,
    ) -> TellDigestPlan {
        let mut plan = TellDigestPlan::default();
        let Some(root) = self.coordinator() else {
            return plan;
        };
        if agent_host(root) != Some(host) {
            return plan;
        }
        let mut batch: Vec<(&String, &Msg)> = self
            .queued()
            .map(|(id, m)| (id, &m.msg))
            .filter(|(_, m)| {
                self.recipient(&m.to) == Some(root)
                    && self.tell_digestible(m)
                    && !m.expired(now)
                    && m.stale(now).is_none()
            })
            .collect();
        let busy = self
            .agents
            .get(root)
            .is_some_and(|a| a.state == AgentState::Working);
        let urgent = batch
            .iter()
            .any(|(_, m)| !DIGEST_CALM_KINDS.contains(&m.kind.as_str()));
        if batch.is_empty() || (batch.len() == 1 && urgent && !busy) {
            return plan;
        }
        plan.held = batch.iter().map(|(id, _)| (*id).clone()).collect();
        batch.sort_by_key(|(id, m)| (m.since, *id));
        let oldest = batch.first().map(|(_, m)| m.since);
        if !urgent && oldest.is_none_or(|since| now - since < window) {
            return plan;
        }
        let n = batch.len();
        let mut text = format!("{n} relayed tell{}:", if n == 1 { "" } else { "s" });
        for (id, m) in &batch {
            text.push_str(&format!(
                "\n- {} {} {}: {} (event {})",
                m.from, m.kind, m.reference, m.text, id
            ));
        }
        let ids: Vec<String> = batch.iter().map(|(id, _)| (*id).clone()).collect();
        plan.digest = Some((
            ids.clone(),
            MsgSent {
                to: COORDINATOR.into(),
                kind: TELL_DIGEST.into(),
                reference: "digest".into(),
                text,
                closes: ids,
                group: None,
            },
        ));
        plan
    }

    /// Status reports (`Msg::stale`) still undelivered to an agent on `host`, oldest first, as
    /// one `DEADLETTER` digest to the coordinator: a count, then one line each. `None` with none.
    /// A long absence costs the coordinator one message per sweep, never one per report.
    pub fn report_digest(&self, host: &str, now: DateTime<Utc>) -> Option<(Vec<String>, MsgSent)> {
        let mut stale: Vec<(&String, &Msg)> = self
            .mail
            .iter()
            .filter(|(_, m)| *m.state() == MailState::Sent)
            .map(|(id, m)| (id, &m.msg))
            .filter(|(_, m)| m.stale(now).is_some())
            .filter(|(_, m)| {
                // As `dead_letters`: the recipient's host, and for an expired one the coordinator's.
                self.recipient(&m.to).is_some_and(|to| {
                    agent_host(to) == Some(host) || (m.expired(now) && self.coordinator_on(host))
                })
            })
            .collect();
        if stale.is_empty() {
            return None;
        }
        stale.sort_by_key(|(id, m)| (m.since, *id));
        let n = stale.len();
        let mut text = format!(
            "{n} status report{} unread over 6 h:",
            if n == 1 { "" } else { "s" }
        );
        for (_, m) in &stale {
            let age = now - m.since;
            text.push_str(&format!(
                "\n- {}h{:02}m ago {} → {} {} {}: {}",
                age.num_hours(),
                age.num_minutes() % 60,
                crate::host::short(&m.from),
                crate::host::short(&m.to),
                m.kind,
                m.reference,
                m.text
            ));
        }
        let ids: Vec<String> = stale.iter().map(|(id, _)| (*id).clone()).collect();
        Some((
            ids.clone(),
            MsgSent {
                to: COORDINATOR.into(),
                kind: DEADLETTER.into(),
                reference: "digest".into(),
                text,
                closes: ids,
                group: None,
            },
        ))
    }

    /// Tells to `me` (by id, or by a role it holds) not read yet and not expired at `now`,
    /// delivered or not, oldest first: what `agent-fleet read` shows and acks.
    pub fn unread_for(&self, me: &str, now: DateTime<Utc>) -> Vec<(&String, &Msg)> {
        let mine = |m: &Msg| m.to == me || self.recipient(&m.to) == Some(me);
        let mut v: Vec<_> = self
            .queued()
            .map(|(id, m)| (id, &m.msg))
            .filter(|(_, m)| mine(m) && m.stale(now).is_none() && !m.expired(now))
            .collect();
        v.sort_by_key(|(id, m)| (m.since, *id));
        v
    }

    /// Tells `me` sent that the state still holds, oldest first, with where each is.
    pub fn outbox(&self, me: &str) -> Vec<(&String, &str, DateTime<Utc>, MailStatus)> {
        let mut v: Vec<_> = self
            .mail
            .iter()
            .filter(|(_, m)| m.msg.from == me)
            .map(|(id, m)| {
                let status = match m.state() {
                    MailState::Sent => MailStatus::Sent,
                    MailState::Delivered { .. } => MailStatus::Delivered,
                    MailState::Digested { digest } => {
                        match self.mail.get(digest).map(Mail::state) {
                            Some(MailState::Delivered { .. }) => MailStatus::Delivered,
                            _ => MailStatus::Sent,
                        }
                    }
                    MailState::Read { .. } => MailStatus::Read,
                    MailState::DeadLettered { .. } => MailStatus::DeadLettered,
                    MailState::Dropped { .. } => MailStatus::Dropped,
                };
                (id, m.msg.to.as_str(), m.msg.since, status)
            })
            .collect();
        v.sort_by_key(|(id, _, since, _)| (*since, *id));
        v
    }

    /// Tells still undelivered to `to` (`coordinator` follows its holder): how many, and the oldest.
    pub fn pending_for(&self, to: &str) -> (usize, Option<DateTime<Utc>>) {
        let who = self.recipient(to);
        let msgs = self.msgs();
        let mine = msgs
            .values()
            .filter(|m| m.to == to || (who.is_some() && self.recipient(&m.to) == who));
        mine.fold((0, None), |(n, old), m| {
            (
                n + 1,
                Some(old.map_or(m.since, |o: DateTime<Utc>| o.min(m.since))),
            )
        })
    }

    pub fn fold<'a>(events: impl IntoIterator<Item = &'a Event>) -> Self {
        let mut s = Self::default();
        for e in events {
            s.apply(e);
        }
        s
    }

    fn resource_mut(&mut self, host: &str, resource: &str) -> &mut Resource {
        self.resources
            .entry(worktree_key(host, resource))
            .or_insert_with(|| Resource {
                host: host.to_string(),
                resource: resource.to_string(),
                holder: None,
                waiting: Vec::new(),
            })
    }

    /// When the `agent.up` `life` (a ULID) was written — an event-id timestamp, no log read.
    /// The epoch for an id that does not parse, so a missing one guards nothing.
    fn ulid_ts(id: &str) -> DateTime<Utc> {
        ulid::Ulid::from_string(id)
            .ok()
            .and_then(|u| DateTime::from_timestamp_millis(u.timestamp_ms() as i64))
            .unwrap_or_default()
    }

    /// The session (`agent.up` id) `agent` is up in, if it is up.
    pub fn session_of(&self, agent: &str) -> Option<String> {
        self.agents
            .get(agent)
            .filter(|a| !a.session.is_empty())
            .map(|a| a.session.clone())
    }

    /// Whether an event naming `session` (an `agent.up` id) is about `agent`'s current session:
    /// one that names none (an older writer) is (#455).
    fn same_session(&self, agent: &str, session: Option<&str>) -> bool {
        session.is_none_or(|s| self.agents.get(agent).is_none_or(|a| a.session == s))
    }

    /// Move one agent's rotation projection if the table lists the move; otherwise change
    /// nothing. Every rotation event writer in this fold goes through here.
    fn rotation_move(&mut self, agent: &str, input: RotationInput) {
        if let Some(to) = self
            .rotations
            .get(agent)
            .and_then(|from| next_rotation(from, &input))
        {
            self.rotations.insert(agent.to_string(), to);
        }
    }

    /// Move one agent's stopped episode if the table lists the move; otherwise change
    /// nothing — the fold's way of refusing an event. A `Running` result drops the row:
    /// `episodes` holds only the stopped.
    fn episode_move(&mut self, agent: &str, input: EpisodeInput) {
        let from = self
            .episodes
            .get(agent)
            .map_or(StopState::Running, |s| StopState::Stopped(s.clone()));
        match next_episode(&from, &input) {
            Some(StopState::Stopped(to)) => {
                self.episodes.insert(agent.to_string(), to);
            }
            Some(StopState::Running) => {
                self.episodes.remove(agent);
            }
            None => {}
        }
        self.serve_old_shape(agent);
    }

    /// Move one agent's stall push/escalation ladder through `stall::next_ladder`; a refused
    /// move changes nothing. `Ladder::None` with no floor (`Gone`) drops the row; one with a
    /// floor stays in `stalls` for the incarnation so a late `agent.stuck` is refused.
    fn stall_move(&mut self, agent: &str, input: crate::stall::LadderInput) {
        let from = self
            .stalls
            .get(agent)
            .cloned()
            .unwrap_or_else(crate::stall::Ladder::empty);
        match crate::stall::next_ladder(&from, &input) {
            Some(crate::stall::Ladder::None { floor: None, .. }) => {
                self.stalls.remove(agent);
            }
            Some(to) => {
                self.stalls.insert(agent.to_string(), to);
            }
            None => {}
        }
    }

    /// Move one agent's never-started lifecycle through `stall::next_never_started`; a refused
    /// move changes nothing. When an up agent has no row yet (a pre-upgrade `/state` or
    /// synthetic test), seed from `Agent` (or `was_started`, captured before `Agent` mutated on
    /// `Working`) before checking the table.
    fn never_started_move(
        &mut self,
        agent: &str,
        was_started: Option<bool>,
        input: crate::stall::NeverStartedInput,
    ) {
        use crate::stall::{NeverStarted, NeverStartedInput};
        let seeded = !self.never_started.contains_key(agent);
        let from = self.never_started.get(agent).cloned().or_else(|| {
            if matches!(
                input,
                NeverStartedInput::Up { .. } | NeverStartedInput::Gone
            ) {
                return None;
            }
            let a = self.agents.get(agent)?;
            let started =
                was_started.unwrap_or_else(|| a.worked.is_some() || a.state == AgentState::Working);
            Some(if started {
                NeverStarted::Started {
                    session: a.session.clone(),
                }
            } else {
                NeverStarted::Waiting {
                    session: a.session.clone(),
                }
            })
        });
        match crate::stall::next_never_started(from.as_ref(), &input) {
            Some(Some(to)) => {
                self.never_started.insert(agent.to_string(), to);
            }
            Some(None) => {
                self.never_started.remove(agent);
            }
            None => {
                // Persist a seeded terminal `Started` row when a pre-upgrade `/state` receives
                // another `Working` event for an agent that already worked.
                if seeded
                    && matches!(input, NeverStartedInput::Worked { .. })
                    && let Some(s @ NeverStarted::Started { .. }) = from
                {
                    self.never_started.insert(agent.to_string(), s);
                }
            }
        }
    }

    /// Whether `agent` is a non-queuing pane with an unread tell rung at least twice: a ring's
    /// brief `working`→`done` flip (#348) must not restart its stall ladder episode.
    fn deaf_flip(&self, agent: &str) -> bool {
        let Some(a) = self.agents.get(agent) else {
            return false;
        };
        if queues_input(a.kind.as_deref()) {
            return false;
        }
        self.unread().into_values().any(|u| {
            u.rings >= 2
                && self.recipient(&u.msg.to) == Some(agent)
                && u.msg.from != agent
                && ![DEADLETTER, UNREAD].contains(&u.msg.kind.as_str())
                && !STATUS_KINDS.contains(&u.msg.kind.as_str())
                && !INFORMATIONAL_KINDS.contains(&u.msg.kind.as_str())
        })
    }

    /// Resolve the up agent on `actor_id`'s host that a host stall/never-started notice names.
    /// New writers carry the full agent id in `reference`; legacy events without `re` carry the
    /// short name and match only when unique among up agents on the writer's own host.
    fn host_notice_agent(
        &self,
        actor_id: &str,
        reference: &str,
        re: Option<&str>,
    ) -> Option<String> {
        if reference.starts_with("agent:") {
            return self
                .agents
                .get(reference)
                .filter(|a| actor_id == format!("host:{}", a.host))
                .map(|_| reference.to_string());
        }
        if re.is_some() {
            return None;
        }
        let host = actor_id.strip_prefix("host:")?;
        let mut matches = self
            .agents
            .iter()
            .filter(|(id, a)| a.host == host && crate::host::short(id) == reference)
            .map(|(id, _)| id.clone());
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    }

    /// Fold a host's `HUNG`/`STALLED`/`ESCALATED`/`QUOTA`/`SPAWN-FAILED`/`NEVER_STARTED` tell
    /// into the stall ladder or never-started state machine.
    fn host_stall_notice(
        &mut self,
        actor_id: &str,
        msg_id: &str,
        d: &MsgSent,
        re: Option<&str>,
        ts: DateTime<Utc>,
    ) {
        if d.kind == "SPAWN-FAILED"
            && !d.reference.starts_with("agent:")
            && !(re.is_none() && d.text.contains("never reached working"))
        {
            return;
        }
        let Some(agent) = self.host_notice_agent(actor_id, &d.reference, re) else {
            return;
        };
        let to = self.recipient(&d.to).unwrap_or(&d.to).to_string();
        let session = re.map(str::to_string);
        match d.kind.as_str() {
            "HUNG" | "STALLED" => self.stall_move(
                &agent,
                crate::stall::LadderInput::Push {
                    session,
                    to,
                    at: ts,
                    msg_id: msg_id.to_string(),
                },
            ),
            "ESCALATED" => self.stall_move(
                &agent,
                crate::stall::LadderInput::Escalate {
                    session,
                    to,
                    at: ts,
                    msg_id: msg_id.to_string(),
                },
            ),
            "QUOTA" => self.never_started_move(
                &agent,
                None,
                crate::stall::NeverStartedInput::QuotaTold {
                    session,
                    notice: crate::stall::Notice {
                        to,
                        at: ts,
                        msg_id: msg_id.to_string(),
                    },
                },
            ),
            "SPAWN-FAILED" => self.never_started_move(
                &agent,
                None,
                crate::stall::NeverStartedInput::RequesterTold {
                    session,
                    notice: crate::stall::Notice {
                        to,
                        at: ts,
                        msg_id: msg_id.to_string(),
                    },
                },
            ),
            "NEVER_STARTED" => self.never_started_move(
                &agent,
                None,
                crate::stall::NeverStartedInput::LeadTold {
                    session,
                    notice: crate::stall::Notice {
                        to,
                        at: ts,
                        msg_id: msg_id.to_string(),
                    },
                },
            ),
            _ => {}
        }
    }

    /// Record the recipient host's first `msg.delivered` against the standing stall push or
    /// escalation that matches `msg_id`.
    fn stall_delivered(&mut self, msg_id: &str, to: &str, at: DateTime<Utc>) {
        let Some(agent) = self
            .stalls
            .iter()
            .find_map(|(id, l)| (l.current_msg_id() == Some(msg_id)).then(|| id.clone()))
        else {
            return;
        };
        self.stall_move(
            &agent,
            crate::stall::LadderInput::Delivered {
                msg_id: msg_id.to_string(),
                to: to.to_string(),
                at,
            },
        );
    }

    fn serve_old_shape(&mut self, agent: &str) {
        let stop = self.episodes.get(agent);
        match stop.filter(|s| s.recorded) {
            Some(s) => {
                let row = Stuck {
                    cause: s.cause.kind(),
                    detail: s.detail.clone(),
                    until: s.cause.until(),
                    since: s.since,
                };
                self.stuck.insert(agent.to_string(), row);
            }
            None => {
                self.stuck.remove(agent);
            }
        }
        match stop.and_then(|s| s.program.as_ref()) {
            Some(p) => {
                // The cause's tag is the signal's name.
                let tag = serde_json::to_value(p.cause).ok();
                let row = Signal {
                    signal: tag
                        .as_ref()
                        .and_then(|v| v["cause"].as_str())
                        .unwrap_or_default()
                        .to_string(),
                    detail: Some(p.detail.clone()).filter(|d| !d.is_empty()),
                    program: p.name.clone(),
                    since: p.since,
                };
                self.signals.insert(agent.to_string(), row);
            }
            None => {
                self.signals.remove(agent);
            }
        }
    }

    /// Why the hub refuses `task` to `agent` when `by` assigns it: one implementer, one PR
    /// (#457), unless its lead says otherwise. An implementer that already sent a `READY` this
    /// incarnation (`delivered`) gets no task it does not own, except from its lead chain or the
    /// root coordinator: whether one PR or several is faster is the lead's call (qaf456). The
    /// sequencer and the fold use this same rule.
    pub fn refuses_assignment(&self, agent: &str, task: &str, by: &str) -> Option<String> {
        let d = self.delivered.get(agent)?;
        let implementer = self
            .roles
            .get(agent)
            .is_some_and(|r| r.level == crate::event::Level::Implementer);
        let owns = self.tasks.get(task).and_then(|t| t.owner_or_last_owner()) == Some(agent);
        let lead = self.chain(agent).contains(&by)
            || self
                .roles
                .get(by)
                .is_some_and(|r| r.level == crate::event::Level::RootCoordinator)
            // A handoff's host moves the work the replacement inherited with the READY (#477).
            || self.replaced_by(agent, by).next().is_some();
        (implementer && !owns && !lead).then(|| {
            format!(
                "{agent} is an implementer that already delivered ({}): one implementer, one PR; \
                 only its lead or the coordinator may give it more, else spawn a fresh one",
                d.what
            )
        })
    }

    /// Whether `by` is the host of a spawn of `agent` that replaces `old` (#474): it may move
    /// `old`'s tasks to `agent`.
    pub fn takes_over(&self, agent: &str, old: &str, by: &str) -> bool {
        self.replaced_by(agent, by).any(|r| r == old)
    }

    /// The agents a spawn of `agent` whose host is `by` replaces (#474).
    pub fn replaced_by<'a>(&'a self, agent: &'a str, by: &'a str) -> impl Iterator<Item = &'a str> {
        self.spawns.values().filter_map(move |s| {
            (s.request.agent == agent && by == format!("host:{}", s.request.host))
                .then_some(s.request.replaces.as_deref())
                .flatten()
                .map(|r| self.replaced_agent(r))
        })
    }

    /// The newest agent whose successful spawn replaced `agent`, written by the host it names.
    /// The spawn result is the handoff point: an `agent.up` its brief reached before the spawn
    /// then failed moves nothing.
    fn successful_replacement_spawn_of(&self, agent: &str) -> Option<&Spawn> {
        self.spawns
            .values()
            .filter(|sp| {
                sp.request
                    .replaces
                    .as_deref()
                    .is_some_and(|r| self.replaced_agent(r) == agent)
                    && sp.by == format!("host:{}", sp.request.host)
                    && sp.result().is_some_and(|r| r.ok)
            })
            .max_by_key(|sp| sp.since)
    }

    fn successful_replacement_of(&self, agent: &str) -> Option<&str> {
        self.successful_replacement_spawn_of(agent)
            .map(|sp| sp.request.agent.as_str())
    }

    /// The agent holding `task`, if the task is assigned and still open.
    pub fn owner_of(&self, task: &str) -> Option<&str> {
        self.tasks.get(task)?.owner()
    }

    /// Who may write an owned task's state or release it: the owner, its lead chain, or the
    /// root coordinator. A host's special right is limited to a handoff assignment.
    fn may_write_task(&self, actor: &str, owner: &str) -> bool {
        actor == owner
            || self.chain(owner).contains(&actor)
            || self
                .roles
                .get(actor)
                .is_some_and(|r| r.level == Level::RootCoordinator)
    }

    /// Whether a state or release event names the task's current ownership attempt. Events from
    /// before attempts existed carry no `re`; for those the actor check is the only guard.
    fn current_attempt(e: &Event, phase: &TaskPhase) -> bool {
        let current = match phase {
            TaskPhase::Owned { assignment, .. } | TaskPhase::Orphaned { assignment, .. } => {
                Some(assignment.as_str())
            }
            _ => None,
        };
        e.re.as_deref().is_none_or(|re| Some(re) == current)
    }

    /// The one task-ownership transition table. `Ok` is the next phase (often unchanged);
    /// `Err` is a move the table does not list, and the fold leaves the task exactly as it was.
    fn next_task(&self, current: &TaskPhase, mv: TaskMove<'_>) -> Result<TaskPhase, String> {
        self.next_task_mode(current, mv, false)
    }

    fn next_task_mode(
        &self,
        current: &TaskPhase,
        mv: TaskMove<'_>,
        strict_attempts: bool,
    ) -> Result<TaskPhase, String> {
        if let TaskMove::OwnerEnded(agent) = mv {
            return Ok(match current {
                TaskPhase::Owned {
                    owner,
                    assignment,
                    sub,
                    ..
                } if owner == agent => TaskPhase::Orphaned {
                    last_owner: owner.clone(),
                    assignment: assignment.clone(),
                    sub: *sub,
                },
                _ => current.clone(),
            });
        }
        let TaskMove::Event(e) = mv else {
            unreachable!()
        };
        let actor = e.actor.id.as_str();
        let Body::Known(body) = &e.body else {
            return Ok(current.clone());
        };
        // Ownership writes before attempts existed carry no `re`. The fold keeps those already
        // sequenced writes under the writer rules of their time; in a modern log a missing `re`
        // is either such history or a write the sequencer already checked. Actor and one-PR
        // checks still apply to every modern attempt-carrying event.
        let legacy = !strict_attempts && e.re.is_none();
        if matches!(body, Known::TaskUnassigned(_) | Known::TaskState(_)) {
            let release = matches!(body, Known::TaskUnassigned(_));
            let attempt = match current {
                TaskPhase::Owned { assignment, .. } | TaskPhase::Orphaned { assignment, .. } => {
                    Some(assignment.as_str())
                }
                _ => None,
            };
            if strict_attempts && e.re.is_none() && attempt.is_some_and(|a| a != LEGACY_ASSIGNMENT)
            {
                return Err(if release {
                    "the release must name the current assignment".into()
                } else {
                    "the state change must name the current assignment".into()
                });
            }
            if !Self::current_attempt(e, current) {
                return Err(if release {
                    "the release names an older assignment".into()
                } else {
                    "the state change names an older assignment".into()
                });
            }
        }
        match body {
            Known::TaskAssigned(d) => {
                if !legacy
                    && let Some(why) = self.refuses_assignment(
                        &d.agent,
                        e.task.as_deref().unwrap_or_default(),
                        actor,
                    )
                {
                    return Err(why);
                }
                let owned = |sub| TaskPhase::Owned {
                    owner: d.agent.clone(),
                    assignment: e.id.clone(),
                    assigned_at: e.ts,
                    sub,
                };
                match current {
                    TaskPhase::Queued => Ok(owned(OpenTaskState::Working)),
                    TaskPhase::Orphaned {
                        assignment,
                        sub,
                        last_owner,
                    } => {
                        if strict_attempts
                            && assignment != LEGACY_ASSIGNMENT
                            && self.takes_over(&d.agent, last_owner, actor)
                            && e.re.is_none()
                        {
                            Err("the takeover must name the current assignment".into())
                        } else if e.re.as_deref().is_some_and(|re| re != assignment) {
                            Err("the claim names an older assignment".into())
                        } else {
                            Ok(owned(*sub))
                        }
                    }
                    TaskPhase::Finished { terminal, .. } => {
                        if self.replaced_by(&d.agent, actor).next().is_some() {
                            Err("a handoff does not reopen a finished task".into())
                        } else if terminal
                            .as_deref()
                            .is_some_and(|t| e.re.as_deref() == Some(t))
                            || (e.re.is_none() && !strict_attempts)
                        {
                            Ok(owned(OpenTaskState::Working))
                        } else {
                            Err("the reclaim must name the terminal state it reopens".into())
                        }
                    }
                    TaskPhase::Owned {
                        owner,
                        assignment,
                        sub,
                        ..
                    } => {
                        if !self.takes_over(&d.agent, owner, actor) {
                            Err(format!(
                                "{} is already assigned to {owner}",
                                e.task.as_deref().unwrap_or("task")
                            ))
                        } else if strict_attempts
                            && assignment != LEGACY_ASSIGNMENT
                            && e.re.is_none()
                        {
                            Err("the takeover must name the current assignment".into())
                        } else if e.re.as_deref().is_some_and(|re| re != assignment) {
                            Err("the takeover names an older assignment".into())
                        } else {
                            Ok(owned(*sub))
                        }
                    }
                }
            }
            Known::TaskUnassigned(_) => match current {
                TaskPhase::Owned {
                    owner,
                    assignment,
                    sub,
                    ..
                } => {
                    if !legacy && !self.may_write_task(actor, owner) {
                        Err(format!("{actor} does not own the task and is not its lead"))
                    } else {
                        Ok(TaskPhase::Orphaned {
                            last_owner: owner.clone(),
                            assignment: assignment.clone(),
                            sub: *sub,
                        })
                    }
                }
                // Releasing what is already ownerless is idempotent: the orphan sweep writes the
                // release before its cancel without depending on which shape the corpse has.
                TaskPhase::Queued | TaskPhase::Orphaned { .. } => Ok(current.clone()),
                TaskPhase::Finished { .. } => Err("a finished task has no owner to release".into()),
            },
            Known::TaskState(d) => {
                let outcome = match d.state {
                    TaskState::Completed => Some(TaskOutcome::Completed),
                    TaskState::Failed => Some(TaskOutcome::Failed),
                    TaskState::Canceled => Some(TaskOutcome::Canceled),
                    _ => None,
                };
                match current {
                    TaskPhase::Owned {
                        owner,
                        assignment,
                        assigned_at,
                        ..
                    } => {
                        if !legacy && !self.may_write_task(actor, owner) {
                            Err(format!("{actor} does not own the task and is not its lead"))
                        } else {
                            let owned = |sub| TaskPhase::Owned {
                                owner: owner.clone(),
                                assignment: assignment.clone(),
                                assigned_at: *assigned_at,
                                sub,
                            };
                            match d.state {
                                TaskState::Working => Ok(owned(OpenTaskState::Working)),
                                TaskState::InputRequired => Ok(owned(OpenTaskState::InputRequired)),
                                TaskState::Submitted => {
                                    Err("an owned task cannot go back to submitted".into())
                                }
                                TaskState::Completed | TaskState::Failed | TaskState::Canceled => {
                                    Ok(TaskPhase::Finished {
                                        outcome: outcome.expect("terminal state"),
                                        last_owner: Some(owner.clone()),
                                        by: actor.to_string(),
                                        assignment: Some(assignment.clone()),
                                        terminal: Some(e.id.clone()),
                                    })
                                }
                            }
                        }
                    }
                    TaskPhase::Orphaned {
                        assignment,
                        last_owner,
                        ..
                    } => {
                        if let Some(outcome) = outcome {
                            // The last owner's late finish still lands (its pane may have closed
                            // first); nobody outside its lead chain closes the work it left.
                            if !legacy && !self.may_write_task(actor, last_owner) {
                                Err(format!("{actor} did not own the task and is not its lead"))
                            } else {
                                Ok(TaskPhase::Finished {
                                    outcome,
                                    last_owner: Some(last_owner.clone()),
                                    by: actor.to_string(),
                                    assignment: Some(assignment.clone()),
                                    terminal: Some(e.id.clone()),
                                })
                            }
                        } else {
                            Err("an ownerless task has no owner to report progress".into())
                        }
                    }
                    TaskPhase::Queued => match d.state {
                        TaskState::Submitted => Ok(current.clone()),
                        TaskState::Completed | TaskState::Failed | TaskState::Canceled => {
                            Ok(TaskPhase::Finished {
                                outcome: outcome.expect("terminal state"),
                                last_owner: None,
                                by: actor.to_string(),
                                assignment: None,
                                terminal: Some(e.id.clone()),
                            })
                        }
                        _ => Err("a queued task must be claimed before it can work".into()),
                    },
                    TaskPhase::Finished { .. } => {
                        Err("a finished task changes only by a new task.assigned".into())
                    }
                }
            }
            _ => Ok(current.clone()),
        }
    }

    /// The task move this event would make, or why it is refused. A task that does not exist
    /// starts only at its assignment; a state, release, dependency or handoff write about one
    /// is no sighting.
    fn checked_task_move_mode(
        &self,
        e: &Event,
        strict_attempts: bool,
    ) -> Option<Result<TaskPhase, String>> {
        if !matches!(
            e.body,
            Body::Known(
                Known::TaskAssigned(_)
                    | Known::TaskUnassigned(_)
                    | Known::TaskState(_)
                    | Known::DepAdded(_)
                    | Known::DepRemoved(_)
                    | Known::Handoff(_)
            )
        ) {
            return None;
        }
        let id = e.task.as_deref()?;
        if !self.tasks.contains_key(id) && !matches!(e.body, Body::Known(Known::TaskAssigned(_))) {
            return Some(Err(format!("no task {id}")));
        }
        let queued = TaskPhase::Queued;
        let current = self.tasks.get(id).map(|t| &t.phase).unwrap_or(&queued);
        Some(self.next_task_mode(current, TaskMove::Event(e), strict_attempts))
    }

    fn checked_task_move(&self, e: &Event) -> Option<Result<TaskPhase, String>> {
        self.checked_task_move_mode(e, false)
    }

    /// Why the sequencer refuses this task event, when it does. The fold uses the same table and
    /// drops the same move instead of re-deciding it differently; only sequencing is stricter
    /// about new takeovers that omit the attempt, so a pre-attempt log still folds as written.
    pub fn refuses_task_event(&self, e: &Event) -> Option<String> {
        self.checked_task_move_mode(e, true)?.err()
    }

    /// The leads above `id`, nearest first, following declared roles; a cycle ends the walk.
    pub fn chain(&self, id: &str) -> Vec<&str> {
        let mut out: Vec<&str> = Vec::new();
        let mut at = self.roles.get(id).and_then(|r| r.lead.as_deref());
        while let Some(lead) = at {
            if out.contains(&lead) {
                break;
            }
            out.push(lead);
            at = self.roles.get(lead).and_then(|r| r.lead.as_deref());
        }
        out
    }

    /// #460: `id`'s last turn failed on its account (login expired, billing, org): its
    /// `account` stop stands and it has not worked since. It waits on a human, not on work.
    pub fn stopped_on_account(&self, id: &str) -> bool {
        self.episodes
            .get(id)
            .and_then(|e| e.program.as_ref())
            .filter(|p| p.cause == EpisodeCause::Account)
            .is_some_and(|e| {
                self.agents
                    .get(id)
                    .is_some_and(|a| a.worked.is_none_or(|w| e.since >= w))
            })
    }

    /// The agents up that report to `id`, by declared role; a report that is down is not listed.
    pub fn reports(&self, id: &str) -> Vec<&String> {
        self.roles
            .iter()
            .filter(|(k, r)| r.lead.as_deref() == Some(id) && self.agents.contains_key(k))
            .map(|(k, _)| k)
            .collect()
    }

    /// The up agent holding the root-coordinator role; of several, the latest declared, so a
    /// handover is followed even before the old holder drops its role.
    pub fn coordinator(&self) -> Option<&str> {
        self.roles
            .iter()
            .filter(|(id, r)| r.level == Level::RootCoordinator && self.agents.contains_key(id))
            .max_by_key(|(_, r)| r.since)
            .map(|(id, _)| id.as_str())
    }

    /// The newest root-coordinator role holder, up or down. Rotation recovery needs the id even
    /// when the failed rotation is exactly why no coordinator is up.
    pub fn root_coordinator_holder(&self) -> Option<&str> {
        self.roles
            .iter()
            .filter(|(_, r)| r.level == Level::RootCoordinator)
            .max_by_key(|(_, r)| r.since)
            .map(|(id, _)| id.as_str())
    }

    /// The agent a `msg.sent` to `to` goes to now: `coordinator` is the role's current holder.
    pub fn recipient<'a>(&'a self, to: &'a str) -> Option<&'a str> {
        match to {
            COORDINATOR => self.coordinator(),
            _ => Some(to),
        }
    }

    /// `id`'s lead in the tree: its declared role's lead, else its spawn record's
    /// (`spawn::lead_of`, which falls back to `coordinator`). A requester pane that is
    /// itself outside the fleet — an agent id with no role and no spawn — acts for the
    /// coordinator: the spawn joins the tree under it.
    fn tree_lead(&self, id: &str) -> Option<String> {
        if let Some(l) = self.roles.get(id).and_then(|r| r.lead.as_deref()) {
            return Some(l.to_string());
        }
        let l = crate::spawn::lead_of(self.spawn_of(id)?);
        if l != COORDINATOR && !self.roles.contains_key(&l) && self.spawn_of(&l).is_none() {
            return Some(COORDINATOR.into());
        }
        Some(l)
    }

    /// Who a fleet-initiated outcome tell (`SPAWN-FAILED` and the like) goes to: `by` itself,
    /// unless it is an up pane outside the tree — the fleet never rings that on its own,
    /// the coordinator hears instead. A `by` that is no agent id is the coordinator's too.
    pub fn outcome_recipient(&self, by: &str) -> String {
        if crate::event::is_agent_id(by) && !self.outside_tree(by) {
            by.to_string()
        } else {
            COORDINATOR.into()
        }
    }

    /// In the fleet tree: a root-coordinator role holder, or an agent whose lead chain —
    /// declared role's lead, else its spawn record's — reaches one. A pane `agent.up` with
    /// no spawn record and no role, or one whose chain dead-ends short of the root, is
    /// outside it: never in a broadcast audience and never rung on the fleet's own
    /// initiative — see `outside_tree`.
    pub fn in_tree(&self, id: &str) -> bool {
        let mut seen: Vec<String> = vec![id.to_string()];
        let mut at = id.to_string();
        loop {
            if at == COORDINATOR
                || self
                    .roles
                    .get(&at)
                    .is_some_and(|r| r.level == Level::RootCoordinator)
            {
                return true;
            }
            let Some(next) = self.tree_lead(&at) else {
                return false;
            };
            if seen.contains(&next) {
                return false;
            }
            seen.push(next.clone());
            at = next;
        }
    }

    /// An up pane outside the fleet tree (`in_tree`): no broadcast audience may name it and
    /// no fleet nudge (a digest, an unread retransmit, an IDLE/SLOW/STALLED push or a lock
    /// notice) may ring it; only a `tell` that names it reaches it.
    pub fn outside_tree(&self, id: &str) -> bool {
        self.agents.contains_key(id) && !self.in_tree(id)
    }

    /// The latest `spawn.requested` for `agent`, with its request id, if the fleet spawned it.
    pub fn spawn_entry_of(&self, agent: &str) -> Option<(&String, &Spawn)> {
        self.spawns
            .iter()
            .filter(|(_, s)| s.request.agent == agent)
            .max_by_key(|(_, s)| s.since)
    }

    /// The latest `spawn.requested` for `agent`, if the fleet spawned it.
    pub fn spawn_of(&self, agent: &str) -> Option<&Spawn> {
        self.spawn_entry_of(agent).map(|(_, s)| s)
    }

    /// The spawn a handoff's `replaces` names. Since #640 that is the replaced incarnation's
    /// spawn request id; events written before it name the agent id, and resolve to its latest
    /// spawn.
    pub fn replacement_target(&self, replaces: &str) -> Option<(&String, &Spawn)> {
        if let Some((id, sp)) = self.spawns.get_key_value(replaces) {
            return Some((id, sp));
        }
        self.spawn_entry_of(replaces)
    }

    /// The agent id a handoff's `replaces` refers to: through its spawn id on #640 events,
    /// or the legacy value itself, which already was the agent id.
    pub fn replaced_agent<'a>(&'a self, replaces: &'a str) -> &'a str {
        self.replacement_target(replaces)
            .map(|(_, sp)| sp.request.agent.as_str())
            .unwrap_or(replaces)
    }

    fn replacement_target_before(
        &self,
        replaces: &str,
        before: DateTime<Utc>,
    ) -> Option<(&String, &Spawn)> {
        if let Some((id, sp)) = self.spawns.get_key_value(replaces)
            && sp.since <= before
        {
            return Some((id, sp));
        }
        self.spawns
            .iter()
            .filter(|(_, s)| s.request.agent == replaces && s.since <= before)
            .max_by_key(|(_, s)| s.since)
    }

    /// Whether the hub must refuse this `spawn.requested` under the handoff table (#640).
    /// Like the ownership writes, the check runs under the hub lock, making the check and the
    /// append one step.
    pub fn refuses_handoff_request(&self, e: &Event) -> Option<String> {
        let crate::event::Body::Known(Known::SpawnRequested(d)) = &e.body else {
            return None;
        };
        let replaces = d.replaces.as_deref()?;
        let Some((_, target)) = self.replacement_target(replaces) else {
            return Some(format!("handoff target {replaces} has no spawn record"));
        };
        let input = crate::handoff::Input::Request {
            spawn: e.id.clone(),
            to: d.profile.clone(),
            why: d.handoff.unwrap_or(crate::handoff::Why::Manual),
            at: e.ts,
        };
        if crate::handoff::next(&target.handoff, &input).is_some() {
            None
        } else {
            Some(format!(
                "{} already has a replacement {:?}",
                target.request.agent, target.handoff
            ))
        }
    }

    /// The profile the latest `spawn.requested` for `agent` named, for cap counting.
    pub fn profile_of(&self, agent: &str) -> Option<&str> {
        self.spawn_of(agent).map(|s| s.request.profile.as_str())
    }

    /// The agent that reported `READY` for `<repo>#<pr>`: its implementer — a plain worker,
    /// never a lead, a root or the PR's reviewer. The PR lifecycle binds the first candidate's
    /// READY and keeps it until `merge.done`; ordinary later tells cannot erase it.
    pub fn implementer_of(&self, repo: &str, pr: u64) -> Option<&str> {
        self.open_pr(repo, pr)?.implementer.as_deref()
    }

    /// The open lifecycle of `<repo>#<pr>`, absent before its first lifecycle event and after
    /// `merge.done` ends it.
    pub fn open_pr(&self, repo: &str, pr: u64) -> Option<&crate::pr_lifecycle::OpenPr> {
        match self.prs.get(&Self::verdict_key(repo, pr)) {
            Some(crate::pr_lifecycle::PrLifecycle::Open(open)) => Some(open),
            _ => None,
        }
    }

    /// Whether `merge.done` ended this `<repo>#<pr>` key. Terminal lifecycle state is the only
    /// done set: late verdicts or READYs cannot resurrect entries beside it.
    pub fn pr_ended(&self, key: &str) -> bool {
        matches!(
            self.prs.get(key),
            Some(crate::pr_lifecycle::PrLifecycle::Ended(_))
        )
    }

    /// The canonical verdict state of `<repo>#<pr>`, while the PR lifecycle is open.
    pub fn verdict_of(&self, repo: &str, pr: u64) -> Option<&crate::pr_lifecycle::VerdictState> {
        Some(&self.open_pr(repo, pr)?.verdict)
    }

    /// The spawn's `why` and its task's title, lower case.
    fn spawn_text(&self, sp: &Spawn) -> String {
        let title = self
            .tasks
            .get(&crate::review::task_of(sp))
            .map(|t| t.title.as_str())
            .unwrap_or_default();
        format!("{}\n{}", sp.request.why, title).to_ascii_lowercase()
    }

    /// Whether `sp` is a reviewer spawn for `<repo>#<pr>`: one a host made (`review::serve`),
    /// its text naming `<repo>#<pr>`; or one a lead or root (by level) asked for with the
    /// `reviewer` profile in the PR's repo and its host answered ok, its text naming `#<pr>`
    /// (#516).
    fn reviews_pr(&self, sp: &Spawn, repo: &str, pr: u64) -> bool {
        let text = self.spawn_text(sp);
        if crate::review::made(sp) {
            return sp.result().is_some_and(|r| r.ok)
                && text.contains(&format!("{}#{pr}", repo.to_ascii_lowercase()));
        }
        let names = text
            .match_indices(&format!("#{pr}"))
            .any(|(i, m)| !text[i + m.len()..].starts_with(|c: char| c.is_ascii_digit()));
        sp.request.profile == "reviewer"
            && sp.result().is_some_and(|r| r.ok)
            && sp.request.repo.eq_ignore_ascii_case(repo)
            && self.lead_or_root(&sp.by)
            && names
    }

    /// The newest reviewer spawn for `<repo>#<pr>` that made `agent` (`reviews_pr`).
    pub fn reviewer_of(&self, repo: &str, pr: u64, agent: &str) -> Option<&Spawn> {
        self.spawns
            .values()
            .filter(|sp| sp.request.agent == agent && self.reviews_pr(sp, repo, pr))
            .max_by_key(|sp| sp.since)
    }

    /// The `<repo>#<pr>` key `verdicts` keeps a verdict under: repo slugs are
    /// case-insensitive, so one written as `O/R#7` is the one `o/r#7` reads.
    pub fn verdict_key(repo: &str, pr: u64) -> String {
        format!("{}#{pr}", repo.to_ascii_lowercase())
    }

    /// Whether `id` holds a lead or root role (implementation-lead, domain-lead,
    /// root-coordinator).
    fn lead_or_root(&self, id: &str) -> bool {
        matches!(
            self.roles.get(id).map(|r| r.level),
            Some(
                crate::event::Level::ImplementationLead
                    | crate::event::Level::DomainLead
                    | crate::event::Level::RootCoordinator
            )
        )
    }

    /// Whether `id` already held a lead or root role at `at`. A later promotion must not
    /// authorize evidence written before it, however early the events fold.
    fn lead_or_root_before(&self, id: &str, at: DateTime<Utc>) -> bool {
        self.roles.get(id).is_some_and(|r| {
            r.since <= at
                && matches!(
                    r.level,
                    crate::event::Level::ImplementationLead
                        | crate::event::Level::DomainLead
                        | crate::event::Level::RootCoordinator
                )
        })
    }

    /// The lead chain as it was knowable at `at`: every role edge must already have been
    /// declared then. A later role rewrite fails closed rather than laundering old evidence.
    fn chain_before(&self, id: &str, at: DateTime<Utc>) -> Vec<&str> {
        let mut out: Vec<&str> = Vec::new();
        let mut next = self
            .roles
            .get(id)
            .filter(|r| r.since <= at)
            .and_then(|r| r.lead.as_deref());
        while let Some(lead) = next {
            if out.contains(&lead) {
                break;
            }
            out.push(lead);
            next = self
                .roles
                .get(lead)
                .filter(|r| r.since <= at)
                .and_then(|r| r.lead.as_deref());
        }
        out
    }

    /// Whether `sp` was already proved a reviewer spawn for `<repo>#<pr>` at `at`: its ok
    /// answer is timestamped no later than that, and a legacy lead/root spawn's writer already
    /// held the authorizing role then.
    fn reviews_pr_before(&self, sp: &Spawn, repo: &str, pr: u64, at: DateTime<Utc>) -> bool {
        let proved = sp.result().is_some_and(|r| r.ok)
            && sp.answered().is_some_and(|answered| answered <= at);
        if !proved {
            return false;
        }
        let text = self.spawn_text(sp);
        if crate::review::made(sp) {
            return text.contains(&format!("{}#{pr}", repo.to_ascii_lowercase()));
        }
        let names = text
            .match_indices(&format!("#{pr}"))
            .any(|(i, m)| !text[i + m.len()..].starts_with(|c: char| c.is_ascii_digit()));
        sp.request.profile == "reviewer"
            && sp.request.repo.eq_ignore_ascii_case(repo)
            && self.lead_or_root_before(&sp.by, at)
            && names
    }

    /// The newest reviewer spawn for `<repo>#<pr>` at `sha` already proved at `at`.
    fn reviewer_spawn_before(
        &self,
        repo: &str,
        pr: u64,
        sha: &str,
        at: DateTime<Utc>,
    ) -> Option<&Spawn> {
        let sha8 = &sha[..8.min(sha.len())].to_ascii_lowercase();
        self.spawns
            .values()
            .filter(|sp| {
                self.reviews_pr_before(sp, repo, pr, at)
                    && self.spawn_text(sp).contains(sha8.as_str())
            })
            .max_by_key(|sp| sp.since)
    }

    /// The profile, repository and lead evidence a worker's spawn and role currently prove for
    /// its durable READY. The lifecycle keeps them because the spawn record prunes first.
    fn ready_context(&self, worker: &str) -> (Option<String>, Option<String>, Option<String>) {
        let spawn = crate::spawn::find_spawn(self, worker);
        (
            self.profile_of(worker).map(str::to_string),
            spawn.map(|sp| sp.request.repo.clone()),
            self.roles
                .get(worker)
                .and_then(|r| r.lead.clone())
                .or_else(|| spawn.and_then(|sp| sp.request.lead.clone()))
                .or_else(|| spawn.map(|sp| sp.by.clone())),
        )
    }

    /// Whether `id` may bind as `<repo>#<pr>`'s implementer: a plain worker — no lead or
    /// root role, and not the PR's reviewer (`reviews_pr`).
    fn implementer_candidate(&self, repo: &str, pr: u64, id: &str) -> bool {
        let lifecycle_reviewer = self.open_pr(repo, pr).is_some_and(|open| {
            use crate::pr_lifecycle::ReviewState;
            match &open.review {
                ReviewState::Requested { reviewer, .. } | ReviewState::Running { reviewer, .. } => {
                    reviewer == id
                }
                _ => false,
            }
        });
        !self.lead_or_root(id) && !lifecycle_reviewer && self.reviewer_of(repo, pr, id).is_none()
    }

    /// Why a `review.verdict` written by `writer` does not count for `<repo>#<pr>` at `sha`:
    /// the writer is the PR's own implementer, or neither the reviewer spawned for
    /// it at this sha nor a lead or root (the implementer's chain, or a domain-lead or
    /// root-coordinator anywhere). `None` when it counts. A `CHANGES` is a veto — anyone's
    /// counts — so a refused writer can never lose the right to stop a merge.
    fn verdict_refused(
        &self,
        writer: &str,
        d: &crate::event::ReviewVerdict,
        at: DateTime<Utc>,
    ) -> Option<String> {
        if d.verdict == crate::event::Verdict::Changes {
            return None;
        }
        let implementer = self.implementer_of(&d.repo, d.pr);
        let predecessor = self
            .open_pr(&d.repo, d.pr)
            .is_some_and(|open| open.implementer_predecessors.iter().any(|i| i == writer));
        // The implementer check decides before rank or a reviewer spawn does: a lead who took
        // the work over is not independent of it, and a spawn that names the implementer its own
        // reviewer is a degenerate self-review. A handoff predecessor is still an implementer of
        // the same work, never newly independent of it.
        if implementer == Some(writer) || predecessor {
            return Some(format!("{writer} is {}#{}'s implementer", d.repo, d.pr));
        }
        if self.lead_or_root_before(writer, at) {
            return None;
        }
        let spawn_proved_at_verdict = self
            .reviewer_spawn_before(&d.repo, d.pr, &d.sha, at)
            .is_some();
        let lifecycle_reviewer = self.open_pr(&d.repo, d.pr).is_some_and(|open| {
            use crate::pr_lifecycle::{ReviewState, same_sha};
            match &open.review {
                ReviewState::Running {
                    sha,
                    reviewer,
                    since,
                    ..
                } => {
                    reviewer == writer
                        && same_sha(sha, &d.sha)
                        && *since <= at
                        && spawn_proved_at_verdict
                }
                ReviewState::Reviewed {
                    sha,
                    by: reviewer,
                    at: posted,
                    ..
                } => {
                    reviewer == writer
                        && same_sha(sha, &d.sha)
                        && *posted <= at
                        && self
                            .reviewer_spawn_before(&d.repo, d.pr, &d.sha, *posted)
                            .is_some()
                }
                _ => false,
            }
        });
        if lifecycle_reviewer
            || self
                .reviewer_spawn_before(&d.repo, d.pr, &d.sha, at)
                .is_some_and(|sp| sp.request.agent == writer)
            || implementer.is_some_and(|i| self.chain_before(i, at).contains(&writer))
        {
            return None;
        }
        Some(format!(
            "{writer} is no reviewer, lead or root for {}#{}",
            d.repo, d.pr
        ))
    }

    /// Whether `writer` may write the `ask.withdrawn` for `ask`: it is the asker, sits on the
    /// asker's lead chain, or holds the root-coordinator role; a host's escalation, any host or
    /// the root coordinator.
    /// The hub refuses anyone else.
    pub fn may_withdraw(&self, writer: &str, ask: &Ask) -> bool {
        let root = self
            .roles
            .get(writer)
            .is_some_and(|r| r.level == Level::RootCoordinator);
        // A host's escalation is the root's host's to withdraw, and the root may have moved.
        if ask.by.starts_with("host:") {
            return root || writer.starts_with("host:");
        }
        writer == ask.by || self.chain(&ask.by).contains(&writer) || root
    }

    /// Whether `actor` may keep a process for `owner`, wherever either pane is.
    fn may_keep(&self, actor: &str, owner: &str) -> bool {
        use crate::event::Level;
        self.agents.contains_key(actor)
            && self.agents.contains_key(owner)
            && (actor == owner
                || self.chain(owner).contains(&actor)
                || matches!(
                    self.roles.get(actor).map(|r| r.level),
                    Some(Level::DomainLead | Level::RootCoordinator)
                ))
    }

    /// Every process-attempt proof record. The map itself stays inside the reducer so the
    /// transition table is the only production writer.
    #[cfg(test)]
    pub fn proof_records(&self) -> impl Iterator<Item = &ProcProof> {
        self.proofs.values()
    }

    /// The proof record of one `<host>:<pid>` process attempt.
    pub fn proof(&self, host: &str, pid: u32) -> Option<&ProcProof> {
        self.proofs.get(&format!("{host}:{pid}"))
    }

    /// The scan proof record of `<host>:<pid>`, whether killable or report-only.
    pub fn orphan(&self, host: &str, pid: u32) -> Option<&Orphan> {
        self.proof(host, pid).and_then(ProcProof::orphan)
    }

    /// The keep record of `<host>:<pid>`, when that is the proof state.
    pub fn keep(&self, host: &str, pid: u32) -> Option<&Kept> {
        self.proof(host, pid).and_then(ProcProof::kept)
    }

    /// The service record of `<host>:<pid>`, when that is the proof state.
    #[cfg(test)]
    pub fn service(&self, host: &str, pid: u32) -> Option<&Service> {
        self.proof(host, pid).and_then(ProcProof::service)
    }

    /// Test fixtures may place a scan proof directly; production writes use `write_proof`.
    #[cfg(test)]
    pub(crate) fn insert_test_orphan(&mut self, orphan: Orphan) {
        let host = orphan.host.clone();
        let pid = orphan.pid;
        let at = orphan.since;
        self.proofs.insert(
            format!("{host}:{pid}"),
            ProcProof {
                host,
                pid,
                at,
                state: crate::proof::ProofState::Orphan(orphan),
            },
        );
    }

    /// Test fixtures may place a report-only scan proof directly.
    #[cfg(test)]
    pub(crate) fn insert_test_report_only_orphan(&mut self, orphan: Orphan) {
        let host = orphan.host.clone();
        let pid = orphan.pid;
        let at = orphan.since;
        self.proofs.insert(
            format!("{host}:{pid}"),
            ProcProof {
                host,
                pid,
                at,
                state: crate::proof::ProofState::ReportOnly(orphan),
            },
        );
    }

    /// Test fixtures may place a keep directly; production writes use `write_proof`.
    #[cfg(test)]
    pub(crate) fn insert_test_keep(&mut self, keep: Kept) {
        let host = keep.host.clone();
        let pid = keep.pid;
        let at = keep.since;
        self.proofs.insert(
            format!("{host}:{pid}"),
            ProcProof {
                host,
                pid,
                at,
                state: crate::proof::ProofState::Kept(keep),
            },
        );
    }

    /// Test fixtures may place a service directly; production writes use `write_proof`.
    #[cfg(test)]
    pub(crate) fn insert_test_service(&mut self, service: Service) {
        let host = service.host.clone();
        let pid = service.pid;
        let at = service.since;
        self.proofs.insert(
            format!("{host}:{pid}"),
            ProcProof {
                host,
                pid,
                at,
                state: crate::proof::ProofState::Service(service),
            },
        );
    }

    /// Remove a proof in a test fixture.
    #[cfg(test)]
    pub(crate) fn remove_test_proof(&mut self, host: &str, pid: u32) {
        self.proofs.remove(&format!("{host}:{pid}"));
    }

    /// Make a scan-proof fixture report-only, as a `LIVE_WHY` scan write does.
    #[cfg(test)]
    pub(crate) fn make_test_orphan_report_only(&mut self, host: &str, pid: u32) {
        if let Some(p) = self.proofs.get_mut(&format!("{host}:{pid}"))
            && let crate::proof::ProofState::Orphan(o) = std::mem::replace(
                &mut p.state,
                crate::proof::ProofState::Unproved { last_started: None },
            )
        {
            p.state = crate::proof::ProofState::ReportOnly(o);
        }
    }

    /// Mutable scan-proof access for test fixtures.
    #[cfg(test)]
    pub(crate) fn test_orphan_mut(&mut self, host: &str, pid: u32) -> Option<&mut Orphan> {
        self.proofs
            .get_mut(&format!("{host}:{pid}"))
            .and_then(ProcProof::orphan_mut)
    }

    /// Mutable keep access for test fixtures.
    #[cfg(test)]
    pub(crate) fn test_keep_mut(&mut self, host: &str, pid: u32) -> Option<&mut Kept> {
        self.proofs
            .get_mut(&format!("{host}:{pid}"))
            .and_then(ProcProof::kept_mut)
    }

    /// Every scan proof record, whether killable or report-only. Check the containing
    /// `ProcProof` before treating one as kill permission.
    pub fn orphans(&self) -> impl Iterator<Item = &Orphan> {
        self.proofs.values().filter_map(ProcProof::orphan)
    }

    /// Every scan proof and whether it is report-only, for views that print the distinction.
    pub fn orphan_proofs(&self) -> impl Iterator<Item = (&ProcProof, &Orphan)> {
        self.proofs
            .values()
            .filter_map(|p| p.orphan().map(|o| (p, o)))
    }

    /// Every live-declared keep record, active or lapsed; `keep_live` decides the clock half.
    pub fn kepts(&self) -> impl Iterator<Item = &Kept> {
        self.proofs.values().filter_map(ProcProof::kept)
    }

    /// Every service-ownership record.
    pub fn services(&self) -> impl Iterator<Item = &Service> {
        self.proofs.values().filter_map(ProcProof::service)
    }

    /// Write one process proof through the one transition table. A refused write changes
    /// nothing, which is how the event fold refuses events it cannot prove current.
    fn write_proof(&mut self, host: &str, pid: u32, input: ProofWrite) {
        let key = format!("{host}:{pid}");
        if let Some(next) = proof::write(host, pid, self.proofs.get(&key), input) {
            self.proofs.insert(key, next);
        }
    }

    /// End the keep covering this pid when its own deadline passed, but only for a fresh
    /// positive report of the same attempt: that report is what the expired keep would
    /// otherwise block. An older-attempt, missing-start or stale report is refused by the
    /// table and must not clear the claim first. A keep lapsed only because its owner is down
    /// is not ended here: the owner may return, and the hog stop's rule vetoes it by the record.
    fn end_expired_keep_for_proof(
        &mut self,
        host: &str,
        pid: u32,
        write_started: Option<DateTime<Utc>>,
        ts: DateTime<Utc>,
    ) {
        let lapsed = self.proof(host, pid).is_some_and(|p| {
            p.kept().is_some_and(|k| {
                k.until.is_some_and(|until| until <= ts)
                    && write_started == Some(k.started)
                    && ts >= p.at
            })
        });
        if lapsed {
            self.write_proof(
                host,
                pid,
                ProofWrite::EndKeep {
                    started: None,
                    at: ts,
                },
            );
        }
    }

    /// The live keep covering `pid` on `host`, only while `started` still matches the
    /// process it named (another start is not covered; `None` fails closed) and the keep itself
    /// holds (`keep_live`).
    pub fn keep_of(
        &self,
        host: &str,
        pid: u32,
        started: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Option<&Kept> {
        self.covering_keeps_for_automation(host, pid, started, None, |_| false, now)
            .into_iter()
            .find(|k| self.keep_live(k, now))
    }

    /// Whether a keep still holds at `now`: a keep with an `until` holds to its deadline —
    /// even while the owning agent is down — and one without lasts while the owner is up,
    /// plus `KEEP_DOWN_GRACE` past its `agent.down` so a restart or reboot gap cannot
    /// orphan what it covers. The owner's retire drops the record itself.
    pub fn keep_live(&self, k: &Kept, now: DateTime<Utc>) -> bool {
        match k.until {
            Some(u) => u > now,
            None => {
                self.agents.contains_key(&k.agent)
                    || self
                        .agents
                        .away_since(&k.agent)
                        .is_some_and(|t| now - t <= KEEP_DOWN_GRACE)
            }
        }
    }

    /// `covering_keep` with the caller's liveness rule: normal coverage and the wider
    /// automatic-stop veto share the parentage, cwd and start-time proof.
    fn covering_keeps_if(
        &self,
        host: &str,
        pid: u32,
        started: Option<DateTime<Utc>>,
        cwd: Option<&str>,
        under: impl Fn(&Kept) -> bool,
        live: impl Fn(&Kept) -> bool,
    ) -> Vec<&Kept> {
        let mut out: Vec<&Kept> = self
            .proof(host, pid)
            .and_then(ProcProof::kept)
            .filter(|k| Some(k.started) == started && live(k))
            .into_iter()
            .collect();
        let (Some(cwd), Some(started)) = (cwd, started) else {
            return out;
        };
        out.extend(self.kepts().filter(|k| {
            k.host == host
                && k.pid != pid
                && live(k)
                && under(k)
                && k.cwd
                    .as_deref()
                    .is_some_and(|d| crate::scan::inside(cwd, d))
                && started >= k.started
        }));
        out
    }

    fn covering_keep_if(
        &self,
        host: &str,
        pid: u32,
        started: Option<DateTime<Utc>>,
        cwd: Option<&str>,
        under: impl Fn(&Kept) -> bool,
        live: impl Fn(&Kept) -> bool,
    ) -> Option<&Kept> {
        self.covering_keeps_if(host, pid, started, cwd, under, live)
            .into_iter()
            .next()
    }

    /// Every keep covering `pid` under the automatic-stop liveness rule.
    pub fn covering_keeps_for_automation(
        &self,
        host: &str,
        pid: u32,
        started: Option<DateTime<Utc>>,
        cwd: Option<&str>,
        under: impl Fn(&Kept) -> bool,
        now: DateTime<Utc>,
    ) -> Vec<&Kept> {
        self.covering_keeps_if(host, pid, started, cwd, under, |k| {
            k.until.is_none() || self.keep_live(k, now)
        })
    }

    /// The live keep covering `pid` on `host`: `keep_of` for the pid itself, or a keep on
    /// a process `under` reports it descended from — inside that keep's declared `cwd`
    /// tree, started at or after it (one-second start times make a child born in the same
    /// second indistinguishable). `under` answers "is `pid` under the kept process": the
    /// caller with the process table also proves the kept pid still runs the process the
    /// keep named — a reused keep pid covers nothing.
    pub fn covering_keep(
        &self,
        host: &str,
        pid: u32,
        started: Option<DateTime<Utc>>,
        cwd: Option<&str>,
        under: impl Fn(&Kept) -> bool,
        now: DateTime<Utc>,
    ) -> Option<&Kept> {
        self.covering_keep_if(host, pid, started, cwd, under, |k| self.keep_live(k, now))
    }

    /// The service unit that owns `<host>:<pid>` when the record still names the live
    /// process: `started` is the process's own start and `None` fails closed, as in
    /// `keep_of`.
    pub fn service_of(&self, host: &str, pid: u32, started: Option<DateTime<Utc>>) -> Option<&str> {
        self.proof(host, pid)
            .and_then(ProcProof::service)
            .filter(|s| Some(s.started) == started)
            .map(|s| s.unit.as_str())
    }

    /// What the fold already holds about reviewer spawn `sp`'s agent and task: its down, its
    /// closed task, its accepted retire. Each was a one-shot lifecycle event when it folded, so a
    /// spawn replayed later (its READY folded late) gets them again through the same table.
    fn reviewer_fold_evidence(&self, sp: &Spawn) -> Vec<crate::pr_lifecycle::PrEvent> {
        use crate::pr_lifecycle::PrEvent;
        let agent = &sp.request.agent;
        let mut out = Vec::new();
        if let Some(at) = self.agents.away_since(agent) {
            out.push(PrEvent::ReviewerDown {
                agent: agent.clone(),
                at,
            });
        }
        let task = crate::review::task_of(sp);
        if let Some(t) = self.tasks.get(&task)
            && t.state().is_terminal()
        {
            out.push(PrEvent::ReviewerTaskClosed { task, at: t.since });
        }
        // Only a retire asked since this spawn: an older one retired an earlier life.
        if let Some(r) = self
            .retires
            .values()
            .find(|r| r.removed() && &r.request.agent == agent && r.since >= sp.since)
        {
            out.push(PrEvent::ReviewerRetired {
                agent: agent.clone(),
                at: r.since,
            });
        }
        out
    }

    /// Fold one event into the canonical PR lifecycle. The mapping from protocol events to
    /// lifecycle inputs lives here; every state move itself is `pr_lifecycle::next`'s table.
    fn apply_pr_lifecycle(&mut self, e: &Event, k: &Known, agent_down_counted: bool) {
        use crate::pr_lifecycle::PrEvent;
        let ts = e.ts;
        let mut one: Vec<(String, PrEvent)> = Vec::new();
        let mut all: Vec<PrEvent> = Vec::new();
        match k {
            Known::MsgSent(d)
                if e.actor.kind == ActorKind::Agent && d.kind.eq_ignore_ascii_case("READY") =>
            {
                if let Some((slug, pr)) = crate::review::pr_of(&d.reference, &d.text) {
                    let key = Self::verdict_key(&slug, pr);
                    // A replaced worker's READY may fold after its successful handoff. It is
                    // evidence for the replacement now accountable for the same work only when
                    // its own timestamp says the predecessor wrote it before that handoff
                    // answered; a later tell is the old attempt's evidence, not the new head.
                    let predecessor_handoff = self
                        .successful_replacement_spawn_of(&e.actor.id)
                        .and_then(Spawn::answered);
                    let worker = self
                        .prs
                        .get(&key)
                        .and_then(|lifecycle| match lifecycle {
                            crate::pr_lifecycle::PrLifecycle::Open(open)
                                if open
                                    .implementer_predecessors
                                    .iter()
                                    .any(|predecessor| predecessor == &e.actor.id)
                                    && predecessor_handoff
                                        .is_some_and(|answered| ts <= answered) =>
                            {
                                open.implementer.clone()
                            }
                            _ => None,
                        })
                        .unwrap_or_else(|| e.actor.id.clone());
                    let (profile, repo, lead) = self.ready_context(&worker);
                    one.push((
                        key,
                        PrEvent::Ready {
                            worker: worker.clone(),
                            sha: crate::review::sha_of(&d.text),
                            implementer_candidate: self.implementer_candidate(&slug, pr, &worker),
                            profile,
                            repo,
                            lead,
                            at: ts,
                        },
                    ));
                }
            }
            Known::SpawnRequested(d) => {
                if e.actor.id.starts_with("host:")
                    && let Some((worker, slug, pr, sha)) = crate::review::made_parts(&d.why)
                    && let Some(sp) = self.spawns.get(&e.id)
                    && crate::review::made(sp)
                {
                    let key = Self::verdict_key(&slug, pr);
                    one.push((
                        key.clone(),
                        PrEvent::ReviewerSpawn {
                            id: e.id.clone(),
                            worker,
                            sha,
                            task: crate::review::task_of(sp),
                            reviewer: d.agent.clone(),
                            at: ts,
                        },
                    ));
                    if let Some(result) = sp.result().cloned() {
                        one.push((
                            key.clone(),
                            PrEvent::ReviewerSpawnResult {
                                spawn: e.id.clone(),
                                ok: result.ok,
                                error: result.error,
                                at: sp.answered().unwrap_or(ts),
                            },
                        ));
                    }
                    for ev in self.reviewer_fold_evidence(sp) {
                        one.push((key.clone(), ev));
                    }
                }
            }
            Known::SpawnResult(d) => {
                if let Some(re) = &e.re
                    && let Some(sp) = self.spawns.get(re)
                    && sp.result() == Some(d)
                    && crate::review::made(sp)
                    && let Some((worker, slug, pr, _sha)) =
                        crate::review::made_parts(&sp.request.why)
                {
                    let _ = worker;
                    one.push((
                        Self::verdict_key(&slug, pr),
                        PrEvent::ReviewerSpawnResult {
                            spawn: re.clone(),
                            ok: d.ok,
                            error: d.error.clone(),
                            at: ts,
                        },
                    ));
                }
            }
            Known::ReviewPosted(d) => {
                one.push((
                    Self::verdict_key(&d.repo, d.pr),
                    PrEvent::ReviewPosted {
                        sha: d.sha.clone(),
                        findings: d.findings,
                        by: e.actor.id.clone(),
                        at: ts,
                    },
                ));
            }
            Known::ReviewVerdict(d) => {
                one.push((
                    Self::verdict_key(&d.repo, d.pr),
                    PrEvent::Verdict {
                        sha: d.sha.clone(),
                        verdict: d.verdict,
                        by: e.actor.id.clone(),
                        refused: self.verdict_refused(&e.actor.id, d, ts),
                        at: ts,
                        at_head: d.at_head,
                    },
                ));
            }
            Known::MergeRequested(d) => {
                one.push((
                    Self::verdict_key(&d.repo, d.pr),
                    PrEvent::MergeRequested {
                        id: e.id.clone(),
                        sha: d.sha.clone(),
                        host: d.host.clone(),
                        by: e.actor.id.clone(),
                        at: ts,
                    },
                ));
            }
            Known::MergeResult(d) => {
                if let Some(re) = &e.re
                    && let Some(m) = self.merges.get(re)
                    && m.result.as_ref() == Some(d)
                {
                    one.push((
                        Self::verdict_key(&m.request.repo, m.request.pr),
                        PrEvent::MergeResult {
                            id: re.clone(),
                            ok: d.ok,
                            text: d.text.clone(),
                            at: ts,
                        },
                    ));
                }
            }
            Known::MergeDone(d) => {
                one.push((
                    Self::verdict_key(&d.repo, d.pr),
                    PrEvent::MergeDone {
                        sha: d.sha.clone(),
                        commit: d.commit.clone(),
                        skip_review: d.skip_review.clone(),
                        at: ts,
                    },
                ));
            }
            Known::TaskAssigned(d) => {
                // A handoff's task move lands before its replacement is up (and the spawn may
                // still fail). Only an up assignee can take the review over; a down one's first
                // `agent.up` replays the assignment below.
                if let Some(task) = &e.task
                    && self.agents.contains_key(&d.agent)
                {
                    let replaces = self
                        .replaced_by(&d.agent, &e.actor.id)
                        .next()
                        .map(str::to_string);
                    all.push(PrEvent::ReviewerAssigned {
                        task: task.clone(),
                        agent: d.agent.clone(),
                        replaces,
                        at: ts,
                    });
                }
            }
            Known::TaskState(d) if d.state.is_terminal() => {
                if let Some(task) = &e.task {
                    all.push(PrEvent::ReviewerTaskClosed {
                        task: task.clone(),
                        at: ts,
                    });
                }
            }
            // The retire fold already judged the answer (#507): only a request that ended in a
            // removal of this agent, not superseded by a newer life, makes its reviewer gone.
            Known::RetireResult(d) => {
                let accepted =
                    e.re.as_ref()
                        .and_then(|re| self.retires.get(re))
                        .is_some_and(|r| r.removed() && r.request.agent == d.agent);
                if accepted {
                    all.push(PrEvent::ReviewerRetired {
                        agent: d.agent.clone(),
                        at: ts,
                    });
                }
            }
            Known::AgentDown(d) if agent_down_counted => {
                all.push(PrEvent::ReviewerDown {
                    agent: d.agent.clone(),
                    at: ts,
                });
            }
            // Not a refused up: the agent table holds, or last held, another session.
            Known::AgentUp(d) if self.agents.last_session(&d.agent) == Some(e.id.as_str()) => {
                all.push(PrEvent::ReviewerUp {
                    agent: d.agent.clone(),
                });
                for (task, t) in &self.tasks {
                    if t.owner() == Some(d.agent.as_str()) {
                        let replaces = self
                            .replaced_by(&d.agent, &e.actor.id)
                            .next()
                            .map(str::to_string);
                        all.push(PrEvent::ReviewerAssigned {
                            task: task.clone(),
                            agent: d.agent.clone(),
                            replaces,
                            at: ts,
                        });
                    }
                }
            }
            _ => {}
        }
        for event in all {
            for key in self.prs.keys().cloned().collect::<Vec<_>>() {
                one.push((key, event.clone()));
            }
        }
        for (key, event) in one {
            let before = self.prs.get(&key).cloned().unwrap_or_default();
            let after = crate::pr_lifecycle::next(&key, &before, &event);
            if after != before {
                self.prs.insert(key, after);
            }
        }
        // READY can fold before the worker's spawn or role evidence that gives its durable
        // profile, repository and lead. When that evidence lands, re-offer the same READY at the
        // same timestamp through the table; equal-time evidence refreshes only what was missing.
        let ready_context_evidence = matches!(
            k,
            Known::SpawnRequested(_)
                | Known::SpawnResult(_)
                | Known::AgentUp(_)
                | Known::AgentRole(_)
        );
        if ready_context_evidence {
            for key in self.prs.keys().cloned().collect::<Vec<_>>() {
                let before = self.prs[&key].clone();
                let crate::pr_lifecycle::PrLifecycle::Open(open) = &before else {
                    continue;
                };
                let Some(worker) = open.implementer.clone() else {
                    continue;
                };
                let Some(evidence) = open
                    .ready_evidence
                    .iter()
                    .filter(|evidence| evidence.worker == worker)
                    .max_by_key(|evidence| evidence.at)
                    .cloned()
                else {
                    continue;
                };
                let (profile, repo, lead) = self.ready_context(&worker);
                let mut enriched = evidence.clone();
                let mut changed = false;
                if enriched.profile.is_none() && profile.is_some() {
                    enriched.profile = profile;
                    changed = true;
                }
                if enriched.repo.is_none() && repo.is_some() {
                    enriched.repo = repo;
                    changed = true;
                }
                if enriched.lead.is_none() && lead.is_some() {
                    enriched.lead = lead;
                    changed = true;
                }
                if !changed {
                    continue;
                }
                let after = crate::pr_lifecycle::next(
                    &key,
                    &before,
                    &PrEvent::Ready {
                        worker,
                        sha: enriched.sha.clone(),
                        implementer_candidate: enriched.implementer_candidate,
                        profile: enriched.profile.clone(),
                        repo: enriched.repo.clone(),
                        lead: enriched.lead.clone(),
                        at: enriched.at,
                    },
                );
                if after != before {
                    self.prs.insert(key, after);
                }
            }
        }
        // A handoff's evidence is several events (spawn, result, sometimes the replaced worker's
        // READY) whose log order need not be causal. Once enough of it is present, move each
        // implementer through the same transition table, repeating for a handoff chain. The table
        // refuses a cycle, so this fixed point is finite.
        let implementer_evidence = matches!(
            k,
            Known::SpawnResult(_)
                | Known::ReviewPosted(_)
                | Known::TaskAssigned(_)
                | Known::TaskState(_)
                | Known::RetireResult(_)
                | Known::AgentUp(_)
        ) || matches!(k, Known::SpawnRequested(d) if d.replaces.is_some())
            || matches!(
                k,
                Known::MsgSent(d)
                    if e.actor.kind == ActorKind::Agent && d.kind.eq_ignore_ascii_case("READY")
            );
        if implementer_evidence {
            loop {
                let mut moved = false;
                for key in self.prs.keys().cloned().collect::<Vec<_>>() {
                    let before = self.prs[&key].clone();
                    let crate::pr_lifecycle::PrLifecycle::Open(open) = &before else {
                        continue;
                    };
                    let Some(old) = open.implementer.clone() else {
                        continue;
                    };
                    let Some(new) = self.successful_replacement_of(&old) else {
                        continue;
                    };
                    let Some(spawn) = crate::spawn::find_spawn(self, new) else {
                        continue;
                    };
                    let (profile, repo, lead) = (
                        spawn.request.profile.clone(),
                        spawn.request.repo.clone(),
                        self.roles
                            .get(new)
                            .and_then(|r| r.lead.clone())
                            .or_else(|| spawn.request.lead.clone())
                            .or_else(|| Some(spawn.by.clone())),
                    );
                    let after = crate::pr_lifecycle::next(
                        &key,
                        &before,
                        &PrEvent::ImplementerReplaced {
                            old,
                            new: new.to_string(),
                            profile,
                            repo,
                            lead,
                        },
                    );
                    if after != before {
                        self.prs.insert(key, after);
                        moved = true;
                    }
                }
                if !moved {
                    break;
                }
            }
        }
        // Reviewer spawns and their results can likewise fold before the READY that caused them.
        // The canonical spawn table already holds both; when a due review appears, replay that
        // evidence through the same transition table. The table refuses a spawn of an older
        // same-sha attempt because its request predates the fresh READY.
        let reviewer_spawn_evidence = matches!(k, Known::SpawnRequested(_) | Known::SpawnResult(_))
            || matches!(
                k,
                Known::MsgSent(d)
                    if e.actor.kind == ActorKind::Agent && d.kind.eq_ignore_ascii_case("READY")
            );
        if reviewer_spawn_evidence {
            for key in self.prs.keys().cloned().collect::<Vec<_>>() {
                let before = self.prs[&key].clone();
                let crate::pr_lifecycle::PrLifecycle::Open(open) = &before else {
                    continue;
                };
                let crate::pr_lifecycle::ReviewState::Due {
                    sha, worker, since, ..
                } = &open.review
                else {
                    continue;
                };
                let mut candidates = self
                    .spawns
                    .iter()
                    .filter(|(_, sp)| {
                        crate::review::made(sp)
                            && sp.since >= *since
                            && crate::review::made_parts(&sp.request.why).is_some_and(
                                |(spawn_worker, spawn_slug, spawn_pr, spawn_sha)| {
                                    spawn_worker == *worker
                                        && Self::verdict_key(&spawn_slug, spawn_pr) == key
                                        && crate::pr_lifecycle::same_sha(&spawn_sha, sha)
                                },
                            )
                    })
                    .map(|(id, sp)| (id.clone(), sp.clone()))
                    .collect::<Vec<_>>();
                candidates.sort_by_key(|(id, sp)| (sp.since, id.clone()));
                let mut current = before.clone();
                for (id, sp) in candidates {
                    let advanced = crate::pr_lifecycle::next(
                        &key,
                        &current,
                        &PrEvent::ReviewerSpawn {
                            id: id.clone(),
                            worker: worker.clone(),
                            sha: sha.clone(),
                            task: crate::review::task_of(&sp),
                            reviewer: sp.request.agent.clone(),
                            at: sp.since,
                        },
                    );
                    if advanced == current {
                        continue;
                    }
                    current = advanced;
                    if let Some(result) = sp.result().cloned() {
                        current = crate::pr_lifecycle::next(
                            &key,
                            &current,
                            &PrEvent::ReviewerSpawnResult {
                                spawn: id,
                                ok: result.ok,
                                error: result.error,
                                at: sp.answered().unwrap_or(sp.since),
                            },
                        );
                    }
                    for ev in self.reviewer_fold_evidence(&sp) {
                        current = crate::pr_lifecycle::next(&key, &current, &ev);
                    }
                    if !matches!(
                        &current,
                        crate::pr_lifecycle::PrLifecycle::Open(open)
                            if matches!(open.review, crate::pr_lifecycle::ReviewState::Due { .. })
                    ) {
                        break;
                    }
                }
                if current != before {
                    self.prs.insert(key, current);
                }
            }
        }
        // Writer evidence can land after the verdict it authorizes (replica order is not causal).
        // Re-offer a refused verdict only when this event is evidence of the writer's role,
        // review or implementer chain and predates the verdict. A promotion or reviewer spawn
        // made only after the verdict was written must not launder it into independent evidence.
        let verdict_evidence = matches!(
            k,
            Known::AgentRole(_)
                | Known::SpawnRequested(_)
                | Known::SpawnResult(_)
                | Known::TaskAssigned(_)
                | Known::AgentUp(_)
                | Known::ReviewPosted(_)
        ) || matches!(
            k,
            Known::MsgSent(d)
                if e.actor.kind == ActorKind::Agent && d.kind.eq_ignore_ascii_case("READY")
        );
        if verdict_evidence {
            for key in self.prs.keys().cloned().collect::<Vec<_>>() {
                let before = self.prs[&key].clone();
                let crate::pr_lifecycle::PrLifecycle::Open(open) = &before else {
                    continue;
                };
                let crate::pr_lifecycle::VerdictState::Refused {
                    sha,
                    by,
                    at,
                    at_head,
                    ..
                } = &open.verdict
                else {
                    continue;
                };
                if ts > *at {
                    continue;
                }
                let Some((repo, pr)) = key.rsplit_once('#') else {
                    continue;
                };
                let Ok(pr) = pr.parse::<u64>() else {
                    continue;
                };
                let refused = self.verdict_refused(
                    by,
                    &crate::event::ReviewVerdict {
                        repo: repo.to_string(),
                        pr,
                        sha: sha.clone(),
                        verdict: crate::event::Verdict::Ready,
                        at_head: *at_head,
                    },
                    *at,
                );
                let after = crate::pr_lifecycle::next(
                    &key,
                    &before,
                    &crate::pr_lifecycle::PrEvent::Verdict {
                        sha: sha.clone(),
                        verdict: crate::event::Verdict::Ready,
                        by: by.clone(),
                        refused,
                        at: *at,
                        at_head: *at_head,
                    },
                );
                if after != before {
                    self.prs.insert(key, after);
                }
            }
        }
    }

    /// `from` is `agent`'s recorded lead, or the coordinator when it has none.
    fn is_lead_of(&self, from: &str, agent: &str) -> bool {
        let lead = self.roles.get(agent).and_then(|r| r.lead.as_deref());
        lead == Some(from) || (lead.is_none() && self.coordinator() == Some(from))
    }

    /// A host's `IDLE`/`HELD`/`UNMANAGED`. Refused for an agent that is not up, and an idle
    /// ring also for one that works or has worked since the host decided (`re`: the stretch).
    fn host_ring(&mut self, d: &MsgSent, re: Option<&str>, ts: DateTime<Utc>) {
        let Some(a) = self.agents.get(&d.reference) else {
            return;
        };
        let event = match d.kind.as_str() {
            "UNMANAGED" => None,
            _ if a.state == AgentState::Working || !a.is_stretch(re) => return,
            "HELD" => Some(RingEvent::HostHeld {
                at: ts,
                text: &d.text,
            }),
            _ => Some(RingEvent::HostIdle { at: ts }),
        };
        let lead = self
            .roles
            .get(&d.reference)
            .is_some_and(|r| matches!(r.level, Level::DomainLead | Level::RootCoordinator));
        let episode = self.idle.entry(d.reference.clone()).or_default();
        match event {
            Some(ev) => {
                episode.apply(ev, lead);
            }
            None => {
                episode.unmanaged.get_or_insert(ts);
            }
        }
    }

    /// An up agent's new state (`agent.state`, `agent.seen`). Only `agent.up` brings an agent
    /// in: a late state change never revives a downed one.
    fn agent_state(
        &mut self,
        agent: &str,
        session: Option<&str>,
        state: AgentState,
        ts: DateTime<Utc>,
    ) {
        let was = self.agents.get(agent).map(|a| a.state);
        let was_started = self
            .agents
            .get(agent)
            .is_some_and(|a| a.worked.is_some() || a.state == AgentState::Working);
        let run = Move::Run {
            session,
            state,
            at: ts,
        };
        if !self.agents.apply(agent, run) {
            return;
        }
        if state == AgentState::Working {
            clear_asks(&mut self.waiting, &mut self.idle, agent);
            self.episode_move(agent, EpisodeInput::Working);
            let cur_session = self.agents.get(agent).map(|a| a.session.clone());
            self.never_started_move(
                agent,
                Some(was_started),
                crate::stall::NeverStartedInput::Worked {
                    session: cur_session,
                },
            );
        }
        if was != Some(state) {
            reset_ring(&mut self.idle, agent);
            if !self.deaf_flip(agent) {
                self.stall_move(agent, crate::stall::LadderInput::Reset { at: ts });
            }
        }
    }

    /// What was rung to `agent` reached a conversation that is over.
    fn forget_rings(&mut self, agent: &str) {
        let rung: Vec<String> = self
            .mail
            .iter()
            .filter(|(_, m)| {
                matches!(m.state(), MailState::Delivered { to: Some(to), .. } if to == agent)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in rung {
            self.move_mail(&id, MailEvent::Left);
        }
    }

    pub fn apply(&mut self, e: &Event) {
        self.last = Some(e.id.clone());
        // A newer version of a known type may mean something else: skip it like an unknown type.
        let (Body::Known(k), TYPE_VERSION) = (&e.body, e.v) else {
            self.unknown += 1;
            return;
        };
        // The lifecycle consumes the same agent.down the canonical reducer counts, never a
        // late down of an older session that reducer refuses. Judge it before the match below
        // mutates the agent table; the lifecycle fold runs after that match.
        let agent_down_counted = matches!(
            k,
            Known::AgentDown(d)
                if self.agents.contains_key(&d.agent)
                    && self.same_session(&d.agent, d.session.as_deref())
        );
        let ts = e.ts;
        match k {
            Known::AgentUp(d) => 'up: {
                let old = self.agents.get(&d.agent).cloned();
                let up = Move::Up {
                    host: &d.host,
                    kind: d.kind.as_deref(),
                    pane: d.pane.as_deref(),
                    state: d.state,
                    session: &e.id,
                    at: ts,
                };
                if !self.agents.apply(&d.agent, up) {
                    break 'up;
                }
                // A handoff's replacement continues its predecessor's PR: that `READY` binds it
                // too (#477).
                if old.is_none()
                    && let Some(was) = self
                        .spawns
                        .values()
                        .filter(|s| s.request.agent == d.agent)
                        .filter_map(|s| s.request.replaces.as_ref())
                        .find_map(|r| self.delivered.get(self.replaced_agent(r)))
                {
                    self.delivered.insert(d.agent.clone(), was.clone());
                }
                // A new incarnation is the rotation (or a start by hand) that worked. Even a
                // re-up without a down is a new `agent.up` session for late-event purposes: a
                // lost down must never wedge the rotation on the old session.
                if self.rotations.contains_key(&d.agent) || old.is_none() {
                    self.rotation_move(
                        &d.agent,
                        RotationInput::NewIncarnation {
                            session: e.id.clone(),
                        },
                    );
                    if !self.rotations.contains_key(&d.agent) {
                        self.rotations.insert(
                            d.agent.clone(),
                            Rotation::Fresh {
                                session: e.id.clone(),
                                last_attempt: 0,
                            },
                        );
                    }
                }
                // A new incarnation owes nothing to a previous one's ask.
                if old.is_none() {
                    self.waiting.remove(&d.agent);
                }
                let life = self.agents.get(&d.agent).map(|a| &a.life);
                let new_incarnation = old.as_ref().is_none_or(|a| Some(&a.life) != life);
                if new_incarnation {
                    self.idle.remove(&d.agent);
                    self.stall_move(&d.agent, crate::stall::LadderInput::Gone);
                    self.never_started_move(
                        &d.agent,
                        None,
                        crate::stall::NeverStartedInput::Up {
                            session: e.id.clone(),
                            working: d.state == AgentState::Working,
                        },
                    );
                } else {
                    if old.as_ref().is_some_and(|a| a.state != d.state) {
                        reset_ring(&mut self.idle, &d.agent);
                    }
                    self.stall_move(
                        &d.agent,
                        crate::stall::LadderInput::ReUp {
                            session: e.id.clone(),
                        },
                    );
                    if old.as_ref().is_some_and(|a| a.state != d.state) && !self.deaf_flip(&d.agent)
                    {
                        self.stall_move(&d.agent, crate::stall::LadderInput::Reset { at: ts });
                    }
                    self.never_started_move(
                        &d.agent,
                        None,
                        crate::stall::NeverStartedInput::ReUp {
                            session: e.id.clone(),
                            working: d.state == AgentState::Working,
                        },
                    );
                }
                // Another pane or program: the previous one's stopped episode ends with it
                // (#455). A host restart re-ups the same program in the same pane, whose
                // account stop or quota wait still stands under the new `agent.up` id; a
                // down already cleared it.
                if old.is_some() {
                    if old
                        .as_ref()
                        .is_some_and(|a| a.pane != d.pane || (d.kind.is_some() && a.kind != d.kind))
                    {
                        self.episode_move(&d.agent, EpisodeInput::Gone);
                    } else {
                        self.episode_move(
                            &d.agent,
                            EpisodeInput::ReUp {
                                session: e.id.clone(),
                            },
                        );
                    }
                }
                if d.state == AgentState::Working {
                    self.episode_move(&d.agent, EpisodeInput::Working);
                    clear_asks(&mut self.waiting, &mut self.idle, &d.agent);
                }
                if let Some(life) = self.agents.get(&d.agent).map(|a| a.life.clone()) {
                    for r in self.retires.values_mut() {
                        if r.request.agent == d.agent {
                            r.began(&life);
                        }
                    }
                }
            }
            Known::AgentUsage(d) => {
                let usage = Move::Usage {
                    session: d.session.as_deref(),
                    usage: Usage {
                        rss_kb: d.rss_kb,
                        cpu_pct: d.cpu_pct,
                        procs: d.procs,
                        cwd: d.cwd.clone(),
                        ts,
                    },
                };
                if self.agents.apply(&d.agent, usage)
                    && let Some(a) = self.agents.get(&d.agent)
                {
                    // Only the agent's own host fixes where it was first seen.
                    if let Some(cwd) = d.cwd.clone().filter(|_| {
                        e.actor.kind == crate::event::ActorKind::Host
                            && e.actor.id == format!("host:{}", a.host)
                    }) {
                        self.first_cwd.entry(d.agent.clone()).or_insert(cwd);
                    }
                    // A worker seen in the tree restarts its agentless clock: a worker that leaves
                    // without a down leaves it counting from here (#477).
                    let a = a.clone();
                    if let Some((key, _)) = crate::doctor::worktree_of(self, &a) {
                        let key = key.clone();
                        if let Some(w) = self.worktrees.get_mut(&key) {
                            w.orphaned = Some(ts);
                        }
                    }
                }
            }
            // An observation not newer than the tree's `worktree.gone` is a late one: refused.
            Known::WorktreeState(d)
                if !self
                    .gone_trees
                    .get(&worktree_key(&d.host, &d.path))
                    .is_some_and(|g| ts <= *g) =>
            {
                let key = worktree_key(&d.host, &d.path);
                self.gone_trees.remove(&key);
                let orphaned = self.worktrees.get(&key).and_then(|w| w.orphaned);
                self.worktrees.insert(
                    key,
                    Worktree {
                        state: d.clone(),
                        since: ts,
                        orphaned,
                    },
                );
            }
            Known::WorktreeState(_) => {}
            Known::WorktreeProcs(d) => {
                let key = worktree_key(&d.host, &d.path);
                if d.procs == 0 {
                    self.worktree_procs.remove(&key);
                } else {
                    self.worktree_procs.insert(
                        key,
                        Procs {
                            procs: d.clone(),
                            ts,
                        },
                    );
                }
            }
            Known::ResourceTaken(d) => {
                let r = self.resource_mut(&d.host, &d.resource);
                r.waiting.retain(|w| w.pid != d.pid);
                r.holder = Some(d.into());
            }
            Known::ResourceWaiting(d) => {
                let r = self.resource_mut(&d.host, &d.resource);
                r.waiting.retain(|w| w.pid != d.pid);
                r.waiting.push(d.into());
                r.waiting.sort_by_key(|w| w.since);
            }
            Known::ResourceReleased(d) => {
                let key = worktree_key(&d.host, &d.resource);
                if let (Some(r), Some(pid)) = (self.resources.get_mut(&key), d.pid) {
                    r.waiting.retain(|w| w.pid != pid);
                    if r.holder.as_ref().is_some_and(|h| h.pid == pid) {
                        r.holder = None;
                    }
                    if r.holder.is_some() || !r.waiting.is_empty() {
                        return;
                    }
                }
                self.resources.remove(&key);
            }
            Known::ResourceLimit(d) => {
                let key = worktree_key(&d.host, &d.name);
                if d.resources.is_empty() {
                    self.limits.remove(&key);
                } else {
                    self.limits.insert(key, d.clone());
                }
            }
            Known::KillRefused(d) => {
                self.refused_kills.push(RefusedKill {
                    by: e.actor.id.clone(),
                    host: d.host.clone(),
                    pid: d.pid,
                    name: d.name.clone(),
                    reason: d.reason.clone(),
                    ts,
                });
                let over = self.refused_kills.len().saturating_sub(MAX_REFUSED);
                self.refused_kills.drain(..over);
            }
            Known::PaneRefused(d) => {
                self.refused_panes.push(RefusedPane {
                    by: e.actor.id.clone(),
                    host: d.host.clone(),
                    pane: d.pane.clone(),
                    agent: d.agent.clone(),
                    command: d.command.clone(),
                    ts,
                });
                let over = self.refused_panes.len().saturating_sub(MAX_REFUSED);
                self.refused_panes.drain(..over);
            }
            Known::WorktreeGone(d) => {
                let key = worktree_key(&d.host, &d.path);
                self.worktrees.remove(&key);
                let at = self.gone_trees.entry(key).or_insert(ts);
                *at = (*at).max(ts);
            }
            // A retire owns the tree until it ends; the first one to start keeps it (#505).
            // Only the host it names writes either: a scoped host cannot alter another's (#505).
            Known::WorktreeRetiring(d)
                if e.actor.kind == crate::event::ActorKind::Host
                    && e.actor.id == format!("host:{}", d.host)
                    && d.by == d.host =>
            {
                let key = worktree_key(&d.host, &d.path);
                let available = !self.retiring.contains_key(&key);
                let path_request_valid =
                    e.re.as_ref()
                        .and_then(|id| self.path_retires.get(id))
                        .is_none_or(|r| {
                            r.request.host == d.host
                                && r.request.path == d.path
                                && matches!(r.phase, PathRetirePhase::Requested)
                        });
                if available && path_request_valid {
                    self.retiring.insert(
                        key,
                        RetiringTree {
                            by: d.by.clone(),
                            at: d.at,
                            agent: d.agent.clone(),
                        },
                    );
                    if let Some(r) = e.re.as_ref().and_then(|id| self.path_retires.get_mut(id)) {
                        r.phase = PathRetirePhase::Running { at: d.at };
                    }
                }
            }
            // Only the attempt that is current ends: an older end is late.
            Known::WorktreeRetireEnded(d) if e.actor.id == format!("host:{}", d.host) => {
                let key = worktree_key(&d.host, &d.path);
                if self.retiring.get(&key).is_some_and(|r| r.at == d.at) {
                    self.retiring.remove(&key);
                }
            }
            Known::WorktreeRetiring(_) | Known::WorktreeRetireEnded(_) => {}
            Known::WorktreePathRetireRequested(d)
                if e.actor.kind == crate::event::ActorKind::Human
                    && e.actor.id == "human:operator" =>
            {
                self.path_retires
                    .entry(e.id.clone())
                    .or_insert_with(|| PathRetire {
                        request: d.clone(),
                        by: e.actor.id.clone(),
                        since: ts,
                        phase: PathRetirePhase::Requested,
                    });
            }
            Known::WorktreePathRetireResult(d) => {
                if let Some(r) = e.re.as_ref().and_then(|id| self.path_retires.get_mut(id))
                    && e.actor.kind == crate::event::ActorKind::Host
                    && e.actor.id == format!("host:{}", r.request.host)
                    && d.host == r.request.host
                    && d.path == r.request.path
                    && (matches!(r.phase, PathRetirePhase::Running { at } if d.attempt == Some(at))
                        || matches!(r.phase, PathRetirePhase::Requested)
                            && d.attempt.is_none()
                            && (!d.ok || r.request.decide.as_deref() == Some("keep")))
                {
                    r.phase = PathRetirePhase::Finished { result: d.clone() };
                }
            }
            Known::WorktreePathRetireRequested(_) => {}
            // Only the session it names, when it names one (#455).
            Known::AgentState(d) => {
                self.agent_state(&d.agent, d.session.as_deref(), d.state, ts);
            }
            // A heartbeat of the current session only: an older session's is refused (#455).
            Known::AgentSeen(d) => {
                self.agent_state(&d.agent, Some(&d.session), d.state, ts);
            }
            // The `agent.up` after a rename carries the new id; the role, and every role that
            // names the old id as its lead, move with it (#268).
            Known::AgentRenamed(d) => {
                if let Some(from) = d.from.as_deref().filter(|f| *f != d.agent) {
                    // The newer of the two roles wins.
                    if let Some(r) = self.roles.remove(from)
                        && self.roles.get(&d.agent).is_none_or(|n| n.since <= r.since)
                    {
                        self.roles.insert(d.agent.clone(), r);
                    }
                    for r in self.roles.values_mut() {
                        if r.lead.as_deref() == Some(from) {
                            r.lead = Some(d.agent.clone());
                        }
                    }
                }
            }
            Known::AgentCleared(d) => self.forget_rings(&d.agent),
            // A down of an older session, or of an agent that is not up, changes nothing: it
            // must not release what was given to the id since (#455, #502).
            Known::AgentDown(d) => 'down: {
                let down = Move::Down {
                    session: d.session.as_deref(),
                    left: d.reason.as_deref() == Some("agent left the pane"),
                    at: ts,
                };
                // A refused down costs nothing: `workers` walks the fleet, under the hub lock.
                if !self.agents.allows(&d.agent, &down) {
                    break 'down;
                }
                let closed_pane = self.agents.get(&d.agent).and_then(|a| a.pane.clone());
                // The trees whose last worker this was start their agentless clock.
                let worked = crate::doctor::workers(self);
                self.agents.apply(&d.agent, down);
                if let Some(pane) = closed_pane {
                    self.close_handed_off(&d.agent, &pane);
                }
                self.waiting.remove(&d.agent);
                self.idle.remove(&d.agent);
                self.reports.remove(&d.agent);
                self.told.remove(&d.agent);
                self.delivered.remove(&d.agent);
                self.compactions.remove(&d.agent);
                // The program that was rung left: the next one has had no ring. A listing gap
                // (`gone from herdr`) is no such proof.
                if d.reason.as_deref() != Some("gone from herdr") {
                    self.forget_rings(&d.agent);
                }
                self.first_cwd.remove(&d.agent);
                self.job_sessions.retain(|_, j| j.agent != d.agent);
                self.episode_move(&d.agent, EpisodeInput::Gone);
                self.stall_move(&d.agent, crate::stall::LadderInput::Gone);
                self.never_started_move(&d.agent, None, crate::stall::NeverStartedInput::Gone);
                self.release_tasks_of_gone(&d.agent);
                let left = crate::doctor::workers(self);
                for (key, ids) in worked {
                    if ids.contains(&d.agent)
                        && !left.contains_key(&key)
                        && let Some(w) = self.worktrees.get_mut(&key)
                    {
                        w.orphaned = Some(ts);
                    }
                }
            }
            // Hooks of an agent that is not up (a pane-id name after a rename) are dropped (#455).
            Known::AgentSignal(d) if !self.agents.contains_key(&d.agent) => {}
            // The session plugin binds its signal to the observed agent.up. A delayed write
            // must not affect the next generation, even if it has the same agent name.
            Known::AgentSignal(d)
                if d.program == "opencode"
                    && !self.agents.get(&d.agent).is_some_and(|a| {
                        !a.session.is_empty() && e.re.as_deref() == Some(a.session.as_str())
                    }) => {}
            // A scheduled retry does not clear an outstanding permission or other stop.
            Known::AgentSignal(d) if d.program == "opencode" && d.signal == "retry" => {}
            // Devin CLI fires `PreCompact` for every background compaction attempt, each
            // retry of a rate-limited one included: it says nothing about the context (#651).
            Known::AgentSignal(d) if d.program == "devin" && d.signal == "compacting" => {}
            Known::AgentSignal(d) => {
                // OpenCode can fail after compaction.started. Only the end proves success.
                let proof = if matches!(d.program.as_str(), "devin" | "opencode") {
                    "compacted"
                } else {
                    "compacting"
                };
                if d.signal == proof {
                    let c = self
                        .compactions
                        .entry(d.agent.clone())
                        .or_insert(Compactions { count: 0, last: ts });
                    c.count += 1;
                    c.last = c.last.max(ts);
                }
                if d.signal == "turn_end"
                    && let Some(a) = self.agents.get(&d.agent)
                {
                    let t = self
                        .turns
                        .entry(format!("{}:{}", a.host, d.program))
                        .or_insert(ts);
                    *t = (*t).max(ts);
                }
                // A signal carries no session: an event created before this incarnation's
                // `agent.up` is a previous incarnation's hook — the event ids are ULIDs, so
                // no ts, skewed or not, can talk it into this episode.
                let (old_incarnation, run, session) = self
                    .agents
                    .get(&d.agent)
                    .map(|a| {
                        (
                            Self::ulid_ts(&e.id) < Self::ulid_ts(&a.life),
                            a.worked.unwrap_or_default(),
                            a.session.clone(),
                        )
                    })
                    .unwrap_or_default();
                if !old_incarnation {
                    self.episode_move(
                        &d.agent,
                        EpisodeInput::Signal {
                            kind: if d.program == "opencode" && d.signal == "compaction_failed" {
                                // End only a compaction stop; the success counter above stays unchanged.
                                SignalKind::Compacted
                            } else {
                                SignalKind::parse(&d.signal)
                            },
                            detail: d.detail.clone(),
                            program: d.program.clone(),
                            run,
                            session,
                            at: ts,
                        },
                    );
                }
            }
            // A stuck record of an agent that is not up names no live episode (#455), nor does
            // one of a stretch the agent has since left.
            Known::AgentStuck(d)
                if !self.agents.contains_key(&d.agent)
                    || !self.same_session(&d.agent, d.session.as_deref())
                    // Written before the agent last started working: a spooled record of a
                    // stop it has left.
                    || (d.cause.is_some()
                        && self
                            .agents
                            .get(&d.agent)
                            .and_then(|a| a.worked)
                            .is_some_and(|w| ts < w)) => {}
            Known::AgentStuck(d) => {
                let session = self
                    .agents
                    .get(&d.agent)
                    .map(|a| a.session.clone())
                    .unwrap_or_default();
                match &d.cause {
                    Some(cause) => {
                        self.episode_move(
                            &d.agent,
                            EpisodeInput::Stuck {
                                cause: EpisodeCause::of(*cause, d.until),
                                detail: d.detail.clone(),
                                session: session.clone(),
                                at: ts,
                            },
                        );
                        self.stall_move(
                            &d.agent,
                            crate::stall::LadderInput::Classify {
                                session,
                                cause: *cause,
                                at: ts,
                            },
                        );
                    }
                    None => {
                        self.episode_move(&d.agent, EpisodeInput::Unstuck { at: ts });
                        self.stall_move(
                            &d.agent,
                            crate::stall::LadderInput::Clear {
                                session: d.session.clone(),
                                at: ts,
                            },
                        );
                    }
                }
            }
            Known::AgentQuota(d) => {
                let key = worktree_key(&d.host, &d.kind);
                if let Some(q) = Quota::next(self.quotas.get(&key), d, ts) {
                    self.quotas.insert(key, q);
                }
            }
            Known::AgentRole(d)
                if d.model_role.is_some()
                    && e.re.as_deref().is_some_and(|generation| {
                        !self
                            .agents
                            .get(&d.agent)
                            .is_some_and(|a| a.session == generation)
                    }) => {}
            Known::AgentRole(d) => {
                if let Some(level) = d.level {
                    let model_role = d
                        .model_role
                        .clone()
                        .or_else(|| self.roles.get(&d.agent).and_then(|r| r.model_role.clone()));
                    self.roles.insert(
                        d.agent.clone(),
                        Role {
                            level,
                            model_role,
                            lead: d.lead.clone(),
                            domain: d.domain.clone(),
                            by: e.actor.id.clone(),
                            since: ts,
                        },
                    );
                } else {
                    self.roles.remove(&d.agent);
                }
            }
            Known::HostHealth(d) => {
                self.hosts.insert(
                    d.host.clone(),
                    Host {
                        disk_free: d.disk_free,
                        disk_total: d.disk_total,
                        agents: d.agents,
                        machine: d.machine.clone(),
                        disk: d.disk.clone(),
                        repos: d.repos.clone(),
                        claude_untrusted: d.claude_untrusted.clone(),
                        commit: d.commit.clone(),
                        behind_since: d.behind_since,
                        ts,
                        started: d
                            .stats
                            .as_ref()
                            .map(|s| ts - chrono::Duration::seconds(s.uptime_s as i64)),
                    },
                );
            }
            Known::TaskCreated(d) => {
                // A task still titled with its id takes the title from the next `task.created`;
                // once it has another title, a racing duplicate does not rename it.
                if let Some(id) = &e.task {
                    let t = self.task_mut(id, &e.project, ts);
                    if t.title == *id {
                        t.title = d.title.clone();
                    }
                    t.url = t.url.take().or(d.url.clone());
                }
            }
            Known::TaskAssigned(d) => {
                let id = e.task.as_deref();
                let before = id.and_then(|id| self.tasks.get(id).map(|t| t.phase.clone()));
                if let Some(id) = id {
                    let existed = before.is_some();
                    let current = before.unwrap_or(TaskPhase::Queued);
                    if let Ok(next) = self.next_task(&current, TaskMove::Event(e))
                        && (next != current || existed)
                    {
                        let t = self.task_mut(id, &e.project, ts);
                        let before_state = t.state();
                        if next != t.phase {
                            t.phase = next;
                            if t.state() != before_state {
                                t.since = ts;
                            }
                        }
                        if d.expect.is_some() {
                            t.expect = d.expect;
                        }
                        if d.lead.is_some() {
                            t.lead = d.lead.clone();
                        }
                    }
                }
            }
            Known::TaskUnassigned(_) | Known::TaskState(_) => {
                let id = e.task.as_deref();
                let before = id.and_then(|id| self.tasks.get(id).map(|t| t.phase.clone()));
                if let Some(id) = id {
                    let existed = before.is_some();
                    let current = before.unwrap_or(TaskPhase::Queued);
                    if let Some(Ok(next)) = self.checked_task_move(e)
                        && (next != current || existed)
                    {
                        let t = self.task_mut(id, &e.project, ts);
                        let before_state = t.state();
                        if next != t.phase {
                            t.phase = next;
                            if t.state() != before_state {
                                t.since = ts;
                            }
                        }
                    }
                }
            }
            Known::DepAdded(d) => {
                if let Some(t) = e.task.as_deref().and_then(|id| self.tasks.get_mut(id)) {
                    t.blocked_by.insert(d.on.clone());
                }
            }
            Known::DepRemoved(d) => {
                if let Some(t) = e.task.as_deref().and_then(|id| self.tasks.get_mut(id)) {
                    t.blocked_by.remove(&d.on);
                }
            }
            Known::BlockerRaised(d) => {
                self.blockers.insert(
                    e.id.clone(),
                    Blocker {
                        task: e.task.clone(),
                        what: d.what.clone(),
                        owner: d.owner.clone(),
                        unblocks_when: d.unblocks_when.clone(),
                        pid: d.pid,
                        started: d.started,
                        by: e.actor.id.clone(),
                        since: ts,
                    },
                );
            }
            Known::BlockerResolved(_) => {
                if let Some(re) = &e.re {
                    self.blockers.remove(re);
                }
            }
            Known::AskRaised(d) => {
                self.asks.insert(
                    e.id.clone(),
                    Ask {
                        project: e.project.clone(),
                        task: e.task.clone(),
                        by: e.actor.id.clone(),
                        question: d.question.clone(),
                        options: d.options.clone(),
                        recommendation: d.recommendation.clone(),
                        context: d.context.clone(),
                        cause: d.cause.clone(),
                        since: ts,
                    },
                );
            }
            Known::AskAnswered(d) => {
                if let Some(re) = &e.re
                    && let Some(ask) = self.asks.remove(re)
                {
                    self.answers.insert(
                        re.clone(),
                        Answered {
                            ask,
                            answer: d.answer.clone(),
                            approve: d.approve,
                            approves: d.approves.clone(),
                            msg: d.msg.clone(),
                            at: ts,
                            acked: None,
                        },
                    );
                }
            }
            Known::AskWithdrawn(d) => {
                if let Some(re) = &e.re
                    && let Some(ask) = self.asks.remove(re)
                {
                    self.withdrawn.insert(
                        re.clone(),
                        Withdrawn {
                            ask,
                            reason: d.reason.clone(),
                            by: e.actor.id.clone(),
                            at: ts,
                        },
                    );
                }
            }
            Known::MsgSent(d) => {
                if d.kind == "HANDOFF?"
                    && let Some((target, _)) = self.spawn_entry_of(&d.reference)
                {
                    let target = target.clone();
                    let input = crate::handoff::Input::Suggest { at: ts };
                    if let Some(sp) = self.spawns.get_mut(&target)
                        && let Some(next) = crate::handoff::next(&sp.handoff, &input)
                    {
                        sp.handoff = next;
                    }
                }
                let to = self.recipient(&d.to).unwrap_or(&d.to).to_string();
                if matches!(e.actor.kind, ActorKind::Agent | ActorKind::Human)
                    && e.actor.id != to
                    && self.agents.contains_key(&to)
                    // A group letter is new work only from its lead.
                    && (d.group.is_none() || self.is_lead_of(&e.actor.id, &to))
                {
                    self.told.insert(to, ts);
                }
                // A queue's `SPAWN-FAILED` tell (`re` = the entry, from its host) is what marks
                // `Left` told.
                if d.kind == "SPAWN-FAILED"
                    && e.actor.kind == ActorKind::Host
                    && let Some(re) = &e.re
                    && let Some(q) = self.queued.get_mut(re)
                    && e.actor.id == format!("host:{}", q.request.host)
                    && let Some(p) = crate::queued::next(&q.phase, &crate::queued::Move::Told)
                {
                    q.phase = p;
                }
                // A tell from before tells named their entry: it covers the close that follows.
                if d.kind == "SPAWN-FAILED" && e.actor.kind == ActorKind::Host && e.re.is_none() {
                    for q in self.queued.values_mut() {
                        if q.phase.open()
                            && q.request.target == d.reference
                            && e.actor.id == format!("host:{}", q.request.host)
                        {
                            q.tell_sent = true;
                        }
                    }
                }
                match e.actor.kind {
                    ActorKind::Agent => {
                        let window = crate::broadcast::LOOP_WINDOW;
                        self.recent_tells.retain(|t| ts - t.ts <= window);
                        if self.recent_tells.len() >= MAX_RECENT_TELLS {
                            self.recent_tells.remove(0);
                        }
                        self.recent_tells.push(RecentTell {
                            from: e.actor.id.clone(),
                            to: self.recipient(&d.to).unwrap_or(&d.to).to_string(),
                            kind: d.kind.clone(),
                            reference: d.reference.clone(),
                            text: d.text.clone(),
                            ts,
                        });
                        if d.kind == "READY" && self.agents.contains_key(&e.actor.id) {
                            self.delivered
                                .entry(e.actor.id.clone())
                                .or_insert(Delivered {
                                    what: format!("READY {}", d.reference),
                                    since: ts,
                                });
                        }
                        if self.agents.contains_key(&e.actor.id) {
                            self.reports.insert(
                                e.actor.id.clone(),
                                Report {
                                    kind: d.kind.clone(),
                                    reference: d.reference.clone(),
                                    text: d.text.clone(),
                                    since: ts,
                                },
                            );
                        }
                        if ["BLOCKED", "QUESTION"].contains(&d.kind.as_str())
                            && self.agents.contains_key(&e.actor.id)
                        {
                            self.waiting.insert(
                                e.actor.id.clone(),
                                Waiting {
                                    id: e.id.clone(),
                                    to: d.to.clone(),
                                    kind: d.kind.clone(),
                                    text: d.text.clone(),
                                    since: ts,
                                    rung: false,
                                },
                            );
                        }
                        // Any tell from the lead to the waiting agent is the answer, unless
                        // it was written before the question.
                        let from = e.actor.id.as_str();
                        if self.waiting.get(&d.to).is_some_and(|w| {
                            ts > w.since && (w.to == from || self.recipient(&w.to) == Some(from))
                        }) {
                            self.waiting.remove(&d.to);
                        }
                    }
                    ActorKind::Host if d.kind == STILL_WAITING => {
                        if let Some(w) = self
                            .waiting
                            .values_mut()
                            .find(|w| Some(&w.id) == e.re.as_ref())
                        {
                            w.rung = true;
                        }
                    }
                    ActorKind::Host if ["IDLE", "HELD", "UNMANAGED"].contains(&d.kind.as_str()) => {
                        self.host_ring(d, e.re.as_deref(), ts);
                    }
                    ActorKind::Host
                        if [
                            "HUNG",
                            "STALLED",
                            "ESCALATED",
                            "QUOTA",
                            "SPAWN-FAILED",
                            "NEVER_STARTED",
                        ]
                        .contains(&d.kind.as_str()) =>
                    {
                        self.host_stall_notice(&e.actor.id, &e.id, d, e.re.as_deref(), ts);
                    }
                    _ => {}
                }
                // A host's coordinator digest moves every tell it names into `digested`: the
                // recipient sees the digest alone, and reading it below acks them all. A digest
                // whose tells are all gone already (a host's view lagging) is dropped.
                if d.kind == TELL_DIGEST && e.actor.kind == ActorKind::Host {
                    let mut open = false;
                    for id in &d.closes {
                        // A digest never holds a digest: reading the outer one would leave
                        // the inner one's tells behind.
                        if self.mail.get(id).is_some_and(|m| m.msg.kind == TELL_DIGEST) {
                            continue;
                        }
                        open |= self.move_mail(id, MailEvent::Digest { digest: &e.id });
                    }
                    if !open {
                        return;
                    }
                }
                // A host's dead letter takes the tell it names (`re`) off the recipient's queue.
                // One for a tell already read or handed over (a host's view lagging) is dropped.
                // A digest hands over every tell in `closes`.
                if d.kind == DEADLETTER && e.actor.kind == ActorKind::Host {
                    let mut open = false;
                    for id in e.re.iter().chain(&d.closes) {
                        let letter = MailEvent::DeadLetter {
                            letter: &e.id,
                            at: ts,
                        };
                        // A digest handed over takes the tells it stands for with it.
                        if self.move_mail(id, letter) {
                            open = true;
                            for batched in self.batched(id) {
                                self.move_mail(&batched, letter);
                            }
                        }
                    }
                    if !open {
                        return;
                    }
                }
                // A host's `UNREAD` marks the tell it names as handed back, which stays queued. One
                // for a tell no longer queued (a host's view lagging) is dropped.
                if d.kind == UNREAD && e.actor.kind == ActorKind::Host {
                    let queued: Vec<String> =
                        e.re.iter()
                            .chain(&d.closes)
                            .filter(|id| {
                                !self.escalated.contains(*id)
                                    && self.mail.get(*id).is_some_and(Mail::queued)
                            })
                            .cloned()
                            .collect();
                    if queued.is_empty() {
                        return;
                    }
                    self.escalated.extend(queued);
                }
                self.mail.entry(e.id.clone()).or_insert_with(|| {
                    Mail::sent(Msg {
                        from: e.actor.id.clone(),
                        to: d.to.clone(),
                        kind: d.kind.clone(),
                        reference: d.reference.clone(),
                        text: d.text.clone(),
                        since: ts,
                    })
                });
            }
            Known::MsgDelivered(d) => {
                if let Some(re) = &e.re {
                    // Only the recipient's host rings it: a `msg.delivered` from another host, or for
                    // an earlier holder of its role, is refused.
                    // One naming a session needs that agent up, in that session.
                    let current = d.session.as_ref().is_none_or(|s| {
                        self.agents
                            .get(&d.to)
                            .is_some_and(|a| a.session.is_empty() || a.session == *s)
                    });
                    // A vacant role has no recipient: nobody's ring counts.
                    let from_host = self.mail.get(re).is_none_or(|m| {
                        self.recipient(&m.msg.to).is_some_and(|to| {
                            current
                                && to == d.to
                                && agent_host(to).is_none_or(|h| {
                                    e.actor.kind == ActorKind::Host
                                        && e.actor.id == format!("host:{h}")
                                })
                        })
                    });
                    // Only a ring that asked for an ack leaves the tell unread: one older than the ack
                    // (an upgrade folding its log) never comes back. `attempts: 0` closes a stale
                    // report unrung: nothing was shown, nothing to read.
                    let shown = d.ack && d.attempts != Some(0);
                    self.move_mail(
                        re,
                        MailEvent::Ring {
                            at: ts,
                            shown,
                            from_host,
                            to: &d.to,
                        },
                    );
                    if from_host {
                        for a in self.answers.values_mut().filter(|a| &a.msg == re) {
                            a.acked.get_or_insert(ts);
                        }
                        if d.attempts != Some(0) {
                            self.stall_delivered(re, &d.to, ts);
                            for batched in self.batched(re) {
                                self.stall_delivered(&batched, &d.to, ts);
                            }
                        }
                    }
                }
            }
            // Only the recipient's own read counts: the agent `to` names, or holds as a role.
            Known::MsgRead(_) => {
                if let Some(re) = &e.re
                    && let Some(m) = self.mail.get(re).map(|m| &m.msg)
                    && (m.to == e.actor.id || self.recipient(&m.to) == Some(e.actor.id.as_str()))
                {
                    let digest = m.kind == TELL_DIGEST;
                    let read = MailEvent::Read {
                        by: &e.actor.id,
                        at: ts,
                    };
                    if self.move_mail(re, read) {
                        if digest {
                            for id in self.batched(re) {
                                self.move_mail(&id, read);
                            }
                        }
                        if self
                            .agents
                            .get(&e.actor.id)
                            .is_some_and(|a| a.state == AgentState::Working)
                            && !self.deaf_flip(&e.actor.id)
                        {
                            self.stall_move(
                                &e.actor.id,
                                crate::stall::LadderInput::Reset { at: ts },
                            );
                        }
                    }
                }
            }
            Known::Handoff(_) => {
                let event_id = e.id.clone();
                if let Some(t) = e.task.as_deref().and_then(|id| self.tasks.get_mut(id)) {
                    t.handoffs.push(event_id);
                }
            }
            Known::SpawnRequested(d) => {
                match &e.re {
                    // The retry's request names its `spawn.queued`: while that entry has not
                    // folded the request waits — a merge is not causal, and it exists only
                    // through the entry.
                    Some(re) if !self.queued.contains_key(re) => {
                        self.early_queue_events.entry(re.clone()).or_default().push(
                            EarlyQueueEvent {
                                at: ts,
                                actor: e.actor.id.clone(),
                                kind: EarlyQueueKind::Requested {
                                    id: e.id.clone(),
                                    request: d.clone(),
                                    project: e.project.clone(),
                                },
                            },
                        );
                    }
                    Some(re) => {
                        if self.queue_request(re, &e.id, &e.actor.id, ts) {
                            self.insert_spawn(
                                &e.id,
                                (**d).clone(),
                                e.actor.id.clone(),
                                e.project.clone(),
                                ts,
                            );
                        }
                    }
                    None => {
                        self.insert_spawn(
                            &e.id,
                            (**d).clone(),
                            e.actor.id.clone(),
                            e.project.clone(),
                            ts,
                        );
                    }
                }
            }
            Known::SpawnQueued(d) => {
                self.queued.insert(
                    e.id.clone(),
                    crate::queued::Queued {
                        request: d.clone(),
                        by: e.actor.id.clone(),
                        project: e.project.clone(),
                        since: ts,
                        phase: crate::queued::Phase::default(),
                        tell_sent: false,
                    },
                );
                // What named it in `re` before it folded replays now, in time order.
                let mut early = self.early_queue_events.remove(&e.id).unwrap_or_default();
                early.sort_by_key(|ev| ev.at);
                for ev in early {
                    self.apply_queue_event(&e.id, ev);
                }
            }
            // The requester drops its own; every other outcome is the retrying host's.
            Known::SpawnUnqueued(d) => {
                if let Some(re) = &e.re {
                    self.queue_event(
                        re,
                        EarlyQueueEvent {
                            at: ts,
                            actor: e.actor.id.clone(),
                            kind: EarlyQueueKind::Unqueued {
                                outcome: d.outcome,
                                detail: d.detail.clone(),
                            },
                        },
                    );
                }
            }
            // The retry claim of the entry's host: a `spawn.retry` names the attempt it runs.
            Known::SpawnRetry(d) => {
                if let Some(re) = &e.re {
                    self.queue_event(
                        re,
                        EarlyQueueEvent {
                            at: ts,
                            actor: e.actor.id.clone(),
                            kind: EarlyQueueKind::Retry { attempt: d.attempt },
                        },
                    );
                }
            }
            // Only its own host may report or clear these: they are kill proof (#506).
            Known::AgentUnmanaged(crate::event::AgentUnmanaged { host, .. })
            | Known::ProcessOrphaned(crate::event::ProcessOrphaned { host, .. })
                if e.actor.kind != crate::event::ActorKind::Host
                    || e.actor.id != format!("host:{host}") => {}
            Known::AgentUnmanaged(d) => {
                let key = format!("{}:{}", d.host, d.pid);
                match &d.program {
                    Some(program) => {
                        self.unmanaged.insert(
                            key,
                            Unmanaged {
                                host: d.host.clone(),
                                pid: d.pid,
                                program: program.clone(),
                                cwd: d.cwd.clone(),
                                since: d.since.unwrap_or(ts),
                            },
                        );
                    }
                    None => {
                        self.unmanaged.remove(&key);
                    }
                }
            }
            Known::ProcessOrphaned(d) => {
                if d.why.is_some() {
                    self.end_expired_keep_for_proof(&d.host, d.pid, d.started, ts);
                }
                self.write_proof(
                    &d.host,
                    d.pid,
                    ProofWrite::Scan {
                        started: d.started,
                        cwd: d.cwd.clone(),
                        why: d.why.clone(),
                        since: d.since,
                        at: ts,
                    },
                );
            }
            // Only its own host may report or clear a service's ownership.
            Known::ProcessService(d)
                if e.actor.kind != crate::event::ActorKind::Host
                    || e.actor.id != format!("host:{}", d.host) => {}
            Known::ProcessService(d) => {
                if d.unit.is_some() {
                    self.end_expired_keep_for_proof(&d.host, d.pid, d.started, ts);
                }
                let record = match (&d.unit, d.started) {
                    (Some(unit), Some(started)) => {
                        let since = self
                            .proof(&d.host, d.pid)
                            .and_then(ProcProof::service)
                            .filter(|s| s.started == started)
                            .map_or(ts, |s| s.since);
                        Some(Service {
                            host: d.host.clone(),
                            pid: d.pid,
                            unit: unit.clone(),
                            started,
                            since,
                        })
                    }
                    (Some(_), None) => None,
                    (None, _) => None,
                };
                if d.unit.is_none() || record.is_some() {
                    self.write_proof(
                        &d.host,
                        d.pid,
                        ProofWrite::Service {
                            record,
                            clear_started: d.started,
                            at: ts,
                        },
                    );
                }
            }
            // Only its own host may end a keep from the process table: it proves the attempt
            // the keep named is gone or a zombie.
            Known::ProcessUnkept(d)
                if e.actor.kind != crate::event::ActorKind::Host
                    || e.actor.id != format!("host:{}", d.host) => {}
            Known::ProcessUnkept(d) => {
                self.write_proof(
                    &d.host,
                    d.pid,
                    ProofWrite::EndKeep {
                        started: Some(d.started),
                        at: ts,
                    },
                );
            }
            // A keep is written by an agent. Wherever the writer's pane is, the fold checks
            // the standing `keep_owner` asks because a host's token must not silence processes
            // in another agent's name: keeper and owner are up, and the writer is the owner, in
            // the owner's lead chain, or a domain-lead or the root-coordinator.
            Known::ProcessKept(d)
                if e.actor.kind != crate::event::ActorKind::Agent
                    || d.until.is_some_and(|until| until <= ts)
                    || !self.may_keep(&e.actor.id, &d.agent) => {}
            Known::ProcessKept(d) => {
                self.write_proof(
                    &d.host,
                    d.pid,
                    ProofWrite::Keep {
                        record: Kept {
                            host: d.host.clone(),
                            pid: d.pid,
                            agent: d.agent.clone(),
                            by: e.actor.id.clone(),
                            why: d.why.clone(),
                            until: d.until,
                            started: d.started,
                            cwd: d.cwd.clone(),
                            since: ts,
                        },
                        at: ts,
                    },
                );
            }
            // A detached group: the agent it names records it, from its own host only —
            // an agent must not write another host's pids — and a key another agent
            // holds is never stolen. Only its host clears it (the leader is gone or its
            // pid was reused).
            Known::ProcessDetached(d) => {
                let key = format!("{}:{}", d.host, d.pid);
                match d.started {
                    Some(started)
                        if e.actor.kind == crate::event::ActorKind::Agent
                            && e.actor.id == d.agent
                            && agent_host(&d.agent) == Some(d.host.as_str())
                            && self.detached.get(&key).is_none_or(|x| x.agent == d.agent) =>
                    {
                        if let Some(sid) = d.sid {
                            let j = self
                                .job_sessions
                                .entry(format!("{}:{sid}", d.host))
                                .or_insert_with(|| JobSession {
                                    agent: d.agent.clone(),
                                    started,
                                });
                            // Another agent's session is never this one's: its `started` is its own
                            // claim. A reuse by another agent goes through the host's end (#477).
                            if j.agent == d.agent {
                                j.started = if d.pid == sid && started > j.started {
                                    // Its own later leader: the old session ended, the number
                                    // was reused.
                                    started
                                } else {
                                    j.started.min(started)
                                };
                            }
                            // Otherwise another agent's session is never this one's.
                        }
                        self.detached.insert(
                            key,
                            Detached {
                                host: d.host.clone(),
                                pid: d.pid,
                                agent: d.agent.clone(),
                                cmd: d.cmd.clone(),
                                started,
                                since: ts,
                            },
                        );
                    }
                    None if e.actor.kind == crate::event::ActorKind::Host
                        && e.actor.id == format!("host:{}", d.host) =>
                    {
                        // With `sid`: the session ended (#470), which names no group (#477).
                        match d.sid {
                            Some(sid) => {
                                let skey = format!("{}:{sid}", d.host);
                                let ended = self.job_sessions.remove(&skey);
                                // The host saw the session end or its number reused: a group
                                // record that leads it and started after it is the new session
                                // (#477), whoever's.
                                if let Some(new) = self
                                    .detached
                                    .get(&skey)
                                    .filter(|g| ended.is_none_or(|j| g.started > j.started))
                                {
                                    self.job_sessions.insert(
                                        skey,
                                        JobSession {
                                            agent: new.agent.clone(),
                                            started: new.started,
                                        },
                                    );
                                }
                            }
                            None => {
                                self.detached.remove(&key);
                            }
                        }
                    }
                    _ => {}
                }
            }
            // A hot group's kill proof comes from the orphan reports; only its own host may
            // report or clear it.
            Known::ProcessHog(d)
                if e.actor.kind != crate::event::ActorKind::Host
                    || e.actor.id != format!("host:{}", d.host) => {}
            Known::ProcessHog(d) => {
                let key = format!("{}:{}", d.host, d.pgid);
                if d.cpu_pct.is_none() && d.stopped.is_none() {
                    self.hogs.remove(&key);
                } else {
                    let since = self
                        .hogs
                        .get(&key)
                        .filter(|h| h.hog.started == d.started)
                        .and_then(|h| h.hog.since);
                    self.hogs.insert(
                        key,
                        Hog {
                            hog: ProcessHog {
                                since: since.or(d.since).or(Some(ts)),
                                ..d.clone()
                            },
                            ts,
                        },
                    );
                }
            }
            // Kill proof: only the host it names may report or clear it.
            Known::ProcessHung(d)
                if e.actor.kind != crate::event::ActorKind::Host
                    || e.actor.id != format!("host:{}", d.host) => {}
            Known::ProcessHung(d) => {
                let key = format!("{}:{}", d.host, d.pid);
                match hang_next(self.hung.get(&key), d, ts) {
                    Some(HangMove::Store(r)) => {
                        self.hung.insert(key, r);
                    }
                    Some(HangMove::Clear) => {
                        self.hung.remove(&key);
                    }
                    None => {}
                }
            }
            // Only the host it names may start its spawn, for the agent it asked for, before
            // an answer (#503).
            Known::SpawnStarted(d) => {
                let legal = e.re.as_ref().is_some_and(|re| {
                    self.spawns.get(re).is_some_and(|s| {
                        e.actor.id == format!("host:{}", s.request.host)
                            && d.agent == s.request.agent
                    }) && spawn_next(self.spawn_phase(re), SpawnStep::Start).is_some()
                });
                if legal && let Some(re) = &e.re {
                    let start = SpawnStart {
                        run: d.run.clone(),
                        at: ts,
                    };
                    if let Some(s) = self.spawns.get_mut(re) {
                        self.spawn_started.insert(re.clone(), start.clone());
                        s.phase = SpawnPhase::Running { start };
                    }
                }
            }
            // Only the host it names may answer, for the agent it asked for, and only where the
            // spawn table lists the move (#503). When the answer folds first, keep it: the
            // request's own fold applies the valid ones in order.
            Known::SpawnResult(d) => {
                if let Some(re) = &e.re {
                    if self.spawns.contains_key(re) {
                        if self.answer_spawn(re, &e.actor.id, d, ts) {
                            self.apply_handoff_result(re, d, ts);
                        }
                    } else {
                        self.early_spawn_results
                            .entry(re.clone())
                            .or_default()
                            .push(EarlySpawnResult {
                                result: d.clone(),
                                by: e.actor.id.clone(),
                                at: ts,
                            });
                    }
                }
            }
            // The hub materializes this command before appending; it is never journal data.
            Known::SpawnFollowup(_) => {
                self.unknown += 1;
            }
            Known::RetireRequested(d) => 'ask: {
                // The idle rule asks from a snapshot: not of an agent that works or has worked
                // since, and not while an earlier ask of its still runs.
                if d.rule.as_deref() == Some(crate::idle::AUTO_RETIRE_RULE)
                    && (self.agents.get(&d.agent).is_none_or(|a| {
                        a.state == AgentState::Working || !a.is_stretch(e.re.as_deref())
                    }) || self.retires.values().any(|r| {
                        r.open() && r.request.agent == d.agent && r.request.rule == d.rule
                    }))
                {
                    break 'ask;
                }
                let life = self.agents.get(&d.agent).map(|a| a.life.clone());
                self.retires.insert(
                    e.id.clone(),
                    Retire::requested(d.clone(), e.actor.id.clone(), e.project.clone(), ts, life),
                );
            }
            Known::RetireResult(d) => {
                let release =
                    e.re.as_ref()
                        .and_then(|re| self.retires.get_mut(re))
                        .is_some_and(|r| {
                            let respawned = respawned(&self.spawns, &r.request.agent, r.since);
                            r.answer(&e.actor.id, d, respawned) && r.removed()
                        });
                if release {
                    self.release_tasks_of(&d.agent);
                    let keys: Vec<String> = self
                        .proofs
                        .iter()
                        .filter_map(|(key, p)| {
                            p.kept().filter(|k| k.agent == d.agent).map(|_| key.clone())
                        })
                        .collect();
                    for key in keys {
                        if let Some(p) = self.proofs.get(&key) {
                            let (host, pid) = (p.host.clone(), p.pid);
                            self.write_proof(
                                &host,
                                pid,
                                ProofWrite::EndKeep {
                                    started: None,
                                    at: ts,
                                },
                            );
                        }
                    }
                }
            }
            Known::TreesRequested(d) => {
                self.sweeps.insert(
                    e.id.clone(),
                    Sweep {
                        request: d.clone(),
                        by: e.actor.id.clone(),
                        result: None,
                        since: ts,
                    },
                );
            }
            // Only the host it names may answer, and only once.
            Known::TreesResult(d) => {
                if let Some(re) = &e.re
                    && let Some(w) = self.sweeps.get_mut(re)
                    && w.result.is_none()
                    && e.actor.id == format!("host:{}", w.request.host)
                {
                    w.result = Some(d.clone());
                }
            }
            Known::MergeRequested(d) => {
                self.merges.insert(
                    e.id.clone(),
                    Merge {
                        request: d.clone(),
                        by: e.actor.id.clone(),
                        project: e.project.clone(),
                        result: None,
                        since: ts,
                    },
                );
            }
            // Only the host it names may answer, and only once.
            Known::MergeResult(d) => {
                if let Some(re) = &e.re
                    && let Some(m) = self.merges.get_mut(re)
                    && m.result.is_none()
                    && e.actor.id == format!("host:{}", m.request.host)
                {
                    m.result = Some(d.clone());
                }
            }
            // `merge.done` ends the PR lifecycle in `apply_pr_lifecycle`; no flat slots remain
            // for a late verdict or READY to resurrect.
            Known::MergeDone(_) => {}
            // The canonical lifecycle owns the verdict slot and its ordering. `refused` is
            // judged here because the writer rules read roles, implementer and reviewer spawns.
            Known::ReviewVerdict(_) => {}
            Known::UpdateRequested(d) => {
                self.updates.insert(
                    e.id.clone(),
                    Update {
                        by: e.actor.id.clone(),
                        since: ts,
                        host: d.host.clone(),
                        results: BTreeMap::new(),
                    },
                );
            }
            // Only the host it names may answer for it, and only once.
            Known::UpdateResult(d) => {
                if e.actor.id == format!("host:{}", d.host)
                    && let Some(re) = &e.re
                    && let Some(u) = self.updates.get_mut(re)
                    && u.host.as_deref().is_none_or(|asked| asked == d.host)
                {
                    let from = u.results.get(&d.host).cloned().unwrap_or(HostUpdate::Asked);
                    if let Some(to) = from.next(d) {
                        u.results.insert(d.host.clone(), to);
                    }
                }
            }
            Known::SweepRequested(d) => {
                self.disk_sweeps.insert(
                    e.id.clone(),
                    DiskSweep {
                        by: e.actor.id.clone(),
                        since: ts,
                        host: d.host.clone(),
                        results: BTreeMap::new(),
                    },
                );
            }
            // Only the host it names may answer for it, and only once.
            Known::SweepResult(d) => {
                if e.actor.id == format!("host:{}", d.host)
                    && let Some(re) = &e.re
                    && let Some(u) = self.disk_sweeps.get_mut(re)
                {
                    u.results.entry(d.host.clone()).or_insert_with(|| d.clone());
                }
            }
            // The lifecycle fold carries review reports; no flat state keeps one.
            Known::ReviewPosted(_) => {}
            Known::RotateNudged(d) => {
                if agent_host(&d.agent).is_some_and(|h| e.actor.id == format!("host:{h}"))
                    && self.root_coordinator_holder() == Some(d.agent.as_str())
                {
                    self.rotation_move(
                        &d.agent,
                        RotationInput::Nudge {
                            session: d.session.clone(),
                            at: ts,
                        },
                    );
                }
            }
            // Only the rotating root coordinator's own start counts.
            Known::RotateStarted(d) => {
                if e.actor.id == d.agent && self.root_coordinator_holder() == Some(d.agent.as_str())
                {
                    self.rotation_move(
                        &d.agent,
                        RotationInput::Start {
                            session: d.session.clone(),
                            attempt: d.attempt,
                            at: ts,
                        },
                    );
                }
            }
            // Only the rotating coordinator's own session-and-attempt report, or its host's,
            // counts. A legacy report without either is ambiguous by design — it can be the late
            // report of an old incarnation — so the fold leaves it in the log but changes no
            // rotation state.
            Known::RotateFailed(d) => {
                let host_report =
                    agent_host(&d.agent).is_some_and(|h| e.actor.id == format!("host:{h}"));
                if (e.actor.id == d.agent || host_report)
                    && let (Some(session), Some(attempt)) = (&d.session, d.attempt)
                {
                    // A start already accepted while the agent held the role remains the proof
                    // of this attempt when the role moved before the failure report landed.
                    let rotating_proof = matches!(
                        self.rotations.get(&d.agent),
                        Some(Rotation::Rotating {
                            session: current_session,
                            attempt: current_attempt,
                            ..
                        }) if current_session == session && *current_attempt == attempt
                    );
                    if self.root_coordinator_holder() == Some(d.agent.as_str()) || rotating_proof {
                        self.rotation_move(
                            &d.agent,
                            RotationInput::Fail {
                                session: session.clone(),
                                attempt,
                                reason: d.reason.clone(),
                                at: ts,
                                at_shell: d.at_shell.unwrap_or(false),
                            },
                        );
                    }
                }
            }
        }
        self.apply_pr_lifecycle(e, k, agent_down_counted);
        // A failure is kept while its host still runs the commit it failed on: nothing will ask
        // that host again until `origin/main` moves, and `doctor` reports it until then. That is
        // the newest update the host answered, and only if that answer failed: a later success
        // (even "already current") clears it, as in `doctor`.
        let mut newest: BTreeMap<&str, (DateTime<Utc>, &str, &HostUpdate)> = BTreeMap::new();
        for (id, u) in &self.updates {
            for (h, r) in &u.results {
                if newest.get(h.as_str()).is_none_or(|(t, _, _)| u.since > *t) {
                    newest.insert(h, (u.since, id, r));
                }
            }
        }
        let keep: HashSet<String> = newest
            .iter()
            .filter(|(h, (_, _, r))| {
                r.failed_on().is_some()
                    && self
                        .hosts
                        .get(**h)
                        .is_some_and(|x| x.commit.as_deref() == r.failed_on())
            })
            .map(|(_, (_, id, _))| id.to_string())
            .collect();
        self.updates
            .retain(|id, u| e.ts - u.since <= UPDATE_KEPT || keep.contains(id));
        self.disk_sweeps
            .retain(|_, u| e.ts - u.since <= UPDATE_KEPT);
        self.answers
            .retain(|_, a| e.ts - a.acked.unwrap_or(a.at) <= ANSWER_KEPT);
        self.withdrawn.retain(|_, w| e.ts - w.at <= ANSWER_KEPT);
        self.gone_trees.retain(|_, at| e.ts - *at <= UPDATE_KEPT);
        self.mail
            .retain(|_, m| m.ended().is_none_or(|at| e.ts - at <= READ_KEPT));
        let mail = &self.mail;
        self.escalated
            .retain(|id| mail.get(id).is_some_and(Mail::queued));
        self.agents.expire(e.ts);
        self.hogs.retain(|_, h| e.ts - h.ts <= HOG_KEPT);
        self.detached.retain(|_, d| e.ts - d.since <= DETACHED_KEPT);
        self.proofs.retain(|_, p| {
            !matches!(p.state, crate::proof::ProofState::Unproved { .. })
                || e.ts - p.at <= PROOF_TOMBSTONE_KEPT
        });
        let expired: Vec<(String, u32)> = self
            .kepts()
            .filter(|k| k.until.is_some_and(|u| u <= e.ts))
            .map(|k| (k.host.clone(), k.pid))
            .collect();
        for (host, pid) in expired {
            self.write_proof(
                &host,
                pid,
                ProofWrite::EndKeep {
                    started: None,
                    at: e.ts,
                },
            );
        }
        // The reducer has no clock: a spawn is pruned once a later event's `ts` is more than
        // SPAWN_KEPT past its answer (or its request, when it was never answered) — but never
        // while its agent is still up, so cap counting cannot lose sight of it.
        self.retires.retain(|_, r| e.ts - r.since <= SPAWN_KEPT);
        self.path_retires
            .retain(|_, r| e.ts - r.since <= SPAWN_KEPT);
        // An answered-ok merge can be only issued to a queue. Its request is the terminal
        // watcher's evidence for as long as the PR lifecycle is open, however long the queue
        // or a host outage lasts; once `merge.done` ends the lifecycle the record prunes.
        let prs = &self.prs;
        self.merges.retain(|_, m| {
            e.ts - m.since <= SPAWN_KEPT
                || (m.result.as_ref().is_some_and(|r| r.ok)
                    && matches!(
                        prs.get(&Self::verdict_key(&m.request.repo, m.request.pr)),
                        Some(crate::pr_lifecycle::PrLifecycle::Open(_))
                    ))
        });
        self.sweeps.retain(|_, w| e.ts - w.since <= SPAWN_KEPT);
        self.early_spawn_results.retain(|_, answers| {
            answers.retain(|answer| e.ts - answer.at <= SPAWN_KEPT);
            !answers.is_empty()
        });
        let agents = &self.agents;
        self.spawns.retain(|_, s| {
            agents.contains_key(&s.request.agent)
                || agents.returning(&s.request.agent)
                || e.ts - s.answered().unwrap_or(s.since) <= SPAWN_KEPT
        });
        self.spawn_started
            .retain(|id, _| self.spawns.contains_key(id));
        // `Left` is the queue's proof of the outcome — a refused request, a won drop — for
        // SPAWN_KEPT after it closed; open entries stay (their `MAX_WAIT` is `due`'s business).
        self.queued.retain(|_, q| match &q.phase {
            crate::queued::Phase::Left { at, .. } => e.ts - *at <= SPAWN_KEPT,
            _ => true,
        });
        self.early_queue_events.retain(|_, evs| {
            evs.retain(|ev| e.ts - ev.at <= SPAWN_KEPT);
            !evs.is_empty()
        });
    }

    /// The (repo, worktree, issue) to retire when `agent`'s last pane on `host` closes: the worktree of
    /// its latest answered-ok spawn, if the fleet MADE that tree (some spawn with no `worktree`
    /// in its request answered with it) and no newer spawn handed it to another agent. A handoff
    /// therefore retires nothing until its last agent closes; a spawn into an existing
    /// directory (a main checkout) never retires anything.
    pub fn retire_target(&self, agent: &str, host: &str) -> Option<(String, String, Option<u64>)> {
        let ok = |s: &Spawn| s.result().filter(|r| r.ok).and_then(|r| r.worktree.clone());
        let (mine, tree) = self
            .spawns
            .values()
            .filter(|s| s.request.host == host && s.request.agent == agent)
            .filter_map(|s| ok(s).map(|t| (s, t)))
            .max_by_key(|(s, _)| s.since)?;
        // A READY reviewer works in its author's tree (#569): never its own to retire.
        if crate::review::borrowed(self, mine) {
            return None;
        }
        // A handoff answers the canonical spelling of the tree its request names; an older
        // record may still carry the request's spelling. Follow the replacements back, so the
        // maker's spelling is known however many handoffs ago the spelling changed.
        let mut spellings: HashSet<&str> = [Some(tree.as_str()), mine.request.worktree.as_deref()]
            .into_iter()
            .flatten()
            .collect();
        let mut seen: HashSet<&str> = [mine.request.agent.as_str()].into();
        let mut at = mine;
        while let Some(replaced) = at.request.replaces.as_deref() {
            let agent = self.replaced_agent(replaced);
            if !seen.insert(agent) {
                break;
            }
            let Some((_, prev)) = self
                .replacement_target(replaced)
                .filter(|(_, s)| s.since < at.since)
            else {
                break;
            };
            let prev_spellings: HashSet<&str> = [
                prev.request.worktree.as_deref(),
                prev.result()
                    .filter(|r| r.ok)
                    .and_then(|r| r.worktree.as_deref()),
            ]
            .into_iter()
            .flatten()
            .collect();
            // A replacement hands over the tree its request names. Without a shared spelling this
            // is not that chain: importing the record would mark an unrelated tree as fleet-made.
            if spellings.is_disjoint(&prev_spellings) {
                break;
            }
            spellings.extend(prev_spellings);
            at = prev;
        }
        let made = self.spawns.values().any(|s| {
            s.request.worktree.is_none()
                && !s.request.in_place
                && ok(s).as_deref().is_some_and(|w| spellings.contains(w))
        });
        // A borrowed submodule checkout is inside its author's tree (#617): retiring that
        // tree would remove the reviewer's cwd with it, so containment holds it too. The rule is
        // deliberately general, since removing an outer tree removes any nested worktree in it.
        // This is a pure path comparison of what the spawns recorded, not a filesystem lookup;
        // `held_by_another` also treats a reviewer whose spawn says it borrowed this agent's
        // tree as inside it, since canonical and recorded path spellings can differ.
        let held = self.held_by_another(agent, mine.since, |w| {
            let claimed = std::path::Path::new(w);
            spellings
                .iter()
                .any(|tree| claimed.starts_with(std::path::Path::new(*tree)))
        });
        (made && !held).then(|| (mine.request.repo.clone(), tree, mine.request.issue))
    }
    /// Whether another agent holds a tree `agent` got by its spawn of `since`: up in it now,
    /// or handed it in a newer spawn that is answered ok or not answered yet (the window before
    /// its pane exists). A reviewer that borrowed it (#569) holds it from its request until it
    /// goes down: it hands nothing on. `names` says whether a path is that tree; the reviewer
    /// spawn's author metadata also answers that when canonical and recorded spellings differ.
    pub(crate) fn held_by_another(
        &self,
        agent: &str,
        since: DateTime<Utc>,
        names: impl Fn(&str) -> bool,
    ) -> bool {
        self.spawns.values().any(|s| {
            let in_tree = s.result().is_some_and(|r| r.ok)
                && (s
                    .result()
                    .and_then(|r| r.worktree.as_deref())
                    .is_some_and(&names)
                    || s.request.worktree.as_deref().is_some_and(&names));
            let pending = s.result().is_none() && s.request.worktree.as_deref().is_some_and(&names);
            let up = self.agents.contains_key(&s.request.agent);
            let borrowed_root = crate::review::borrowed_root(self, s);
            let borrows_agent = borrowed_root
                .and_then(|sp| crate::review::made_parts(&sp.request.why))
                .is_some_and(|(worker, ..)| worker == agent);
            s.request.agent != agent
                && if borrowed_root.is_some() {
                    let down = self
                        .agents
                        .away_since(&s.request.agent)
                        .is_some_and(|t| t >= s.answered().unwrap_or(s.since));
                    pending || (in_tree || borrows_agent) && (up || !down)
                } else {
                    in_tree && up || s.since > since && (in_tree || pending)
                }
        })
    }

    /// Where the spawn `id` stands, read from its answer and its start (#503).
    /// Folds `by`'s answer `d` at `at` into spawn `id`: only the host it names may answer, for
    /// the agent it asked for, only where the spawn table lists the move (#503), and never a
    /// success for a tree a retire owns (#505).
    fn answer_spawn(&mut self, id: &str, by: &str, d: &SpawnResult, at: DateTime<Utc>) -> bool {
        let step = if d.ok {
            SpawnStep::Ok
        } else if d.error.as_deref() == Some(SPAWN_EXPIRED) {
            SpawnStep::Expire
        } else {
            SpawnStep::Fail
        };
        if self
            .spawns
            .get(id)
            .is_some_and(|s| by == format!("host:{}", s.request.host) && d.agent == s.request.agent)
            && spawn_next(self.spawn_phase(id), step).is_some()
            && let Some(s) = self.spawns.get_mut(id)
            // A retire owns the tree this spawn claims: a success for it is refused (#505).
            && !(d.ok && retire_owns_landed(&self.retiring, &s.request, d.worktree.as_deref()))
        {
            if d.ok {
                self.spawned.insert(s.request.agent.clone());
            }
            s.phase = terminal_answer(d.clone(), at);
            return true;
        }
        false
    }

    /// The down of the pane a replaced incarnation's own spawn result named closes that
    /// incarnation. A down of another session is refused before this is called, and a pane the
    /// handoff did not name never closes it (#640).
    fn close_handed_off(&mut self, agent: &str, pane: &str) {
        for sp in self.spawns.values_mut() {
            if sp.request.agent != agent
                || sp.result().and_then(|r| r.pane.as_deref()) != Some(pane)
            {
                continue;
            }
            if let Some(next) = crate::handoff::next(&sp.handoff, &crate::handoff::Input::OldClosed)
            {
                sp.handoff = next;
            }
        }
    }

    /// Fold a replacement spawn's accepted result into the handoff state of the spawn it
    /// replaces. The input names the replacement request's id, so a result of any other
    /// attempt is refused by the table.
    fn apply_handoff_result(&mut self, replacement: &str, d: &SpawnResult, at: DateTime<Utc>) {
        let Some(replacing) = self.spawns.get(replacement) else {
            return;
        };
        let Some(replaces) = replacing.request.replaces.as_deref() else {
            return;
        };
        let Some((target, _)) = self.replacement_target(replaces) else {
            return;
        };
        let target = target.clone();
        let input = crate::handoff::Input::Result {
            spawn: replacement.to_string(),
            agent: d.agent.clone(),
            ok: d.ok,
            error: d.error.clone(),
            at,
        };
        if let Some(sp) = self.spawns.get_mut(&target)
            && let Some(next) = crate::handoff::next(&sp.handoff, &input)
        {
            sp.handoff = next;
        }
    }

    /// A `spawn.requested` naming the queue entry `re` closes it `started`, and so may exist;
    /// an entry already `Left` refuses it — a drop or a start that folded first wins, and no
    /// host ever runs a request that folded refused.
    fn queue_request(&mut self, re: &str, id: &str, actor: &str, at: DateTime<Utc>) -> bool {
        let Some(q) = self.queued.get_mut(re) else {
            return false;
        };
        // The retry is written as the requester: no one else's counts. Its host may differ
        // from the entry's: the retry's `decide` can reroute.
        if actor != q.by {
            return false;
        }
        match crate::queued::next(
            &q.phase,
            &crate::queued::Move::Started {
                spawn: Some(id),
                at,
            },
        ) {
            Some(p) => {
                q.phase = p;
                true
            }
            None => false,
        }
    }

    /// The `spawn.requested` half of the fold arm, shared by the live path and the replay of
    /// one that folded before its `spawn.queued` did.
    fn insert_spawn(
        &mut self,
        id: &str,
        d: SpawnRequested,
        by: String,
        project: String,
        at: DateTime<Utc>,
    ) {
        // Resolve the target before inserting this request: `replaces` names the replaced
        // incarnation's spawn id or its agent id, never this replacement's own.
        let target = d
            .replaces
            .as_deref()
            .and_then(|r| self.replacement_target_before(r, at))
            .map(|(id, _)| id.clone());
        let input = crate::handoff::Input::Request {
            spawn: id.to_string(),
            to: d.profile.clone(),
            why: d.handoff.unwrap_or(crate::handoff::Why::Manual),
            at,
        };
        let spawn = Spawn::requested(d, by, project, at);
        self.spawns.insert(id.to_string(), spawn);
        if let Some(sp) = target.and_then(|t| self.spawns.get_mut(&t))
            && let Some(next) = crate::handoff::next(&sp.handoff, &input)
        {
            sp.handoff = next;
        }
        let mut early = self.early_spawn_results.remove(id).unwrap_or_default();
        early.sort_by_key(|answer| answer.at);
        for answer in early {
            if self.answer_spawn(id, &answer.by, &answer.result, answer.at) {
                self.apply_handoff_result(id, &answer.result, answer.at);
            }
        }
    }

    /// `ev` names the `spawn.queued` `re`: apply it when the entry exists, else hold it —
    /// replica order is not causal, so it replays when the entry itself folds.
    fn queue_event(&mut self, re: &str, ev: EarlyQueueEvent) {
        if self.queued.contains_key(re) {
            self.apply_queue_event(re, ev);
        } else {
            self.early_queue_events
                .entry(re.to_string())
                .or_default()
                .push(ev);
        }
    }

    /// One `re`-linked queue event against the entry's transition table (`queued::next`);
    /// the writer check lives here too, so a replayed early event cannot skip it.
    fn apply_queue_event(&mut self, re: &str, ev: EarlyQueueEvent) {
        let host = self
            .queued
            .get(re)
            .map(|q| format!("host:{}", q.request.host));
        match ev.kind {
            EarlyQueueKind::Retry { attempt } => {
                if let Some(q) = self.queued.get_mut(re)
                    && Some(&ev.actor) == host.as_ref()
                    && let Some(p) = crate::queued::next(
                        &q.phase,
                        &crate::queued::Move::Try { attempt, at: ev.at },
                    )
                {
                    q.phase = p;
                }
            }
            EarlyQueueKind::Unqueued { outcome, detail } => {
                let Some(q) = self.queued.get_mut(re) else {
                    return;
                };
                // The requester drops its own; every other outcome is the retrying host's.
                let legit = match outcome {
                    Unqueued::Dropped => ev.actor == q.by,
                    _ => Some(&ev.actor) == host.as_ref(),
                };
                if !legit {
                    return;
                }
                let mv = match outcome {
                    Unqueued::Started => crate::queued::Move::Started {
                        spawn: None,
                        at: ev.at,
                    },
                    Unqueued::Dropped => crate::queued::Move::Dropped {
                        detail: &detail,
                        at: ev.at,
                    },
                    Unqueued::Expired => crate::queued::Move::Expired {
                        detail: &detail,
                        at: ev.at,
                    },
                    Unqueued::Failed => crate::queued::Move::Failed {
                        detail: &detail,
                        at: ev.at,
                    },
                };
                if let Some(p) = crate::queued::next(&q.phase, &mv) {
                    q.phase = p;
                    if q.tell_sent
                        && let Some(told) =
                            crate::queued::next(&q.phase, &crate::queued::Move::Told)
                    {
                        q.phase = told;
                    }
                }
            }
            EarlyQueueKind::Requested {
                id,
                request,
                project,
            } => {
                if self.queue_request(re, &id, &ev.actor, ev.at) {
                    self.insert_spawn(&id, *request, ev.actor, project, ev.at);
                }
            }
        }
    }

    /// Puts each unanswered spawn a received `/state` says was started back on `Running`.
    pub fn read_starts(&mut self) {
        for (id, start) in &self.spawn_started {
            if let Some(s) = self.spawns.get_mut(id)
                && s.phase == SpawnPhase::Requested
            {
                s.phase = SpawnPhase::Running {
                    start: start.clone(),
                };
            }
        }
    }

    pub fn spawn_phase(&self, id: &str) -> SpawnPhaseKind {
        self.spawns
            .get(id)
            .map_or(SpawnPhaseKind::Requested, |s| s.phase.kind())
    }

    /// The worktree the fleet assigned each agent at spawn on `host`, by agent id: the host's
    /// `spawn.result`, never where the agent's pane stands now (`usage.cwd` follows a `cd`).
    /// Exact rule: among the spawns of an agent that is up (in `agents`) on `host`, drop any the
    /// agent requested for itself, and any not answered `ok` with a worktree; the one requested
    /// LAST (`since`) gives the root. An agent re-spawned into a new worktree so moves with it.
    /// An up agent no one else spawned here (started by hand) has its `first_cwd`; one whose spawn
    /// failed or is unanswered, or with neither, has `None`.
    ///
    /// Threat model: `kill` guards against honest-but-mistaken agents, not deliberate
    /// impersonation. The hub's one shared bearer token already lets any holder post as any
    /// actor id, a fleet-wide limit out of scope here.
    pub fn assigned_worktrees(&self, host: &str) -> Vec<(String, Option<String>)> {
        self.assigned_worktree_details(host)
            .into_iter()
            .map(|a| (a.agent, a.worktree))
            .collect()
    }

    /// `assigned_worktrees`, with whether the assigning spawn was `--in-place` or inherited that
    /// home through a handoff chain: that checkout is the agent's home, where a spawn into an
    /// existing checkout is not.
    pub fn assigned_worktree_details(&self, host: &str) -> Vec<AssignedWorktree> {
        // Home semantics follow the work through handoffs, even one written before the request
        // itself carried the bit. Only successful, externally requested spawns prove the chain;
        // a failed handoff does not erase its parent, matching the assignment rule below.
        let mut ordered: Vec<_> = self.spawns.iter().collect();
        ordered.sort_by(|(ai, a), (bi, b)| a.since.cmp(&b.since).then_with(|| ai.cmp(bi)));
        let mut lineage: BTreeMap<&str, (String, bool)> = BTreeMap::new();
        let mut home_by_event: BTreeMap<&str, bool> = BTreeMap::new();
        for (event, s) in ordered {
            let agent = s.request.agent.as_str();
            if s.request.host != host || s.by == agent {
                continue;
            }
            let Some(tree) = s.result().filter(|r| r.ok).and_then(|r| r.worktree.clone()) else {
                continue;
            };
            let inherited = s
                .request
                .replaces
                .as_deref()
                .map(|old| self.replaced_agent(old))
                .and_then(|old| lineage.get(old))
                .is_some_and(|(old_tree, home)| *home && *old_tree == tree);
            let home = s.request.in_place || inherited;
            home_by_event.insert(event.as_str(), home);
            lineage.insert(agent, (tree, home));
        }
        let mut out: BTreeMap<&str, (DateTime<Utc>, Option<String>, bool)> = BTreeMap::new();
        for (event, s) in self.spawns.iter() {
            let agent = s.request.agent.as_str();
            if s.request.host != host || s.by == agent || !self.agents.contains_key(agent) {
                continue;
            }
            let Some(tree) = s.result().filter(|r| r.ok).and_then(|r| r.worktree.clone()) else {
                out.entry(agent).or_insert((s.since, None, false));
                continue;
            };
            let slot = out.entry(agent).or_insert((s.since, None, false));
            if slot.1.is_none() || s.since >= slot.0 {
                let home = home_by_event.get(event.as_str()).copied().unwrap_or(false);
                *slot = (s.since, Some(tree), home);
            }
        }
        for (id, a) in &self.agents {
            if let (true, Some(cwd)) = (a.host == host, self.first_cwd.get(id)) {
                out.entry(id).or_insert((a.since, Some(cwd.clone()), false));
            }
        }
        out.into_iter()
            .map(|(a, (_, worktree, in_place))| AssignedWorktree {
                agent: a.to_string(),
                worktree,
                in_place,
            })
            .collect()
    }

    /// The questions the board's Inbox shows: asks from a domain lead, implementation lead or root
    /// coordinator, or a host's escalation (#567), open first, then the answered ones.
    /// Implementers, and agents with no declared role, go through their lead.
    pub fn inbox(&self) -> Vec<InboxItem> {
        // A host's escalation rings the root: it shows at the root's level.
        let level = |by: &str| {
            if by.starts_with("host:") {
                return Some(Level::RootCoordinator);
            }
            self.roles
                .get(by)
                .map(|r| r.level)
                .filter(|l| *l >= Level::ImplementationLead)
        };
        let open = self.asks.iter().filter_map(|(id, ask)| {
            Some(InboxItem {
                id: id.clone(),
                level: level(&ask.by)?,
                ask: ask.clone(),
                answer: None,
            })
        });
        let answered = self.answers.iter().filter_map(|(id, a)| {
            Some(InboxItem {
                id: id.clone(),
                level: level(&a.ask.by)?,
                ask: a.ask.clone(),
                answer: Some(a.clone()),
            })
        });
        open.chain(answered).collect()
    }

    /// Open tasks with no live owner, leaving out a `submitted` task that has no owner: that
    /// shape is work queued before any agent exists, not a corpse. A lead that is merely down
    /// keeps its task across the restart, but once no live agent owns it the backlog sweep may
    /// close it.
    pub fn orphaned_tasks(&self) -> Vec<&str> {
        self.tasks
            .iter()
            .filter_map(|(id, t)| {
                if t.state().is_terminal() {
                    return None;
                }
                let orphaned = match t.owner() {
                    Some(owner) => !self.agents.contains_key(owner),
                    None => t.state() != TaskState::Submitted,
                };
                if orphaned { Some(id.as_str()) } else { None }
            })
            .collect()
    }

    /// Whether `agent` holds a level whose tasks survive one incarnation of the agent.
    fn lead_task_owner(&self, agent: &str) -> bool {
        matches!(
            self.roles.get(agent).map(|r| r.level),
            Some(Level::DomainLead | Level::RootCoordinator)
        )
    }

    /// Release on `agent.down`. Domain-lead and root-coordinator tasks survive it: the role
    /// survives the pane, and the lead comes back under the same id.
    fn release_tasks_of_gone(&mut self, agent: &str) {
        if !self.lead_task_owner(agent) {
            self.release_tasks_of(agent);
        }
    }

    /// Whether a spawn of `agent` asked after `since` is pending or succeeded. A failed one
    /// starts no new life.
    pub fn respawned_since(&self, agent: &str, since: DateTime<Utc>) -> bool {
        respawned(&self.spawns, agent, since)
    }

    /// Release every open task `agent` owns and resolve the blockers open on those tasks.
    fn release_tasks_of(&mut self, agent: &str) {
        let releases: Vec<(String, TaskPhase)> = self
            .tasks
            .iter()
            .filter(|(_, t)| !t.state().is_terminal() && t.owner() == Some(agent))
            .filter_map(|(id, t)| {
                self.next_task(&t.phase, TaskMove::OwnerEnded(agent))
                    .ok()
                    .map(|phase| (id.clone(), phase))
            })
            .collect();
        let released: BTreeSet<String> = releases.iter().map(|(id, _)| id.clone()).collect();
        for (id, phase) in releases {
            if let Some(t) = self.tasks.get_mut(&id) {
                t.phase = phase;
            }
        }
        if !released.is_empty() {
            self.blockers.retain(|_, b| {
                b.task
                    .as_deref()
                    .is_none_or(|task| !released.contains(task))
            });
        }
    }

    /// A task first seen through its creation or an ownership-changing event is created on the
    /// spot; a write the table accepts as a no-op is not a sighting.
    fn task_mut(&mut self, id: &str, project: &str, ts: DateTime<Utc>) -> &mut Task {
        self.tasks.entry(id.to_string()).or_insert_with(|| Task {
            project: project.to_string(),
            title: id.to_string(),
            url: None,
            phase: TaskPhase::Queued,
            since: ts,
            lead: None,
            expect: None,
            blocked_by: BTreeSet::new(),
            handoffs: Vec::new(),
        })
    }
}

#[cfg(test)]
mod path_retire_tests {
    use super::*;
    use crate::event::{
        Actor, ActorKind, Envelope, Known, WorktreePathRetireRequested, WorktreePathRetireResult,
        WorktreeRetiring,
    };

    #[test]
    fn exact_host_attempt_and_terminal_result_are_required() {
        let agent = Actor {
            kind: ActorKind::Human,
            id: "human:operator".into(),
        };
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let req = Envelope::new(
            agent,
            "p",
            Known::WorktreePathRetireRequested(WorktreePathRetireRequested {
                host: "h".into(),
                server: "s".into(),
                path: "/w/a".into(),
                decide: None,
            }),
        );
        let id = req.id.clone();
        let mut state = State::default();
        state.tasks.insert(
            "task:p/1".into(),
            Task {
                project: "p".into(),
                title: "retained".into(),
                url: None,
                phase: task_phase_for_test(
                    crate::event::TaskState::Working,
                    Some("agent:h/s/a".into()),
                    Utc::now(),
                ),
                since: Utc::now(),
                lead: None,
                expect: None,
                blocked_by: BTreeSet::new(),
                handoffs: Vec::new(),
            },
        );
        state.apply(&req.into_event());
        let at = Utc::now();
        let start = Envelope::new(
            host.clone(),
            "p",
            Known::WorktreeRetiring(WorktreeRetiring {
                host: "h".into(),
                path: "/w/a".into(),
                by: "h".into(),
                at,
                agent: None,
            }),
        )
        .re(&id);
        state.apply(&start.into_event());
        assert!(
            matches!(state.path_retires[&id].phase, PathRetirePhase::Running { at: x } if x == at)
        );
        let result = |actor: Actor, path: &str, attempt| {
            Envelope::new(
                actor,
                "p",
                Known::WorktreePathRetireResult(WorktreePathRetireResult {
                    host: "h".into(),
                    path: path.into(),
                    ok: true,
                    text: "done".into(),
                    attempt,
                }),
            )
            .re(&id)
            .into_event()
        };
        state.apply(&result(
            Actor {
                kind: ActorKind::Host,
                id: "host:other".into(),
            },
            "/w/a",
            Some(at),
        ));
        state.apply(&result(host.clone(), "/w/other", Some(at)));
        state.apply(&result(
            host.clone(),
            "/w/a",
            Some(at + chrono::Duration::seconds(1)),
        ));
        assert!(matches!(
            state.path_retires[&id].phase,
            PathRetirePhase::Running { .. }
        ));
        state.apply(&result(host.clone(), "/w/a", Some(at)));
        state.apply(&result(host, "/w/a", Some(at)));
        assert!(matches!(
            state.path_retires[&id].phase,
            PathRetirePhase::Finished { .. }
        ));
        assert_eq!(state.tasks["task:p/1"].owner(), Some("agent:h/s/a"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;

    fn ev(kind: ActorKind, body: Known) -> Envelope<Known> {
        let id = match kind {
            ActorKind::Host => "host:h",
            _ => "agent:h/s/a",
        };
        Envelope::new(
            Actor {
                kind,
                id: id.into(),
            },
            "p",
            body,
        )
    }

    #[test]
    fn model_role_selection_rejects_a_previous_generation() {
        let mut state = State::default();
        let up = || {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    kind: Some("opencode".into()),
                    state: AgentState::Idle,
                    pane: Some("ses_one".into()),
                }),
            )
        };
        let first = up();
        state.apply(&first.clone().into_event());
        let mut second = up();
        second.id = ulid::Ulid::from_string(&first.id)
            .unwrap()
            .increment()
            .unwrap()
            .to_string();
        state.apply(&second.clone().into_event());
        let role = |generation: &str| {
            ev(
                ActorKind::Agent,
                Known::AgentRole(AgentRole {
                    agent: "agent:h/s/a".into(),
                    level: Some(Level::Implementer),
                    lead: None,
                    domain: None,
                    model_role: Some("fast".into()),
                }),
            )
            .re(generation)
            .into_event()
        };
        state.apply(&role(&first.id));
        assert!(!state.roles.contains_key("agent:h/s/a"));
        state.apply(&role(&second.id));
        assert_eq!(
            state.roles["agent:h/s/a"].model_role.as_deref(),
            Some("fast")
        );
    }

    #[test]
    fn agent_tells_are_kept_ten_minutes_and_capped() {
        let mut s = State::default();
        let tell = |mins: i64, to: &str| {
            let mut e = ev(
                ActorKind::Agent,
                Known::MsgSent(MsgSent {
                    to: to.into(),
                    kind: "INFO".into(),
                    reference: "x".into(),
                    text: "hi".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event();
            e.ts = "2026-12-06T10:00:00Z".parse::<DateTime<Utc>>().unwrap()
                + chrono::Duration::minutes(mins);
            e
        };
        s.apply(&tell(0, "agent:h/s/x"));
        s.apply(&tell(5, "agent:h/s/y"));
        assert_eq!(s.recent_tells.len(), 2);
        assert_eq!(s.recent_tells[0].from, "agent:h/s/a");
        assert_eq!(s.recent_tells[0].reference, "x");
        s.apply(&tell(11, "agent:h/s/z"));
        let to: Vec<&str> = s.recent_tells.iter().map(|t| t.to.as_str()).collect();
        assert_eq!(to, ["agent:h/s/y", "agent:h/s/z"], "the first aged out");
        for _ in 0..MAX_RECENT_TELLS + 5 {
            s.apply(&tell(11, "agent:h/s/w"));
        }
        assert_eq!(s.recent_tells.len(), MAX_RECENT_TELLS);
    }

    impl State {
        /// Where the doorbell `id` is: sent (waiting for a ring), delivered (not read), or read.
        fn mail_status(&self, id: &str) -> Option<MailStatus> {
            Some(match self.mail.get(id)?.state() {
                MailState::Sent => MailStatus::Sent,
                MailState::Delivered { .. } => MailStatus::Delivered,
                MailState::Digested { .. } => return None,
                MailState::Read { .. } => MailStatus::Read,
                MailState::DeadLettered { .. } => MailStatus::DeadLettered,
                MailState::Dropped { .. } => MailStatus::Dropped,
            })
        }
    }

    fn agent_ev(body: Known) -> Envelope<Known> {
        ev(ActorKind::Agent, body).task("task:p/1")
    }

    /// `rotate.started` and `rotate.failed` are best effort. A lost one must not blind the
    /// fold: any newer attempt of the same incarnation is taken, and it ends an unreported
    /// `Rotating`. Older and duplicate attempts are still refused.
    #[test]
    fn a_newer_attempt_folds_after_a_lost_rotation_fact() {
        let fresh = Rotation::Fresh {
            session: "life".into(),
            last_attempt: 1,
        };
        let start = |attempt| RotationInput::Start {
            session: "life".into(),
            attempt,
            at: Utc::now(),
        };
        let fail = |attempt| RotationInput::Fail {
            session: "life".into(),
            attempt,
            reason: "x".into(),
            at: Utc::now(),
            at_shell: false,
        };
        let skipped = next_rotation(&fresh, &start(3)).expect("attempt 2's start was lost");
        assert!(matches!(skipped, Rotation::Rotating { attempt: 3, .. }));
        let unreported = next_rotation(&skipped, &start(4)).expect("attempt 3's failure was lost");
        assert!(matches!(unreported, Rotation::Rotating { attempt: 4, .. }));
        assert!(matches!(
            next_rotation(&fresh, &fail(3)),
            Some(Rotation::Failed { attempt: 3, .. })
        ));
        assert!(
            next_rotation(&unreported, &start(3)).is_none(),
            "older start"
        );
        assert!(
            next_rotation(&unreported, &fail(3)).is_none(),
            "older failure"
        );
        assert!(
            next_rotation(&fresh, &start(1)).is_none(),
            "repeated attempt"
        );
    }

    /// A stop signal is written as the agent goes idle: it may fold after that state. And
    /// the host's "back at work" clears its own record, never a signal it has not recorded.
    #[test]
    fn a_stop_signal_survives_a_later_state_and_an_unrecorded_clear() {
        let now = Utc::now();
        let p = Stop {
            program: signalled("account", None, "claude", now).unwrap().program,
            recorded: false,
            ..recorded(StuckCause::Account, "", None, now)
        };
        let from = StopState::Stopped(p);
        assert!(next_episode(&from, &EpisodeInput::Unstuck { at: now }).is_none());
        let late = EpisodeInput::Signal {
            kind: SignalKind::Account,
            detail: None,
            program: "claude".into(),
            // Never worked since: the state change after the signal is no replay mark.
            run: DateTime::<Utc>::default(),
            session: "up1".into(),
            at: now,
        };
        assert!(next_episode(&StopState::Running, &late).is_some());
    }

    /// The stopped-episode table: every (state, input) pair it does not list is refused.
    #[test]
    fn an_episode_allows_only_the_listed_moves() {
        let now = Utc::now();
        let stop = |cause| Stop {
            cause,
            detail: "d".into(),
            program: None,
            recorded: true,
            since: now,
            session: "up1".into(),
        };
        let stopped = |cause| StopState::Stopped(stop(cause));
        let states = [
            StopState::Running,             // 0
            stopped(EpisodeCause::Account), // 1
            stopped(EpisodeCause::RateLimit {
                until: Some(now + chrono::Duration::minutes(5)),
            }), // 2
        ];
        let sig = |kind: SignalKind, at: DateTime<Utc>| EpisodeInput::Signal {
            kind,
            detail: None,
            program: "claude".into(),
            run: now - chrono::Duration::hours(2),
            session: "up1".into(),
            at,
        };
        let inputs = [
            EpisodeInput::Stuck {
                cause: EpisodeCause::Waiting,
                detail: "idle".into(),
                session: "up1".into(),
                at: now,
            }, // 0
            EpisodeInput::Stuck {
                cause: EpisodeCause::Waiting,
                detail: "old".into(),
                session: "up1".into(),
                at: now - chrono::Duration::minutes(1),
            }, // 1: older than the standing record
            EpisodeInput::Unstuck { at: now }, // 2
            EpisodeInput::Unstuck {
                at: now - chrono::Duration::minutes(1),
            }, // 3: older than the standing record
            sig(SignalKind::RateLimit, now),   // 4
            sig(SignalKind::Idle, now),        // 5
            sig(SignalKind::Resumed, now),     // 6
            sig(SignalKind::Other, now),       // 7
            sig(SignalKind::RateLimit, now - chrono::Duration::minutes(1)), // 8: older than the record
            EpisodeInput::Signal {
                kind: SignalKind::Account,
                detail: None,
                program: "claude".into(),
                run: now,
                session: "up1".into(),
                at: now - chrono::Duration::minutes(1),
            }, // 9: a replay of a stretch already left
            EpisodeInput::Working,                                          // 10
            EpisodeInput::ReUp {
                session: "up2".into(),
            }, // 11
            EpisodeInput::Gone,                                             // 12
        ];
        let reup = |s: &StopState| match s {
            StopState::Stopped(s) => StopState::Stopped(Stop {
                session: "up2".into(),
                ..s.clone()
            }),
            _ => unreachable!(),
        };
        let older_limit = StopState::Stopped(Stop {
            since: now - chrono::Duration::minutes(1),
            ..stop(EpisodeCause::RateLimit {
                until: Some(now + chrono::Duration::minutes(4)),
            })
        });
        let legal: &[(usize, usize, StopState)] = &[
            (0, 0, stopped(EpisodeCause::Waiting)),
            // A record writes the stop it names; with none standing its own ts is the start.
            (
                0,
                1,
                StopState::Stopped(Stop {
                    since: now - chrono::Duration::minutes(1),
                    ..stop(EpisodeCause::Waiting)
                }),
            ),
            (1, 0, stopped(EpisodeCause::Waiting)),
            (2, 0, stopped(EpisodeCause::Waiting)),
            (1, 2, StopState::Running),
            (2, 2, StopState::Running),
            (
                0,
                4,
                stopped(EpisodeCause::RateLimit {
                    until: Some(now + chrono::Duration::minutes(5)),
                }),
            ),
            (
                1,
                4,
                stopped(EpisodeCause::RateLimit {
                    until: Some(now + chrono::Duration::minutes(5)),
                }),
            ),
            (
                2,
                4,
                stopped(EpisodeCause::RateLimit {
                    until: Some(now + chrono::Duration::minutes(5)),
                }),
            ),
            (
                0,
                8,
                StopState::Stopped(Stop {
                    since: now - chrono::Duration::minutes(1),
                    ..stop(EpisodeCause::RateLimit {
                        until: Some(now + chrono::Duration::minutes(4)),
                    })
                }),
            ),
            // A program's first word on a stop the host read, spooled behind that record.
            (1, 8, older_limit.clone()),
            (2, 8, older_limit.clone()),
            (1, 6, StopState::Running),
            (1, 7, StopState::Running),
            (2, 6, StopState::Running),
            (2, 7, StopState::Running),
            (1, 10, StopState::Running),
            (2, 10, StopState::Running),
            (1, 11, reup(&states[1])),
            (2, 11, reup(&states[2])),
            (0, 12, StopState::Running),
            (1, 12, StopState::Running),
            (2, 12, StopState::Running),
        ];
        for (i, state) in states.iter().enumerate() {
            for (j, input) in inputs.iter().enumerate() {
                let want = legal
                    .iter()
                    .find(|(s, e, _)| *s == i && *e == j)
                    .map(|(_, _, to)| to.clone());
                assert_eq!(
                    next_episode(state, input).map(|e| {
                        match e {
                            // The compared value drops detail/program/recorded: the stop's
                            // provenance fields, checked by the fold tests.
                            StopState::Stopped(mut s) => {
                                s.detail = "d".into();
                                s.program = None;
                                s.recorded = true;
                                StopState::Stopped(s)
                            }
                            e => e,
                        }
                    }),
                    want,
                    "{state:?} + {input:?}"
                );
            }
        }
    }

    /// Host and CLI reader may both report one failure, and a failure of attempt 1 may land
    /// after attempt 2 started in the same session: neither moves the projection.
    #[test]
    fn a_late_or_duplicate_rotate_failure_of_an_older_attempt_is_refused() {
        let c = "agent:h/s/coordinator";
        let by_agent = |body: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: c.into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        let mut s = State::default();
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        let session = up.id.clone();
        s.apply(&up);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: c.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
            .into_event(),
        );
        let started = |attempt| {
            by_agent(Known::RotateStarted(RotateStarted {
                agent: c.into(),
                session: session.clone(),
                attempt,
            }))
        };
        let failed = |attempt, reason: &str| {
            by_agent(Known::RotateFailed(RotateFailed {
                agent: c.into(),
                reason: reason.into(),
                session: Some(session.clone()),
                attempt: Some(attempt),
                at_shell: Some(false),
            }))
        };
        s.apply(&started(1));
        s.apply(&failed(1, "stall"));
        let first = s.rotations[c].clone();
        s.apply(&failed(1, "the same failure, from the other reader"));
        assert_eq!(s.rotations[c], first, "a duplicate failure changes nothing");
        s.apply(&started(2));
        s.apply(&failed(1, "late"));
        assert!(
            matches!(s.rotations[c], Rotation::Rotating { attempt: 2, .. }),
            "a late failure of attempt 1 leaves attempt 2: {:?}",
            s.rotations[c]
        );
    }

    #[test]
    fn a_late_rotate_failure_of_the_old_session_is_refused() {
        let c = "agent:h/s/coordinator";
        let by_agent = |body: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: c.into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        let up = || {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: c.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: Some("w:1".into()),
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        let first = up();
        let old_session = first.id.clone();
        s.apply(&first);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: c.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
            .into_event(),
        );
        s.apply(&by_agent(Known::RotateStarted(RotateStarted {
            agent: c.into(),
            session: old_session.clone(),
            attempt: 1,
        })));
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: c.into(),
                    reason: Some("agent left the pane".into()),
                    session: Some(old_session.clone()),
                }),
            )
            .into_event(),
        );
        let second = up();
        let new_session = second.id.clone();
        s.apply(&second);
        s.apply(&by_agent(Known::RotateStarted(RotateStarted {
            agent: c.into(),
            session: old_session.clone(),
            attempt: 1,
        })));
        s.apply(&by_agent(Known::RotateFailed(RotateFailed {
            agent: c.into(),
            reason: "the start failed".into(),
            session: Some(old_session.clone()),
            attempt: Some(1),
            at_shell: Some(true),
        })));
        assert_eq!(
            s.rotations[c],
            Rotation::Fresh {
                session: new_session.clone(),
                last_attempt: 1,
            },
            "the late start and failure did not mark the fresh session"
        );
        s.apply(&by_agent(Known::RotateStarted(RotateStarted {
            agent: c.into(),
            session: new_session.clone(),
            attempt: 2,
        })));
        s.apply(&by_agent(Known::RotateFailed(RotateFailed {
            agent: c.into(),
            reason: "the start failed".into(),
            session: Some(new_session),
            attempt: Some(2),
            at_shell: Some(true),
        })));
        assert!(matches!(
            s.rotations[c],
            Rotation::Failed { attempt: 2, .. }
        ));
    }

    /// A rotation may start without a nudge, and `rotate.started` is best-effort: its loss must
    /// not swallow the session-and-attempt failure that does arrive. The same holds for a retry
    /// after an earlier failure.
    #[test]
    fn a_rotate_failure_without_the_lost_start_still_folds() {
        let c = "agent:h/s/coordinator";
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        let session = up.id.clone();
        let mut s = State::default();
        s.apply(&up);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: c.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
            .into_event(),
        );
        let fail = |attempt| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: c.into(),
                },
                "p",
                Known::RotateFailed(RotateFailed {
                    agent: c.into(),
                    reason: "the old session stayed".into(),
                    session: Some(session.clone()),
                    attempt: Some(attempt),
                    at_shell: Some(false),
                }),
            )
            .into_event()
        };
        s.apply(&fail(1));
        assert!(
            matches!(s.rotations[c], Rotation::Failed { attempt: 1, .. }),
            "the first rotation may legally start without a nudge"
        );
        s.apply(&fail(2));
        assert!(
            matches!(s.rotations[c], Rotation::Failed { attempt: 2, .. }),
            "a retried rotation whose start was lost is still on the record"
        );
    }

    /// Rotation facts are the root coordinator's: the command checks the role, so the fold must
    /// too, or any agent can mint a `doctor` rotation finding for itself.
    #[test]
    fn rotation_facts_of_an_agent_without_the_coordinator_role_are_refused() {
        let c = "agent:h/s/coordinator";
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        let session = up.id.clone();
        let mut s = State::default();
        s.apply(&up);
        let by_agent = |body: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: c.into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        s.apply(&by_agent(Known::RotateStarted(RotateStarted {
            agent: c.into(),
            session: session.clone(),
            attempt: 1,
        })));
        s.apply(&by_agent(Known::RotateFailed(RotateFailed {
            agent: c.into(),
            reason: "self-declared".into(),
            session: Some(session),
            attempt: Some(1),
            at_shell: Some(false),
        })));
        assert!(
            matches!(s.rotations[c], Rotation::Fresh { .. }),
            "no coordinator role, no rotation state: {:?}",
            s.rotations[c]
        );
    }

    /// The host's rotation nudge is a rotation event of the current session, not only the text
    /// of a tell. Another host's or another session's is refused.
    #[test]
    fn a_rotation_nudge_is_session_scoped_and_host_scoped() {
        let c = "agent:h/s/coordinator";
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        let session = up.id.clone();
        let mut s = State::default();
        s.apply(&up);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: c.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
            .into_event(),
        );
        let nudge = |host: &str, session: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: host.into(),
                },
                "p",
                Known::RotateNudged(RotateNudged {
                    agent: c.into(),
                    session: session.into(),
                    why: "context".into(),
                }),
            )
            .into_event()
        };
        s.apply(&nudge("host:other", &session));
        assert!(matches!(s.rotations[c], Rotation::Fresh { .. }));
        s.apply(&nudge("host:h", "older-session"));
        assert!(matches!(s.rotations[c], Rotation::Fresh { .. }));
        s.apply(&nudge("host:h", &session));
        assert!(matches!(s.rotations[c], Rotation::Nudged { .. }));
    }

    #[test]
    fn the_spawn_table_moves_only_along_its_listed_edges() {
        use SpawnPhaseKind as P;
        use SpawnStep as T;
        let phases = [P::Requested, P::Running, P::Up, P::Failed, P::Expired];
        let steps = [T::Start, T::Ok, T::Fail, T::Expire];
        let legal = [
            (P::Requested, T::Start, P::Running),
            (P::Requested, T::Ok, P::Up),
            (P::Requested, T::Fail, P::Failed),
            (P::Requested, T::Expire, P::Expired),
            (P::Running, T::Ok, P::Up),
            (P::Running, T::Fail, P::Failed),
            (P::Running, T::Expire, P::Expired),
            // A pane that came up after its request failed or expired is a correction.
            (P::Failed, T::Ok, P::Up),
            (P::Expired, T::Ok, P::Up),
        ];
        for from in phases {
            for step in steps {
                let want = legal
                    .iter()
                    .find(|(f, s, _)| *f == from && *s == step)
                    .map(|(_, _, to)| *to);
                assert_eq!(spawn_next(from, step), want, "{from:?} + {step:?}");
            }
        }
    }

    /// The `spawn.requested` for `dv-1` on host `h`, asked by an agent, and its id.
    fn spawn_asked() -> (Event, String) {
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let req = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(request))).into_event();
        (req.clone(), req.id)
    }

    fn spawn_answer(host: &str, re: &str, result: SpawnResult) -> Event {
        let mut e = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: format!("host:{host}"),
            },
            "p",
            Known::SpawnResult(result),
        );
        e.re = Some(re.into());
        e.into_event()
    }

    fn spawn_started(host: &str, re: &str, run: &str) -> Event {
        let mut e = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: format!("host:{host}"),
            },
            "p",
            Known::SpawnStarted(SpawnStarted {
                agent: "agent:h/s/dv-1".into(),
                run: run.into(),
            }),
        );
        e.re = Some(re.into());
        e.into_event()
    }

    fn spawn_ok(pane: &str) -> SpawnResult {
        SpawnResult {
            detail: None,
            agent: "agent:h/s/dv-1".into(),
            ok: true,
            pane: Some(pane.into()),
            worktree: Some("/w".into()),
            error: None,
        }
    }

    #[test]
    fn the_spawn_record_carries_its_running_start_then_its_answer() {
        let (req, re) = spawn_asked();
        let start = spawn_started("h", &re, "run1");
        let answer = spawn_answer("h", &re, spawn_ok("p1"));
        let answered_at = answer.ts;
        let running = State::fold(&[req.clone(), start.clone()]);
        let sp = &running.spawns[&re];
        assert!(
            matches!(&sp.phase, SpawnPhase::Running { start } if start.run == "run1"),
            "the start is data on Running, not a separate fact: {:?}",
            sp.phase
        );
        assert!(sp.result().is_none() && sp.answered().is_none());
        // The wire keeps the old shape, and a reader of it gets the same record back.
        let wire = serde_json::to_value(&running).unwrap();
        assert!(wire["spawns"][&re].get("started").is_none());
        assert_eq!(wire["spawn_started"][&re]["run"], "run1");
        let mut read: State = serde_json::from_value(wire).unwrap();
        read.read_starts();
        assert_eq!(read.spawns[&re], *sp);

        let up = State::fold(&[req, start, answer]);
        let sp = &up.spawns[&re];
        assert!(
            matches!(&sp.phase, SpawnPhase::Up { answer } if answer.at == answered_at),
            "the result and its time are the one answer on Up: {:?}",
            sp.phase
        );
        assert_eq!(sp.result().unwrap().pane.as_deref(), Some("p1"));
        assert_eq!(sp.answered(), Some(answered_at));
    }

    #[test]
    fn an_older_wire_spawn_still_folds_into_the_phase_it_describes() {
        let (req, re) = spawn_asked();
        let folded = State::fold(&[req]);
        let base = folded.spawns[&re].clone();
        let mut wire = serde_json::to_value(base).unwrap();
        let at = Utc::now();
        wire["result"] = serde_json::to_value(spawn_ok("p1")).unwrap();
        wire["answered"] = serde_json::to_value(at).unwrap();
        let sp: Spawn = serde_json::from_value(wire).unwrap();
        assert!(
            matches!(&sp.phase, SpawnPhase::Up { answer } if answer.at == at),
            "legacy result+answered wire data becomes one terminal answer"
        );
        assert_eq!(sp.result().unwrap().pane.as_deref(), Some("p1"));
    }

    #[test]
    fn a_started_spawn_answered_ok_by_its_host_is_up() {
        let (req, re) = spawn_asked();
        let events = [
            req,
            spawn_started("h", &re, "run1"),
            spawn_answer("h", &re, spawn_ok("p1")),
        ];
        let s = State::fold(&events);
        assert_eq!(s.spawn_phase(&re), SpawnPhaseKind::Up);
        assert!(
            s.spawns[&re].start().is_none(),
            "the run is data of Running; Up carries only its answer"
        );
        assert!(s.spawned.contains("agent:h/s/dv-1"));
    }

    #[test]
    fn a_start_from_another_host_or_after_the_answer_is_refused() {
        let (req, re) = spawn_asked();
        let other = State::fold(&[req.clone(), spawn_started("other", &re, "r")]);
        assert!(
            other.spawns[&re].start().is_none(),
            "only the named host starts it"
        );
        let late = State::fold(&[
            req,
            spawn_answer("h", &re, spawn_ok("p1")),
            spawn_started("h", &re, "r"),
        ]);
        assert!(
            late.spawns[&re].start().is_none(),
            "a late start of an answered spawn"
        );
    }

    #[test]
    fn a_result_from_another_host_or_a_second_ok_on_up_is_refused() {
        let (req, re) = spawn_asked();
        let other = State::fold(&[req.clone(), spawn_answer("other", &re, spawn_ok("p0"))]);
        assert_eq!(other.spawn_phase(&re), SpawnPhaseKind::Requested);
        let twice = State::fold(&[
            req,
            spawn_answer("h", &re, spawn_ok("p1")),
            spawn_answer("h", &re, spawn_ok("p2")),
        ]);
        assert_eq!(
            twice.spawns[&re].result().unwrap().pane.as_deref(),
            Some("p1")
        );
    }

    #[test]
    fn an_ok_after_the_spawn_expired_corrects_it_to_up() {
        let (req, re) = spawn_asked();
        let expired = SpawnResult {
            detail: None,
            agent: "agent:h/s/dv-1".into(),
            ok: false,
            pane: None,
            worktree: None,
            error: Some(SPAWN_EXPIRED.into()),
        };
        let s = State::fold(&[
            req,
            spawn_answer("h", &re, expired),
            spawn_answer("h", &re, spawn_ok("p1")),
        ]);
        assert_eq!(s.spawn_phase(&re), SpawnPhaseKind::Up);
        assert!(
            s.spawned.contains("agent:h/s/dv-1"),
            "the correction counts as spawned"
        );
    }

    #[test]
    fn held_early_answers_apply_in_time_order_so_a_later_ok_corrects_an_earlier_failure() {
        let (req, re) = spawn_asked();
        let failed = SpawnResult {
            detail: None,
            agent: "agent:h/s/dv-1".into(),
            ok: false,
            pane: None,
            worktree: None,
            error: Some("no pane".into()),
        };
        let t1 = Utc::now();
        let t2 = t1 + chrono::Duration::seconds(5);
        let at = |mut e: Event, ts| {
            e.ts = ts;
            e
        };
        let fail = at(spawn_answer("h", &re, failed), t1);
        let ok = at(spawn_answer("h", &re, spawn_ok("p1")), t2);
        for answers in [[fail.clone(), ok.clone()], [ok, fail]] {
            let mut log = answers.to_vec();
            log.push(req.clone());
            let s = State::fold(&log);
            assert_eq!(s.spawn_phase(&re), SpawnPhaseKind::Up, "{log:?}");
            assert_eq!(s.spawns[&re].answered(), Some(t2));
            assert!(s.spawned.contains("agent:h/s/dv-1"));
            assert!(
                s.early_spawn_results.is_empty(),
                "held answers are consumed"
            );
        }
    }

    #[test]
    fn a_spawn_that_was_never_started_still_takes_its_answer() {
        // Logs written before the started event have no `spawn.started`.
        let (req, re) = spawn_asked();
        let s = State::fold(&[req, spawn_answer("h", &re, spawn_ok("p1"))]);
        assert_eq!(s.spawn_phase(&re), SpawnPhaseKind::Up);
    }

    #[test]
    fn a_successful_spawns_cache_proof_outlives_the_spawn_records_prune() {
        let now = Utc::now();
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let mut req = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(request)));
        req.ts = now - chrono::Duration::hours(48);
        let id = req.id.clone();
        let mut res = ev(
            ActorKind::Host,
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-1".into(),
                ok: true,
                pane: None,
                worktree: Some("/w".into()),
                error: None,
            }),
        )
        .re(&id);
        res.ts = now - chrono::Duration::hours(47);
        let mut later = ev(
            ActorKind::Host,
            Known::AgentState(AgentStateChanged {
                agent: "agent:h/s/other".into(),
                state: AgentState::Idle,
                session: None,
            }),
        );
        later.ts = now;
        let events: Vec<Event> = [req.into_event(), res.into_event(), later.into_event()].into();
        let s = State::fold(&events);
        assert!(
            s.spawns.is_empty(),
            "the 24 h spawn record itself is pruned"
        );
        assert!(
            s.spawned.contains("agent:h/s/dv-1"),
            "its compact proof stays"
        );
    }

    #[test]
    fn an_agents_assigned_worktree_is_its_spawn_result_and_never_where_its_pane_stands() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let res = |ok, wt: Option<&str>| SpawnResult {
            detail: None,
            agent: "agent:h/s/a".into(),
            ok,
            pane: None,
            worktree: wt.map(str::to_string),
            error: None,
        };
        let mut s = State::default();
        let now = Utc::now();
        s.agents.insert(
            "agent:h/s/a".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: now,
                worked: None,
                finished: None,
                session: String::new(),
                usage: Some(Usage {
                    rss_kb: None,
                    cpu_pct: None,
                    procs: None,
                    cwd: Some("/w/other".into()),
                    ts: now,
                }),
            },
        );
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(req, "x".into(), "p".into(), now)
                .with_answer_for_test(Some(res(true, Some("/w/mine"))), Some(now)),
        );
        let want = vec![("agent:h/s/a".to_string(), Some("/w/mine".to_string()))];
        assert_eq!(
            s.assigned_worktrees("h"),
            want,
            "pane cwd /w/other is ignored"
        );
        assert!(s.assigned_worktrees("elsewhere").is_empty());
        // a failed or unanswered spawn assigns nothing
        s.spawns
            .get_mut("e1")
            .unwrap()
            .set_result_for_test(Some(res(false, Some("/w/mine"))));
        assert_eq!(s.assigned_worktrees("h")[0].1, None);
        s.spawns.get_mut("e1").unwrap().set_result_for_test(None);
        assert_eq!(s.assigned_worktrees("h")[0].1, None);
        // a spawn the agent wrote for itself assigns nothing: no record, so fail closed
        s.spawns.get_mut("e1").unwrap().by = "agent:h/s/a".into();
        s.spawns
            .get_mut("e1")
            .unwrap()
            .set_result_for_test(Some(res(true, Some("/w/foreign"))));
        assert!(s.assigned_worktrees("h").is_empty(), "self-spawn ignored");
        // a coordinator spawn stands; the agent's later self-spawn does not displace it
        let mut w1 = s.spawns["e1"].clone();
        w1.by = "agent:h/s/coord".into();
        w1.since = now - chrono::Duration::minutes(10);
        w1.set_result_for_test(Some(res(true, Some("/w/mine"))));
        s.spawns.insert("e0".into(), w1.clone());
        assert_eq!(s.assigned_worktrees("h"), want);
        // re-spawned into a new worktree: the most recent successful spawn wins
        let mut w2 = w1.clone();
        w2.since = now - chrono::Duration::minutes(5);
        w2.set_result_for_test(Some(res(true, Some("/w/second"))));
        s.spawns.insert("e00".into(), w2.clone());
        let second = vec![("agent:h/s/a".to_string(), Some("/w/second".to_string()))];
        assert_eq!(
            s.assigned_worktrees("h"),
            second,
            "W1 then W2 gives W2, whatever the key order"
        );
        // a later failed spawn does not displace it
        let mut w3 = w2;
        w3.since = now - chrono::Duration::minutes(1);
        w3.set_result_for_test(Some(res(false, None)));
        s.spawns.insert("e000".into(), w3);
        assert_eq!(s.assigned_worktrees("h"), second);
        // an agent that is down has no root
        let gone = s.agents.remove("agent:h/s/a").unwrap();
        assert!(s.assigned_worktrees("h").is_empty());
        s.agents.insert("agent:h/s/a".into(), gone);
        // an agent nobody spawned is absent: its root fails closed
        s.spawns.clear();
        assert!(s.assigned_worktrees("h").is_empty());
    }

    #[test]
    fn assigned_worktree_details_marks_only_an_in_place_spawn() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let now = Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: now,
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        let spawn = |request: SpawnRequested, since| {
            crate::state::Spawn::requested(request, "agent:h/s/coord".into(), "p".into(), since)
                .with_answer_for_test(
                    Some(SpawnResult {
                        detail: None,
                        agent: "agent:h/s/a".into(),
                        ok: true,
                        pane: None,
                        worktree: Some("/checkout/main".into()),
                        error: None,
                    }),
                    None,
                )
        };
        s.spawns.insert("e1".into(), spawn(req.clone(), now));
        assert_eq!(
            s.assigned_worktree_details("h")[0],
            AssignedWorktree {
                agent: "agent:h/s/a".into(),
                worktree: Some("/checkout/main".into()),
                in_place: false,
            }
        );
        let mut in_place = req;
        in_place.in_place = true;
        s.spawns.insert(
            "e2".into(),
            spawn(in_place, now + chrono::Duration::minutes(1)),
        );
        assert!(
            s.assigned_worktree_details("h")[0].in_place,
            "the latest successful spawn carries the home rule"
        );
    }

    #[test]
    fn a_handoff_chain_inherits_an_in_place_home() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "x", "agent": "agent:h/s/x", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let now = Utc::now();
        let spawn = |request: SpawnRequested, since, tree: &str| {
            let agent = request.agent.clone();
            crate::state::Spawn::requested(request, "agent:h/s/coord".into(), "p".into(), since)
                .with_answer_for_test(
                    Some(SpawnResult {
                        detail: None,
                        agent,
                        ok: true,
                        pane: None,
                        worktree: Some(tree.into()),
                        error: None,
                    }),
                    None,
                )
        };
        let live = || Agent {
            life: String::new(),
            host: "h".into(),
            kind: None,
            pane: None,
            state: AgentState::Idle,
            since: now,
            worked: None,
            finished: None,
            session: String::new(),
            usage: None,
        };
        let mut a = req.clone();
        a.name = "a".into();
        a.agent = "agent:h/s/a".into();
        a.in_place = true;
        let mut b = req.clone();
        b.name = "b".into();
        b.agent = "agent:h/s/b".into();
        b.worktree = Some("/main".into());
        b.replaces = Some(a.agent.clone());
        let mut c = req.clone();
        c.name = "c".into();
        c.agent = "agent:h/s/c".into();
        c.worktree = Some("/main".into());
        c.replaces = Some(b.agent.clone());
        let mut moved = req.clone();
        moved.name = "moved".into();
        moved.agent = "agent:h/s/moved".into();
        moved.worktree = Some("/other".into());
        moved.replaces = Some(c.agent.clone());
        let mut s = State::default();
        s.agents.insert(c.agent.clone(), live());
        s.agents.insert(moved.agent.clone(), live());
        s.spawns.insert("e1".into(), spawn(a, now, "/main"));
        s.spawns.insert(
            "e2".into(),
            spawn(b, now + chrono::Duration::minutes(1), "/main"),
        );
        s.spawns.insert(
            "e3".into(),
            spawn(c, now + chrono::Duration::minutes(2), "/main"),
        );
        s.spawns.insert(
            "e4".into(),
            spawn(moved, now + chrono::Duration::minutes(3), "/other"),
        );
        let got = s.assigned_worktree_details("h");
        assert!(
            got.iter()
                .find(|a| a.agent == "agent:h/s/c")
                .unwrap()
                .in_place,
            "a legacy handoff chain still proves the checkout home"
        );
        assert!(
            !got.iter()
                .find(|a| a.agent == "agent:h/s/moved")
                .unwrap()
                .in_place,
            "a different checkout does not inherit it"
        );
    }

    #[test]
    fn a_hand_started_agents_root_is_where_its_host_first_saw_it() {
        let a = "agent:h/s/a".to_string();
        let use_at = |kind, cwd: &str| {
            ev(
                kind,
                Known::AgentUsage(AgentUsage {
                    agent: a.clone(),
                    rss_kb: None,
                    cpu_pct: None,
                    procs: None,
                    cwd: Some(cwd.into()),
                    session: None,
                }),
            )
        };
        let mut s = State::default();
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a.clone(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        assert!(s.assigned_worktrees("h").is_empty(), "no record yet");
        s.apply(&use_at(ActorKind::Agent, "/w/foreign").into_event());
        let mut other_host = use_at(ActorKind::Host, "/w/x");
        other_host.actor.id = "host:x".into();
        s.apply(&other_host.into_event());
        assert!(s.first_cwd.is_empty(), "only the agent's own host sets it");
        s.apply(&use_at(ActorKind::Host, "/w/mine/web").into_event());
        s.apply(&use_at(ActorKind::Host, "/w/other").into_event());
        let mine = vec![(a.clone(), Some("/w/mine/web".to_string()))];
        assert_eq!(
            s.assigned_worktrees("h"),
            mine,
            "a later cd does not move it"
        );
        assert!(s.assigned_worktrees("x").is_empty());
        // a spawned agent keeps its spawn result, and a failed spawn still fails closed
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": a, "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let spawn = |ok| {
            crate::state::Spawn::requested(
                req.clone(),
                "agent:h/s/coord".into(),
                "p".into(),
                Utc::now(),
            )
            .with_answer_for_test(
                Some(SpawnResult {
                    detail: None,
                    agent: a.clone(),
                    ok,
                    pane: None,
                    worktree: Some("/w/spawned".into()),
                    error: None,
                }),
                None,
            )
        };
        s.spawns.insert("e1".into(), spawn(true));
        assert_eq!(
            s.assigned_worktrees("h")[0].1.as_deref(),
            Some("/w/spawned")
        );
        s.spawns.insert("e1".into(), spawn(false));
        assert_eq!(s.assigned_worktrees("h")[0].1, None);
        // the agent's own spawn request does not count: it falls back to where it was seen
        s.spawns.get_mut("e1").unwrap().by = a.clone();
        assert_eq!(s.assigned_worktrees("h"), mine);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a.clone(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(s.first_cwd.is_empty(), "a new lifetime starts afresh");
    }

    #[test]
    fn a_same_host_keep_needs_a_known_up_owner_and_standing_writer() {
        let t0 = Utc::now();
        let keep = |pid: u32, agent: &str, by: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: by.into(),
                },
                "p",
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid,
                    agent: agent.into(),
                    why: "review server".into(),
                    until: None,
                    started: t0,
                    cwd: None,
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/a"));
        s.apply(&up_ev("agent:h/s/b"));
        s.apply(&keep(42, "agent:h/s/a", "agent:h/s/b"));
        assert!(
            s.keep("h", 42).is_none(),
            "the same host is no license to keep in another agent's name"
        );
        s.apply(&keep(43, "agent:h/s/ghost", "agent:h/s/a"));
        assert!(
            s.keep("h", 43).is_none(),
            "the owner must be an agent the hub knows up"
        );
        s.apply(&keep(44, "agent:h/s/a", "agent:h/s/ghost"));
        assert!(
            s.keep("h", 44).is_none(),
            "the keeper must be an agent the hub knows up"
        );
        s.apply(&keep(45, "agent:h/s/a", "agent:h/s/a"));
        assert!(s.keep("h", 45).is_some());
    }

    #[test]
    fn a_keep_folds_ends_at_the_owners_retire_and_expires() {
        let t0 = Utc::now();
        let keep = |pid: u32, agent: &str, by: &str, until| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: by.into(),
                },
                "p",
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid,
                    agent: agent.into(),
                    why: "review server".into(),
                    until,
                    started: t0 - chrono::Duration::minutes(5),
                    cwd: None,
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        for id in [
            "agent:h/s/a",
            "agent:h/s/lead",
            "agent:h/s/b",
            "agent:h/s/impl",
            "agent:h/s/dl",
        ] {
            s.apply(&up_ev(id));
        }
        s.roles.insert(
            "agent:h/s/a".into(),
            Role {
                model_role: None,
                level: crate::event::Level::Implementer,
                lead: Some("agent:h/s/lead".into()),
                domain: None,
                by: "agent:h/s/a".into(),
                since: t0,
            },
        );
        s.roles.insert(
            "agent:h/s/dl".into(),
            Role {
                model_role: None,
                level: crate::event::Level::DomainLead,
                lead: None,
                domain: None,
                by: "agent:h/s/dl".into(),
                since: t0,
            },
        );
        // an agent keeps a pid for itself, a lead for its reportee
        s.apply(&keep(42, "agent:h/s/a", "agent:h/s/a", None));
        s.apply(&keep(43, "agent:h/s/a", "agent:h/s/lead", None));
        assert_eq!(
            (
                &s.keep("h", 42).unwrap().agent,
                &s.keep("h", 42).unwrap().by
            ),
            (&"agent:h/s/a".to_string(), &"agent:h/s/a".to_string())
        );
        assert_eq!(s.keep("h", 43).unwrap().by, "agent:h/s/lead");
        // an agent of the same instance whose pane is on another host keeps a pid here: a job
        // it started over ssh (#328), for itself, or as the root coordinator for another agent
        let up = |s: &mut State, id: &str| {
            s.agents.insert(
                id.into(),
                Agent {
                    life: String::new(),
                    host: "x".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                    since: t0,
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        };
        for id in [
            "agent:x/s/a",
            "agent:x/s/b",
            "agent:x/s/root",
            "agent:x/s/peer",
        ] {
            up(&mut s, id);
        }
        s.roles.insert(
            "agent:x/s/root".into(),
            Role {
                model_role: None,
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "agent:x/s/root".into(),
                since: t0,
            },
        );
        s.apply(&keep(44, "agent:x/s/a", "agent:x/s/a", None));
        s.apply(&keep(45, "agent:x/s/b", "agent:x/s/root", None));
        assert_eq!(s.keep("h", 44).unwrap().agent, "agent:x/s/a");
        assert_eq!(s.keep("h", 45).unwrap().by, "agent:x/s/root");
        // but a foreign actor with no standing over the owner, or for an owner not up, folds
        // nothing: a host's token must not silence another host's processes
        s.apply(&keep(49, "agent:x/s/b", "agent:x/s/peer", None));
        s.apply(&keep(50, "agent:x/s/ghost", "agent:x/s/ghost", None));
        assert!(!s.keep("h", 49).is_some() && !s.keep("h", 50).is_some());
        for id in [
            "agent:x/s/a",
            "agent:x/s/b",
            "agent:x/s/root",
            "agent:x/s/peer",
        ] {
            s.agents.remove(id);
        }
        // a host actor is no keep writer either
        s.apply(
            &ev(
                ActorKind::Host,
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid: 46,
                    agent: "agent:h/s/a".into(),
                    why: "x".into(),
                    until: None,
                    started: t0,
                    cwd: None,
                }),
            )
            .into_event(),
        );
        assert!(!s.keep("h", 46).is_some());
        // a re-keep replaces
        s.apply(&keep(
            42,
            "agent:h/s/a",
            "agent:h/s/a",
            Some(t0 + chrono::Duration::hours(2)),
        ));
        assert_eq!(
            s.keep("h", 42).unwrap().until,
            Some(t0 + chrono::Duration::hours(2))
        );
        // an expired keep is pruned by the next event
        s.apply(&keep(
            47,
            "agent:h/s/a",
            "agent:h/s/a",
            Some(t0 - chrono::Duration::minutes(1)),
        ));
        assert!(!s.keep("h", 47).is_some(), "already past its until");
        // the owner's retire ends its keeps
        let req = ev(
            ActorKind::Agent,
            Known::RetireRequested(RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        )
        .into_event();
        let re = req.id.clone();
        s.apply(&req);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::RetireResult(RetireResult {
                    agent: "agent:h/s/a".into(),
                    ok: true,
                    outcome: None,
                    text: "done".into(),
                }),
            )
            .re(re)
            .into_event(),
        );
        let mut left: Vec<String> = s.kepts().map(|k| format!("{}:{}", k.host, k.pid)).collect();
        left.sort();
        assert_eq!(
            left,
            ["h:44", "h:45"],
            "retire ended 42 and 43, not others' keeps"
        );
        s.proofs.retain(|_, p| p.kept().is_none());
        // a refused or failed retire ends nothing
        s.apply(&keep(48, "agent:h/s/b", "agent:h/s/b", None));
        let req = ev(
            ActorKind::Agent,
            Known::RetireRequested(RetireRequested {
                agent: "agent:h/s/b".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        )
        .into_event();
        let re = req.id.clone();
        s.apply(&req);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::RetireResult(RetireResult {
                    agent: "agent:h/s/b".into(),
                    ok: false,
                    outcome: None,
                    text: "uncommitted changes".into(),
                }),
            )
            .re(re)
            .into_event(),
        );
        assert!(s.keep("h", 48).is_some());
        // a keep for a pid no worktree owns folds the same: a domain-lead declares a review
        // server for a named agent; the watch skips it while it holds — an `until`-less
        // keep lasts while the owner is up
        s.apply(&keep(49, "agent:h/s/impl", "agent:h/s/dl", None));
        assert_eq!(
            (
                &s.keep("h", 49).unwrap().agent,
                &s.keep("h", 49).unwrap().by
            ),
            (&"agent:h/s/impl".to_string(), &"agent:h/s/dl".to_string())
        );
        s.agents.insert(
            "agent:h/s/impl".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: t0,
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        assert!(
            s.keep_of("h", 49, Some(t0 - chrono::Duration::minutes(5)), Utc::now())
                .is_some(),
            "the watch skips it"
        );
        // and it ends with the named owner's retire
        let req = ev(
            ActorKind::Agent,
            Known::RetireRequested(RetireRequested {
                agent: "agent:h/s/impl".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        )
        .into_event();
        let re = req.id.clone();
        s.apply(&req);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::RetireResult(RetireResult {
                    agent: "agent:h/s/impl".into(),
                    ok: true,
                    outcome: None,
                    text: "done".into(),
                }),
            )
            .re(re)
            .into_event(),
        );
        assert!(
            !s.keep("h", 49).is_some(),
            "the named owner's retire ends it"
        );
        assert!(s.keep("h", 48).is_some());
    }

    #[test]
    fn keep_of_covers_only_the_same_process_until_its_end() {
        let t0 = Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: t0,
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        s.insert_test_keep(Kept {
            host: "h".into(),
            pid: 42,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: None,
            started: t0,
            cwd: None,
            since: t0,
        });
        let now = t0 + chrono::Duration::minutes(10);
        assert!(s.keep_of("h", 42, Some(t0), now).is_some());
        assert!(
            s.keep_of("h", 42, Some(t0 + chrono::Duration::minutes(1)), now)
                .is_none(),
            "a reused pid is another process"
        );
        assert!(
            s.keep_of("h", 42, None, now).is_none(),
            "an unreadable start cannot prove the same process"
        );
        assert!(s.keep_of("h", 99, Some(t0), now).is_none());
        s.test_keep_mut("h", 42).unwrap().until = Some(now - chrono::Duration::minutes(1));
        assert!(s.keep_of("h", 42, Some(t0), now).is_none(), "past until");
        assert!(
            s.keep_of("h", 42, Some(t0), now - chrono::Duration::minutes(2))
                .is_some()
        );
        // with no `until` set the keep lapses while its owner is down, and holds again
        // when the owner comes back
        s.test_keep_mut("h", 42).unwrap().until = None;
        s.agents.remove("agent:h/s/a");
        assert!(
            s.keep_of("h", 42, Some(t0), now).is_none(),
            "a down owner without an `until` lapses the keep"
        );
    }

    #[test]
    fn a_live_keep_covers_descendants_of_its_declared_tree_only() {
        let t0 = Utc::now();
        let now = t0 + chrono::Duration::minutes(10);
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: t0,
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        s.insert_test_keep(Kept {
            host: "h".into(),
            pid: 60,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: None,
            started: t0,
            cwd: Some("/repo".into()),
            since: t0,
        });
        let desc = |k: &Kept| k.pid == 60;
        // the kept pid itself
        assert!(
            s.covering_keep("h", 60, Some(t0), Some("/repo"), |_| false, now)
                .is_some()
        );
        // a descendant: under the kept pid, inside the declared tree, started after it —
        // a child born in the same second counts too (start times are one-second)
        assert!(
            s.covering_keep(
                "h",
                61,
                Some(t0 + chrono::Duration::minutes(1)),
                Some("/repo/backend"),
                desc,
                now
            )
            .is_some()
        );
        assert!(
            s.covering_keep("h", 61, Some(t0), Some("/repo/backend"), desc, now)
                .is_some(),
            "a same-second child is covered"
        );
        // a reparented stray inside the tree, started after — the table says it is not
        // under the kept pid, so it still proves
        assert!(
            s.covering_keep(
                "h",
                70,
                Some(t0 + chrono::Duration::minutes(1)),
                Some("/repo/tmp"),
                |_| false,
                now
            )
            .is_none()
        );
        // a descendant outside the declared tree, or started before the kept process, is
        // not covered
        assert!(
            s.covering_keep(
                "h",
                61,
                Some(t0 + chrono::Duration::minutes(1)),
                Some("/elsewhere"),
                desc,
                now
            )
            .is_none()
        );
        assert!(
            s.covering_keep(
                "h",
                61,
                Some(t0 - chrono::Duration::minutes(1)),
                Some("/repo/backend"),
                desc,
                now
            )
            .is_none()
        );
        // without a start or a cwd, descent cannot be read off the record
        assert!(
            s.covering_keep("h", 61, None, Some("/repo/backend"), desc, now)
                .is_none()
        );
        assert!(
            s.covering_keep(
                "h",
                61,
                Some(t0 + chrono::Duration::minutes(1)),
                None,
                desc,
                now
            )
            .is_none()
        );
        // an owner down inside the grace still covers — a restart or a reboot gap is no
        // proof
        let mut down = agent_ev(Known::AgentDown(AgentDown {
            agent: "agent:h/s/a".into(),
            reason: None,
            session: None,
        }))
        .into_event();
        down.ts = now - KEEP_DOWN_GRACE / 2;
        s.apply(&down);
        assert!(
            s.covering_keep("h", 60, Some(t0), Some("/repo"), |_| false, now)
                .is_some(),
            "a down inside the grace keeps the cover"
        );
        // back up inside the window and it holds again — down+up inside grace is no proof
        let mut up = agent_ev(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: None,
            state: AgentState::Working,
            pane: None,
        }))
        .into_event();
        up.ts = now - KEEP_DOWN_GRACE / 4;
        s.apply(&up);
        assert!(
            s.covering_keep("h", 60, Some(t0), Some("/repo"), |_| false, now)
                .is_some()
        );
        // a keep lapsed with its owner down past the grace covers nothing
        s.agents.remove("agent:h/s/a");
        s.agents.insert_away(
            "agent:h/s/a".into(),
            now - KEEP_DOWN_GRACE - chrono::Duration::seconds(1),
        );
        assert!(
            s.covering_keep("h", 60, Some(t0), Some("/repo"), desc, now)
                .is_none()
        );
        assert!(
            !s.covering_keeps_for_automation("h", 60, Some(t0), Some("/repo"), desc, now)
                .is_empty(),
            "an automatic stop does not use the owner being down as license"
        );
        assert!(
            !s.covering_keeps_for_automation(
                "h",
                61,
                Some(t0 + chrono::Duration::minutes(1)),
                Some("/repo/backend"),
                desc,
                now
            )
            .is_empty(),
            "the stop veto covers the same declared descendants"
        );
        s.test_keep_mut("h", 60).unwrap().until = Some(now - chrono::Duration::minutes(1));
        assert!(
            s.covering_keeps_for_automation("h", 60, Some(t0), Some("/repo"), desc, now)
                .is_empty(),
            "an expired deadline is no stop veto"
        );
    }

    #[test]
    fn a_signal_folds_latest_and_episode_marks_clear_it() {
        let sig = |signal: &str, detail: Option<&str>| {
            agent_ev(Known::AgentSignal(AgentSignal {
                agent: "agent:h/s/a".into(),
                program: "claude".into(),
                signal: signal.into(),
                detail: detail.map(str::to_string),
            }))
            .into_event()
        };
        let born = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: None,
            }),
        )
        .into_event();
        let mut s = State::fold([&born]);
        s.apply(&sig("permission", None));
        assert_eq!(s.episodes["agent:h/s/a"].cause, EpisodeCause::Permission);
        // a newer signal replaces; an older one arriving late does not rewind
        s.apply(&sig("question", Some("which?")));
        assert_eq!(s.episodes["agent:h/s/a"].cause, EpisodeCause::Question);
        assert_eq!(s.episodes["agent:h/s/a"].detail, "which?");
        let mut old = sig("error", Some("late"));
        old.ts = s.episodes["agent:h/s/a"].since - chrono::Duration::minutes(1);
        s.apply(&old);
        assert_eq!(s.episodes["agent:h/s/a"].cause, EpisodeCause::Question);
        // Claude's idle_prompt a minute after a failed login keeps the account stop (#460)
        s.apply(&sig("account", Some("authentication_failed")));
        s.apply(&sig("idle", None));
        assert_eq!(s.episodes["agent:h/s/a"].cause, EpisodeCause::Account);
        assert!(s.stopped_on_account("agent:h/s/a"));
        // prompt and turn_end open a new episode: the stored signal clears
        s.apply(&sig("turn_end", None));
        assert!(s.episodes.is_empty());
        s.apply(&sig("rate_limit", None));
        s.apply(&sig("prompt", None));
        assert!(s.episodes.is_empty());
        // and turning working or going down clears it too
        let up = |state| {
            ev(
                ActorKind::Host,
                Known::AgentState(AgentStateChanged {
                    agent: "agent:h/s/a".into(),
                    state,
                    session: None,
                }),
            )
            .into_event()
        };
        s.apply(&sig("error", Some("e")));
        s.apply(&up(AgentState::Working));
        assert!(s.episodes.is_empty());
        s.apply(&sig("error", Some("e")));
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: "agent:h/s/a".into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(s.episodes.is_empty());
    }

    #[test]
    fn a_new_outage_after_a_lapsed_one_starts_a_new_since() {
        use chrono::Duration as D;
        let t0 = Utc::now();
        let report = |exhausted: bool, resets: Option<i64>, at: i64| {
            let at = t0 + D::minutes(at);
            let mut e = ev(
                ActorKind::Host,
                Known::AgentQuota(AgentQuota {
                    host: "h".into(),
                    kind: "devin".into(),
                    windows: resets
                        .map(|r| QuotaWindow {
                            name: "day".into(),
                            used_pct: 100.0,
                            resets_at: Some(t0 + D::minutes(r)),
                        })
                        .into_iter()
                        .collect(),
                    plan: None,
                    exhausted,
                    read_at: at,
                }),
            )
            .into_event();
            e.ts = at;
            e
        };
        // A window still running keeps the outage's start.
        let mut s = State::default();
        s.apply(&report(false, Some(300), 0));
        s.apply(&report(false, Some(300), 120));
        assert_eq!(s.quotas["h:devin"].exhausted_since, Some(t0));
        // The lapse is judged when the report was read, not when it was folded.
        let mut s = State::default();
        s.apply(&report(true, None, 0));
        let mut late = report(true, None, 20);
        late.ts = t0 + D::minutes(40);
        s.apply(&late);
        assert_eq!(s.quotas["h:devin"].exhausted_since, Some(t0));
        // A window reset that no report saw: the next outage is a new one.
        let mut s = State::default();
        s.apply(&report(false, Some(60), 0));
        s.apply(&report(false, Some(300), 120));
        assert_eq!(
            s.quotas["h:devin"].exhausted_since,
            Some(t0 + D::minutes(120))
        );
        // A flag-only stop that went stale before the next report, likewise.
        let mut s = State::default();
        s.apply(&report(true, None, 0));
        s.apply(&report(true, None, 31));
        assert_eq!(
            s.quotas["h:devin"].exhausted_since,
            Some(t0 + D::minutes(31))
        );
        // Still out at the next report: the same outage.
        s.apply(&report(true, None, 61));
        assert_eq!(
            s.quotas["h:devin"].exhausted_since,
            Some(t0 + D::minutes(31))
        );
    }

    #[test]
    fn a_quota_is_in_one_state_at_a_time() {
        use chrono::Duration as D;
        let now = Utc::now();
        let since = Some(now - D::hours(1));
        let q = |exhausted: bool, pct: f64, resets: Option<i64>, age: i64| Quota {
            windows: vec![QuotaWindow {
                name: "day".into(),
                used_pct: pct,
                resets_at: resets.map(|m| now + D::minutes(m)),
            }],
            plan: None,
            exhausted,
            read_at: now - D::minutes(age),
            ts: now,
            exhausted_since: since,
        };
        use QuotaState::*;
        for (exhausted, pct, resets, age, want) in [
            (false, 50.0, None, 0, Ok),
            (false, 100.0, Some(5), 600, OutByWindow { since }),
            (true, 100.0, Some(5), 0, OutByWindow { since }),
            (false, 100.0, Some(-5), 0, Ok),
            (false, 100.0, None, 0, Ok),
            (true, 50.0, None, 30, OutByFlag { since }),
            (true, 50.0, None, 31, Stale),
            (true, 100.0, Some(-5), 31, Stale),
        ] {
            assert_eq!(
                q(exhausted, pct, resets, age).state_at(now),
                want,
                "{exhausted} {pct} {resets:?} {age}"
            );
        }
    }

    /// The stored shape is unchanged: a `State` from the previous release still reads and
    /// writes back the same.
    #[test]
    fn a_quota_keeps_its_stored_shape() {
        let old = serde_json::json!({
            "windows": [], "plan": null, "exhausted": true,
            "read_at": "2026-01-01T00:00:00Z", "ts": "2026-01-01T00:00:00Z",
        });
        let q: Quota = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(q.exhausted_since, None);
        // Out with no known start: any idle agent counts as stopped by it.
        assert!(q.stopped_by_outage(q.read_at, q.read_at));
        assert_eq!(serde_json::to_value(&q).unwrap(), old);
    }

    #[test]
    fn older_quota_read_never_overwrites_a_newer_one() {
        let quota = |pct: f64, ts: DateTime<Utc>| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentQuota(AgentQuota {
                    host: "h".into(),
                    kind: "agy".into(),
                    windows: vec![QuotaWindow {
                        name: "gemini 5h".into(),
                        used_pct: pct,
                        resets_at: None,
                    }],
                    plan: None,
                    exhausted: pct >= 100.0,
                    read_at: ts,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let t0 = Utc::now();
        let mut s = State::default();
        s.apply(&quota(20.0, t0 + chrono::Duration::minutes(5)));
        s.apply(&quota(100.0, t0));
        assert_eq!(
            s.quotas["h:agy"].windows[0].used_pct, 20.0,
            "the late older measurement is folded as a no-op"
        );
        s.apply(&quota(100.0, t0 + chrono::Duration::minutes(6)));
        assert_eq!(s.quotas["h:agy"].windows[0].used_pct, 100.0);
    }

    #[test]
    fn exhausted_since_is_the_first_out_report_while_it_stays_out() {
        let quota = |exhausted: bool, pct: f64, ts: DateTime<Utc>| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentQuota(AgentQuota {
                    host: "h".into(),
                    kind: "devin".into(),
                    windows: vec![QuotaWindow {
                        name: "day".into(),
                        used_pct: pct,
                        resets_at: None,
                    }],
                    plan: None,
                    exhausted,
                    read_at: ts,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let t0 = Utc::now();
        let mut s = State::default();
        s.apply(&quota(false, 50.0, t0));
        assert_eq!(s.quotas["h:devin"].exhausted_since, None);
        // The first report showing the account out stamps it; later out reports keep it.
        s.apply(&quota(true, 50.0, t0 + chrono::Duration::minutes(1)));
        let t_out = t0 + chrono::Duration::minutes(1);
        assert_eq!(
            s.quotas["h:devin"].exhausted_since,
            Some(t_out),
            "the event that set exhausted"
        );
        s.apply(&quota(true, 50.0, t0 + chrono::Duration::minutes(5)));
        assert_eq!(s.quotas["h:devin"].exhausted_since, Some(t_out));
        // A 100% window counts too; a non-out report clears it, a new outage re-stamps.
        s.apply(&quota(false, 100.0, t0 + chrono::Duration::minutes(6)));
        assert_eq!(s.quotas["h:devin"].exhausted_since, Some(t_out));
        s.apply(&quota(false, 50.0, t0 + chrono::Duration::minutes(7)));
        assert_eq!(s.quotas["h:devin"].exhausted_since, None);
        s.apply(&quota(true, 50.0, t0 + chrono::Duration::minutes(8)));
        assert_eq!(
            s.quotas["h:devin"].exhausted_since,
            Some(t0 + chrono::Duration::minutes(8))
        );
    }

    #[test]
    fn a_re_up_keeps_worked_and_an_unchanged_since() {
        let mut s = State::default();
        let up = |state, ts| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    kind: Some("devin".into()),
                    state,
                    pane: None,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let t0 = Utc::now();
        s.apply(&up(AgentState::Working, t0));
        // a re-up while working: since stays (same state), worked moves to the newer sighting
        s.apply(&up(AgentState::Working, t0 + chrono::Duration::minutes(1)));
        let a = &s.agents["agent:h/s/a"];
        assert_eq!(a.since, t0);
        assert_eq!(a.worked, Some(t0 + chrono::Duration::minutes(1)));
        // a re-up now idle: worked survives, since moves (state changed)
        s.apply(&up(AgentState::Idle, t0 + chrono::Duration::minutes(30)));
        let a = &s.agents["agent:h/s/a"];
        assert_eq!(a.worked, Some(t0 + chrono::Duration::minutes(1)));
        assert_eq!(a.since, t0 + chrono::Duration::minutes(30));
    }

    /// The host's `agent.up` for `agent`: a down folds only for an agent that is up (#502).
    fn up_ev(agent: &str) -> Event {
        ev(
            ActorKind::Host,
            Known::AgentUp(crate::event::AgentUp {
                agent: agent.into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            }),
        )
        .into_event()
    }

    fn from(id: &str, body: Known) -> Envelope<Known> {
        let kind = match id.starts_with("host:") {
            true => ActorKind::Host,
            false => ActorKind::Agent,
        };
        Envelope::new(
            Actor {
                kind,
                id: id.into(),
            },
            "p",
            body,
        )
    }

    #[test]
    fn only_the_spawns_own_host_answers_it_for_its_own_agent() {
        // #503: any host's result closed any spawn, first one wins.
        let mut s = State::default();
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let req = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(request))).into_event();
        let id = req.id.clone();
        s.apply(&req);
        let result = |agent: &str| {
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: agent.into(),
                ok: true,
                pane: None,
                worktree: Some("/w".into()),
                error: None,
            })
        };
        s.apply(
            &from("host:g", result("agent:h/s/dv-1"))
                .re(&id)
                .into_event(),
        );
        assert!(s.spawns[&id].result().is_none(), "another host");
        s.apply(
            &from("host:h", result("agent:h/s/dv-2"))
                .re(&id)
                .into_event(),
        );
        assert!(s.spawns[&id].result().is_none(), "another agent");
        s.apply(
            &from("host:h", result("agent:h/s/dv-1"))
                .re(&id)
                .into_event(),
        );
        assert!(s.spawns[&id].result().is_some_and(|r| r.ok));
        assert!(s.spawned.contains("agent:h/s/dv-1"));
    }

    #[test]
    fn a_kill_proof_or_unmanaged_report_comes_only_from_its_own_host() {
        // #506: these records are the kill proof; hog, hung and service already had the guard.
        let mut s = State::default();
        let orphan = |host: &str| {
            Known::ProcessOrphaned(ProcessOrphaned {
                host: host.into(),
                pid: 7,
                cwd: Some("/w".into()),
                why: Some("parent gone".into()),
                since: None,
                started: Some(Utc::now()),
            })
        };
        let unmanaged = |host: &str| {
            Known::AgentUnmanaged(AgentUnmanaged {
                host: host.into(),
                pid: 8,
                program: Some("claude".into()),
                cwd: None,
                since: None,
            })
        };
        s.apply(&from("host:h", orphan("g")).into_event());
        s.apply(&from("host:h", unmanaged("g")).into_event());
        s.apply(&from("agent:g/s/a", orphan("g")).into_event());
        assert!(s.orphans().next().is_none() && s.unmanaged.is_empty());
        s.apply(&from("host:g", orphan("g")).into_event());
        s.apply(&from("host:g", unmanaged("g")).into_event());
        assert!(s.orphan("g", 7).is_some() && s.unmanaged.contains_key("g:8"));
        let clear = |host: &str| {
            Known::ProcessOrphaned(ProcessOrphaned {
                host: host.into(),
                pid: 7,
                cwd: None,
                why: None,
                since: None,
                started: None,
            })
        };
        s.apply(&from("host:h", clear("g")).into_event());
        assert!(
            s.orphan("g", 7).is_some(),
            "another host's clear folds nothing"
        );
        s.apply(&from("host:g", clear("g")).into_event());
        assert!(s.orphan("g", 7).is_none(), "its own host clears it");
    }

    #[test]
    fn a_retire_answer_acts_only_for_the_agent_it_was_asked_about() {
        // #507: the side effects used the answer's agent, never compared with the request's.
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                agent: "agent:h/s/b".into(),
                lead: None,
                expect: None,
            }))
            .into_event(),
        );
        let req = ev(
            ActorKind::Agent,
            Known::RetireRequested(RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        )
        .into_event();
        let re = req.id.clone();
        s.apply(&req);
        let answer = |agent: &str| {
            Known::RetireResult(RetireResult {
                agent: agent.into(),
                ok: true,
                outcome: None,
                text: "done".into(),
            })
        };
        s.apply(&from("host:h", answer("agent:h/s/b")).re(&re).into_event());
        assert_eq!(
            s.tasks["task:p/1"].owner(),
            Some("agent:h/s/b"),
            "b was not asked about"
        );
        assert!(s.retires[&re].open());
    }

    #[test]
    fn a_second_down_of_an_agent_that_is_not_up_changes_nothing() {
        // #502: same_session passed for an agent that is not up, so a late or repeated down ran
        // the whole down branch again, releasing tasks assigned to the id meanwhile.
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                agent: "agent:h/s/n".into(),
                lead: None,
                expect: None,
            }))
            .into_event(),
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: "agent:h/s/n".into(),
                    reason: Some("agent left the pane".into()),
                    session: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(s.tasks["task:p/1"].owner(), Some("agent:h/s/n"));
        assert!(!s.agents.returning("agent:h/s/n"));
    }

    fn up_a(state: AgentState) -> Known {
        Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: None,
            state,
            pane: None,
        })
    }

    #[test]
    fn finished_is_set_by_done_and_cleared_by_new_work() {
        // `doctor::stalled` reads it.
        let at = |secs: i64, body: Known| {
            let mut e = ev(ActorKind::Host, body).into_event();
            e.ts = DateTime::from_timestamp(1_000_000 + secs, 0).unwrap();
            e
        };
        let now = |secs: i64, state: AgentState| {
            at(
                secs,
                Known::AgentState(AgentStateChanged {
                    agent: "agent:h/s/a".into(),
                    state,
                    session: None,
                }),
            )
        };
        let mut s = State::default();
        let finished = |s: &State| s.agents["agent:h/s/a"].finished;
        s.apply(&at(0, up_a(AgentState::Working)));
        let done = now(1, AgentState::Done);
        s.apply(&done);
        s.apply(&now(2, AgentState::Idle));
        assert_eq!(finished(&s), Some(done.ts));
        s.apply(&at(3, up_a(AgentState::Idle)));
        assert_eq!(finished(&s), Some(done.ts), "a re-up keeps it");
        s.apply(&at(4, up_a(AgentState::Working)));
        assert_eq!(finished(&s), None);
        s.apply(&now(5, AgentState::Done));
        s.apply(&now(6, AgentState::Working));
        assert_eq!(finished(&s), None, "new work by a state report too");
    }

    #[test]
    fn a_working_re_up_clears_the_signals_and_asks() {
        let mut s = State::default();
        s.apply(&ev(ActorKind::Host, up_a(AgentState::Idle)).into_event());
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::AgentSignal(AgentSignal {
                    agent: "agent:h/s/a".into(),
                    program: "claude".into(),
                    signal: "permission".into(),
                    detail: None,
                }),
            )
            .into_event(),
        );
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::MsgSent(MsgSent {
                    to: "agent:h/s/lead".into(),
                    kind: "BLOCKED".into(),
                    reference: "agent:h/s/a".into(),
                    text: "stuck".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event(),
        );
        assert!(!s.episodes.is_empty() && !s.waiting.is_empty());
        s.apply(&ev(ActorKind::Host, up_a(AgentState::Working)).into_event());
        assert!(s.episodes.is_empty() && s.waiting.is_empty());
    }

    #[test]
    fn an_away_agent_ages_out_of_the_fold() {
        let mut s = State::default();
        s.apply(&ev(ActorKind::Host, up_a(AgentState::Idle)).into_event());
        let mut down = ev(
            ActorKind::Host,
            Known::AgentDown(AgentDown {
                agent: "agent:h/s/a".into(),
                reason: Some("agent left the pane".into()),
                session: None,
            }),
        )
        .into_event();
        down.ts = Utc::now();
        s.apply(&down);
        assert!(s.agents.returning("agent:h/s/a"));
        // Any later event prunes.
        let mut later = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/b".into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            }),
        )
        .into_event();
        later.ts = down.ts + chrono::Duration::hours(23);
        s.apply(&later);
        assert_eq!(s.agents.away_since("agent:h/s/a"), Some(down.ts));
        assert!(s.agents.returning("agent:h/s/a"), "kept for the day");
        later.ts = down.ts + chrono::Duration::hours(25);
        s.apply(&later);
        assert_eq!(s.agents.away_since("agent:h/s/a"), None);
        assert!(!s.agents.returning("agent:h/s/a"));
    }

    #[test]
    fn a_refused_down_does_not_walk_the_fleet() {
        // The hub folds under its lock: a batch of late downs must stay cheap.
        let walks = || crate::doctor::WORKER_WALKS.with(|n| n.get());
        let down = |session: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: "agent:h/s/a".into(),
                    reason: None,
                    session: session.map(str::to_string),
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        let before = walks();
        s.apply(&down(None)); // not up
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        s.apply(&down(Some("another session")));
        assert_eq!(walks(), before);
        // A legal one does walk, so the counter counts.
        s.apply(&down(None));
        assert!(walks() > before);
    }

    #[test]
    fn an_unmanaged_report_folds_and_clears() {
        let mut s = State::default();
        let seen = ev(
            ActorKind::Host,
            Known::AgentUnmanaged(AgentUnmanaged {
                host: "h".into(),
                pid: 42,
                program: Some("claude".into()),
                cwd: Some("/tmp".into()),
                since: None,
            }),
        )
        .into_event();
        s.apply(&seen);
        let u = &s.unmanaged["h:42"];
        assert_eq!(u.program, "claude");
        assert_eq!(u.since, seen.ts);
        let clear = ev(
            ActorKind::Host,
            Known::AgentUnmanaged(AgentUnmanaged {
                host: "h".into(),
                pid: 42,
                program: None,
                cwd: None,
                since: None,
            }),
        )
        .into_event();
        s.apply(&clear);
        assert!(s.unmanaged.is_empty());
    }

    #[test]
    fn an_orphan_proof_without_the_processs_start_is_refused() {
        let mut s = State::default();
        s.apply(
            &ev(
                ActorKind::Host,
                Known::ProcessOrphaned(ProcessOrphaned {
                    host: "h".into(),
                    pid: 42,
                    cwd: Some("/w".into()),
                    why: Some("worktree gone".into()),
                    since: None,
                    started: None,
                }),
            )
            .into_event(),
        );
        assert!(
            s.orphans().next().is_none(),
            "no process start, no proof: a reused pid must never inherit it"
        );
    }

    #[test]
    fn an_orphan_proof_folds_and_clears() {
        let mut s = State::default();
        let t0 = Utc::now();
        let seen = ev(
            ActorKind::Host,
            Known::ProcessOrphaned(ProcessOrphaned {
                host: "h".into(),
                pid: 27634,
                cwd: Some("/w/shard".into()),
                why: Some("sim lock owner dead".into()),
                since: None,
                started: Some(t0),
            }),
        )
        .into_event();
        s.apply(&seen);
        let o = &s.orphan("h", 27634).unwrap();
        assert_eq!(o.why, "sim lock owner dead");
        assert_eq!(o.since, seen.ts);
        assert_eq!(o.started, t0);
        let clear = ev(
            ActorKind::Host,
            Known::ProcessOrphaned(ProcessOrphaned {
                host: "h".into(),
                pid: 27634,
                cwd: None,
                why: None,
                since: None,
                started: None,
            }),
        )
        .into_event();
        s.apply(&clear);
        assert!(s.orphans().next().is_none());
    }

    #[test]
    fn process_proof_events_fold_as_one_attempt_state_machine() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let mut s = State::default();
        let scan = |started, why: Option<&str>, ts| {
            let mut e = ev(
                ActorKind::Host,
                Known::ProcessOrphaned(ProcessOrphaned {
                    host: "h".into(),
                    pid: 42,
                    cwd: Some("/w".into()),
                    why: why.map(str::to_string),
                    since: None,
                    started,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let keep = |started, ts| {
            let mut e = ev(
                ActorKind::Agent,
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid: 42,
                    agent: "agent:h/s/a".into(),
                    why: "review server".into(),
                    until: None,
                    started,
                    cwd: None,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Working,
                    pane: None,
                }),
            )
            .into_event(),
        );
        s.apply(&scan(Some(at(0)), Some("worktree gone"), at(1)));
        assert!(s.orphan("h", 42).is_some());
        s.apply(&keep(at(0), at(2)));
        assert!(
            s.keep("h", 42).is_some(),
            "a same-attempt keep claims the proof"
        );
        s.apply(&scan(Some(at(0)), Some("worktree gone"), at(3)));
        assert!(
            s.keep("h", 42).is_some(),
            "a scan proof does not undo the live claim for that process"
        );
        s.apply(&scan(Some(at(4)), Some("worktree gone"), at(5)));
        assert!(
            s.keep("h", 42).is_some(),
            "another start on a kept pid does not end the keep: a stepped clock reads the \
             kept process so, and only the host seeing it gone ends the claim"
        );
        let mut unkept = ev(
            ActorKind::Host,
            Known::ProcessUnkept(ProcessUnkept {
                host: "h".into(),
                pid: 42,
                started: at(0),
            }),
        )
        .into_event();
        unkept.ts = at(5);
        s.apply(&unkept);
        s.apply(&scan(Some(at(4)), Some("worktree gone"), at(5)));
        assert_eq!(
            s.orphan("h", 42).map(|o| o.started),
            Some(at(4)),
            "the reused pid is a new process attempt, not the claimed one"
        );
        s.apply(&scan(Some(at(3)), Some("parent gone"), at(6)));
        assert_eq!(
            s.orphan("h", 42).map(|o| o.started),
            Some(at(4)),
            "a late proof of the older attempt is refused"
        );
        s.apply(&scan(Some(at(4)), None, at(7)));
        assert!(
            matches!(
                s.proof("h", 42).map(|p| &p.state),
                Some(crate::proof::ProofState::Unproved { .. })
            ),
            "the scan clear ends the proof state"
        );
        s.apply(&scan(Some(at(3)), Some("parent gone"), at(8)));
        assert!(
            s.orphan("h", 42).is_none(),
            "the tombstone refuses the ended attempt's late proof"
        );
    }

    #[test]
    fn a_lapsed_keep_does_not_block_the_same_attempts_service_claim() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/a"));
        let mut keep = ev(
            ActorKind::Agent,
            Known::ProcessKept(ProcessKept {
                host: "h".into(),
                pid: 42,
                agent: "agent:h/s/a".into(),
                why: "review server".into(),
                until: Some(at(2)),
                started: at(0),
                cwd: None,
            }),
        )
        .into_event();
        keep.ts = at(1);
        s.apply(&keep);
        assert!(s.keep("h", 42).is_some());
        let mut service = ev(
            ActorKind::Host,
            Known::ProcessService(ProcessService {
                host: "h".into(),
                pid: 42,
                unit: Some("example.service".into()),
                started: Some(at(0)),
            }),
        )
        .into_event();
        service.ts = at(3);
        s.apply(&service);
        assert!(
            s.service("h", 42).is_some(),
            "a keep whose deadline passed ends before the service claim folds"
        );
    }

    #[test]
    fn a_lapsed_keep_does_not_block_the_same_attempts_scan_proof() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/a"));
        let mut keep = ev(
            ActorKind::Agent,
            Known::ProcessKept(ProcessKept {
                host: "h".into(),
                pid: 42,
                agent: "agent:h/s/a".into(),
                why: "review server".into(),
                until: Some(at(2)),
                started: at(0),
                cwd: None,
            }),
        )
        .into_event();
        keep.ts = at(1);
        s.apply(&keep);
        assert!(s.keep("h", 42).is_some());
        let mut scan = ev(
            ActorKind::Host,
            Known::ProcessOrphaned(ProcessOrphaned {
                host: "h".into(),
                pid: 42,
                cwd: Some("/w".into()),
                why: Some("worktree gone".into()),
                since: None,
                started: Some(at(0)),
            }),
        )
        .into_event();
        scan.ts = at(3);
        s.apply(&scan);
        assert!(
            s.orphan("h", 42).is_some(),
            "a keep whose deadline passed ends before the same attempt's scan proof folds"
        );
    }

    #[test]
    fn a_host_unkeeps_only_the_process_attempt_it_names() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let keep = |started, ts| {
            let mut e = ev(
                ActorKind::Agent,
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid: 42,
                    agent: "agent:h/s/a".into(),
                    why: "review server".into(),
                    until: None,
                    started,
                    cwd: None,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let unkept = |started, ts| {
            let mut e = ev(
                ActorKind::Host,
                Known::ProcessUnkept(ProcessUnkept {
                    host: "h".into(),
                    pid: 42,
                    started,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/a"));
        s.apply(&keep(at(0), at(1)));
        s.apply(&unkept(at(1), at(2)));
        assert!(
            s.keep("h", 42).is_some(),
            "another attempt's end does not clear this one"
        );
        let mut agent_writer = unkept(at(0), at(3));
        agent_writer.actor.kind = ActorKind::Agent;
        s.apply(&agent_writer);
        assert!(
            s.keep("h", 42).is_some(),
            "only a host actor may end a keep from the process table"
        );
        let mut wrong_host = unkept(at(0), at(3));
        wrong_host.actor.id = "host:other".into();
        s.apply(&wrong_host);
        assert!(s.keep("h", 42).is_some(), "only the pid's own host ends it");
        s.apply(&unkept(at(0), at(4)));
        assert!(
            matches!(
                s.proof("h", 42).map(|p| &p.state),
                Some(crate::proof::ProofState::Unproved { .. })
            ),
            "the host's scan end clears the process attempt the keep named"
        );
    }

    #[test]
    fn a_down_lapsed_keep_is_not_ended_by_a_scan_proof() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let started = at(0);
        let mut s = State::default();
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 42,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: None,
            started,
            cwd: None,
            since: at(1),
        });
        s.agents.insert_away(
            "agent:h/s/a".into(),
            at(1) - KEEP_DOWN_GRACE - chrono::Duration::seconds(1),
        );
        let mut scan = ev(
            ActorKind::Host,
            Known::ProcessOrphaned(ProcessOrphaned {
                host: "h".into(),
                pid: 42,
                cwd: Some("/w".into()),
                why: Some("worktree gone".into()),
                since: None,
                started: Some(started),
            }),
        )
        .into_event();
        scan.ts = at(2);
        s.apply(&scan);
        assert!(
            s.keep("h", 42).is_some(),
            "an owner may come back: a keep lapsed only by being down stays a record and vetoes automatic stops"
        );
    }

    #[test]
    fn an_invalid_scan_proof_does_not_end_a_lapsed_keep() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let started = at(0);
        let mut s = State::default();
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 42,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: None,
            started,
            cwd: None,
            since: at(1),
        });
        s.agents.insert_away(
            "agent:h/s/a".into(),
            at(1) - KEEP_DOWN_GRACE - chrono::Duration::seconds(1),
        );
        let mut scan = ev(
            ActorKind::Host,
            Known::ProcessOrphaned(ProcessOrphaned {
                host: "h".into(),
                pid: 42,
                cwd: Some("/w".into()),
                why: Some("worktree gone".into()),
                since: None,
                started: None,
            }),
        )
        .into_event();
        scan.ts = at(2);
        s.apply(&scan);
        assert!(
            s.keep("h", 42).is_some(),
            "a positive proof without its process attempt must not end the keep it cannot replace"
        );
    }

    #[test]
    fn a_keep_whose_until_is_already_past_folds_nothing() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/a"));
        let mut keep = ev(
            ActorKind::Agent,
            Known::ProcessKept(ProcessKept {
                host: "h".into(),
                pid: 42,
                agent: "agent:h/s/a".into(),
                why: "review server".into(),
                until: Some(at(0)),
                started: at(-1),
                cwd: None,
            }),
        )
        .into_event();
        keep.ts = at(1);
        s.apply(&keep);
        assert!(
            s.proof("h", 42).is_none(),
            "a keep already past its deadline is not a claim"
        );
    }

    #[test]
    fn an_unproved_tombstone_prunes_after_a_day() {
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let at = |min| t0 + chrono::Duration::minutes(min);
        let mut s = State::default();
        let scan = |pid, started, why: Option<&str>, ts| {
            let mut e = ev(
                ActorKind::Host,
                Known::ProcessOrphaned(ProcessOrphaned {
                    host: "h".into(),
                    pid,
                    cwd: Some("/w".into()),
                    why: why.map(str::to_string),
                    since: None,
                    started,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        s.apply(&scan(42, Some(at(0)), Some("worktree gone"), at(1)));
        s.apply(&scan(42, Some(at(0)), None, at(2)));
        assert!(s.proof("h", 42).is_some(), "the clear leaves a tombstone");
        s.apply(&scan(
            43,
            None,
            None,
            at(2) + crate::state::PROOF_TOMBSTONE_KEPT + chrono::Duration::minutes(1),
        ));
        assert!(
            s.proof("h", 42).is_none(),
            "an old tombstone does not grow the state forever"
        );
    }

    #[test]
    fn a_live_worktree_scan_proof_folds_report_only_not_killable() {
        let mut s = State::default();
        let started = Utc::now();
        s.apply(
            &ev(
                ActorKind::Host,
                Known::ProcessOrphaned(ProcessOrphaned {
                    host: "h".into(),
                    pid: 42,
                    cwd: Some("/w".into()),
                    why: Some(crate::scan::LIVE_WHY.into()),
                    since: None,
                    started: Some(started),
                }),
            )
            .into_event(),
        );
        let proof = s.proof("h", 42).unwrap();
        assert!(proof.report_only());
        assert_eq!(
            crate::proof::may_kill(Some(proof), Some(started)),
            Err(crate::proof::KillRefusal::ReportOnly)
        );
    }

    #[test]
    fn a_service_report_folds_only_from_its_own_host_and_clears() {
        let mut s = State::default();
        let t0 = Utc::now();
        let report = |kind, host: &str, pid: u32, unit: Option<&str>, started| {
            ev(
                kind,
                Known::ProcessService(ProcessService {
                    host: host.into(),
                    pid,
                    unit: unit.map(str::to_string),
                    started,
                }),
            )
            .into_event()
        };
        s.apply(&report(
            ActorKind::Host,
            "h",
            100,
            Some("x.service"),
            Some(t0),
        ));
        assert_eq!(s.service("h", 100).unwrap().unit, "x.service");
        // Only the host it names may report or clear: an agent, or another host, folds
        // nothing — a token must not spare a pid another host would prove an orphan.
        s.apply(&report(
            ActorKind::Agent,
            "h",
            101,
            Some("y.service"),
            Some(t0),
        ));
        let mut foreign = report(ActorKind::Host, "h", 101, Some("y.service"), Some(t0));
        foreign.actor.id = "host:other".into();
        s.apply(&foreign);
        let mut own_other = report(ActorKind::Host, "other", 102, Some("z.service"), Some(t0));
        own_other.actor.id = "host:other".into();
        s.apply(&own_other);
        assert!(!s.service("h", 101).is_some());
        assert_eq!(s.service("other", 102).unwrap().unit, "z.service");
        // The record names the process it saw: a reused pid is no service's own.
        assert_eq!(s.service_of("h", 100, Some(t0)), Some("x.service"));
        assert_eq!(
            s.service_of("h", 100, Some(t0 + chrono::Duration::seconds(1))),
            None
        );
        assert_eq!(s.service_of("h", 100, None), None);
        // A service report that cannot name the process attempt folds nothing: it must
        // never erase the orphan proof already standing for the pid.
        s.apply(
            &ev(
                ActorKind::Host,
                Known::ProcessOrphaned(ProcessOrphaned {
                    host: "h".into(),
                    pid: 103,
                    cwd: Some("/w".into()),
                    why: Some("worktree gone".into()),
                    since: None,
                    started: Some(t0),
                }),
            )
            .into_event(),
        );
        s.apply(&report(
            ActorKind::Host,
            "h",
            103,
            Some("mystery.service"),
            None,
        ));
        assert!(
            s.service("h", 103).is_none()
                && s.proof("h", 103)
                    .and_then(ProcProof::killable_orphan)
                    .is_some(),
            "no start, no service claim over a killable proof"
        );
        // A re-report renames the unit, keeping the first `since`; none clears.
        let rename = report(ActorKind::Host, "h", 100, Some("x2.service"), Some(t0));
        let since = s.service("h", 100).unwrap().since;
        s.apply(&rename);
        assert_eq!(s.service("h", 100).unwrap().unit, "x2.service");
        assert_eq!(s.service("h", 100).unwrap().since, since);
        s.apply(&report(ActorKind::Host, "h", 100, None, None));
        assert!(!s.service("h", 100).is_some());
        assert!(s.service("other", 102).is_some());
    }

    #[test]
    fn a_hung_report_folds_keeps_its_first_since_and_clears() {
        let mut s = State::default();
        let hung = |evidence: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::ProcessHung(ProcessHung {
                    host: "h".into(),
                    pid: 30,
                    pids: vec![30, 31],
                    agent: Some("agent:h/s/o-1".into()),
                    command: Some("bash scripts/e2e.sh".into()),
                    started: None,
                    evidence: evidence.map(str::to_string),
                    since: None,
                    checked: None,
                    notice: None,
                }),
            )
            .into_event()
        };
        let first = hung(Some("0% CPU"));
        s.apply(&first);
        s.apply(&hung(Some("0% CPU, 6m")));
        let h = &s.hung["h:30"];
        assert_eq!(h.since, Some(first.ts), "the first report dates it");
        assert_eq!(h.evidence.as_deref(), Some("0% CPU, 6m"));
        assert_eq!(h.pids, vec![30, 31]);
        s.apply(&hung(None));
        assert!(s.hung.is_empty());
    }

    fn hang(
        evidence: Option<&str>,
        started: Option<DateTime<Utc>>,
        notice: Option<HangNotice>,
    ) -> Event {
        ev(
            ActorKind::Host,
            Known::ProcessHung(ProcessHung {
                host: "h".into(),
                pid: 30,
                pids: vec![30],
                agent: None,
                command: None,
                started,
                evidence: evidence.map(str::to_string),
                since: None,
                checked: None,
                notice,
            }),
        )
        .into_event()
    }

    #[test]
    fn a_hung_notice_only_moves_forward_and_an_older_writer_keeps_it() {
        let t = Utc::now();
        let told = HangNotice::OwnerTold { at: t };
        let esc = HangNotice::Escalated { at: t };
        let mut s = State::default();
        s.apply(&hang(Some("e"), None, Some(HangNotice::Untold)));
        s.apply(&hang(Some("e"), None, Some(told)));
        assert_eq!(s.hung["h:30"].notice, Some(told));
        s.apply(&hang(Some("e"), None, None));
        assert_eq!(
            s.hung["h:30"].notice,
            Some(told),
            "an old-shape report keeps it"
        );
        s.apply(&hang(Some("e"), None, Some(esc)));
        s.apply(&hang(Some("e"), None, Some(told)));
        s.apply(&hang(Some("e"), None, Some(HangNotice::Untold)));
        assert_eq!(s.hung["h:30"].notice, Some(esc), "no move back");
    }

    #[test]
    fn a_late_clear_of_an_older_process_on_a_reused_pid_changes_nothing() {
        let old = Utc::now() - chrono::Duration::hours(1);
        let new = Utc::now();
        let mut s = State::default();
        s.apply(&hang(
            Some("e"),
            Some(new),
            Some(HangNotice::OwnerTold { at: new }),
        ));
        s.apply(&hang(None, Some(old), None));
        assert!(
            s.hung.contains_key("h:30"),
            "a late clear of the old process"
        );
        s.apply(&hang(None, Some(new), None));
        assert!(s.hung.is_empty(), "the clear naming the stored process");
    }

    #[test]
    fn a_newer_process_on_the_pid_starts_an_untold_episode_and_an_unnamed_clear_still_clears() {
        let old = Utc::now() - chrono::Duration::hours(1);
        let new = Utc::now();
        let mut s = State::default();
        s.apply(&hang(
            Some("e"),
            Some(old),
            Some(HangNotice::Escalated { at: old }),
        ));
        s.apply(&hang(Some("e"), Some(new), None));
        assert_eq!(s.hung["h:30"].notice, None);
        s.apply(&hang(None, None, None));
        assert!(s.hung.is_empty(), "an old-shape clear names no start");
    }

    #[test]
    fn a_hung_record_from_an_older_binary_reads_and_writes_without_a_notice() {
        let line = r#"{"host":"h","pid":30,"evidence":"0% CPU"}"#;
        let h: ProcessHung = serde_json::from_str(line).unwrap();
        assert_eq!(h.notice, None);
        assert!(!serde_json::to_string(&h).unwrap().contains("notice"));
        let n = r#"{"host":"h","pid":30,"evidence":"e","notice":{"state":"untold"}}"#;
        assert_eq!(
            serde_json::from_str::<ProcessHung>(n).unwrap().notice,
            Some(HangNotice::Untold)
        );
    }

    #[test]
    fn every_stored_notice_meets_every_reported_one_against_the_written_moves() {
        let t = Utc::now();
        let t2 = t + chrono::Duration::minutes(5);
        let (u, o, o2, e) = (
            HangNotice::Untold,
            HangNotice::OwnerTold { at: t },
            HangNotice::OwnerTold { at: t2 },
            HangNotice::Escalated { at: t },
        );
        // (stored, reported, result): forward moves and fills land, everything else keeps stored.
        let moves = [
            (None, None, None),
            (None, Some(u), Some(u)),
            (None, Some(o), Some(o)),
            (None, Some(e), Some(e)),
            (Some(u), None, Some(u)),
            (Some(u), Some(u), Some(u)),
            (Some(u), Some(o), Some(o)),
            (Some(u), Some(e), Some(e)),
            (Some(o), None, Some(o)),
            (Some(o), Some(u), Some(o)),
            (Some(o), Some(o2), Some(o)),
            (Some(o), Some(e), Some(e)),
            (Some(e), None, Some(e)),
            (Some(e), Some(u), Some(e)),
            (Some(e), Some(o), Some(e)),
            (Some(e), Some(e), Some(e)),
        ];
        let rec = |notice| ProcessHung {
            host: "h".into(),
            pid: 30,
            pids: vec![30],
            agent: None,
            command: None,
            started: Some(t),
            evidence: Some("e".into()),
            since: None,
            checked: None,
            notice,
        };
        for (stored, reported, want) in moves {
            let got = hang_next(Some(&rec(stored)), &rec(reported), t2);
            assert_eq!(
                got,
                Some(HangMove::Store(ProcessHung {
                    since: Some(t2),
                    ..rec(want)
                })),
                "stored {stored:?}, reported {reported:?}"
            );
        }
    }

    #[test]
    fn a_report_of_another_start_is_a_new_episode_and_one_naming_no_start_keeps_the_episode() {
        let old = Utc::now() - chrono::Duration::hours(1);
        let new = Utc::now();
        let mut s = State::default();
        s.apply(&hang(
            Some("e"),
            Some(new),
            Some(HangNotice::Escalated { at: new }),
        ));
        let before = s.hung["h:30"].clone();
        s.apply(&hang(Some("e"), None, None));
        assert_eq!(s.hung["h:30"], before, "no start: the stored process");
        s.apply(&hang(Some("e"), Some(old), None));
        let h = &s.hung["h:30"];
        assert_eq!(
            (h.started, h.notice),
            (Some(old), None),
            "another start: new episode"
        );
    }

    #[test]
    fn an_old_binarys_event_line_folds_and_a_notice_round_trips() {
        let line = serde_json::to_string(&hang(Some("0% CPU"), Some(Utc::now()), None)).unwrap();
        assert!(!line.contains("notice"), "{line}");
        let e: Event = serde_json::from_str(&line).expect("the old shape parses");
        let mut s = State::default();
        s.apply(&e);
        assert_eq!(s.hung["h:30"].notice, None);
        for n in [
            HangNotice::Untold,
            HangNotice::OwnerTold { at: Utc::now() },
            HangNotice::Escalated { at: Utc::now() },
        ] {
            let j = serde_json::to_string(&n).unwrap();
            assert_eq!(serde_json::from_str::<HangNotice>(&j).unwrap(), n);
        }
        assert_eq!(
            serde_json::to_string(&HangNotice::Untold).unwrap(),
            r#"{"state":"untold"}"#
        );
    }

    #[test]
    fn a_hog_report_folds_keeps_its_first_since_stops_and_clears() {
        let mut s = State::default();
        let hog = |cpu_pct, stopped: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::ProcessHog(ProcessHog {
                    host: "h".into(),
                    pgid: 100,
                    procs: 2,
                    pids: vec![100, 101],
                    cpu_pct,
                    chain: vec!["launchd(1)".into(), "python(101)".into()],
                    started: None,
                    since: None,
                    stopped: stopped.map(str::to_string),
                    stopped_at: stopped.map(|_| Utc::now()),
                }),
            )
            .into_event()
        };
        let first = hog(Some(80), None);
        s.apply(&first);
        s.apply(&hog(Some(83), None));
        let h = &s.hogs["h:100"];
        assert_eq!(h.hog.since, Some(first.ts), "the first hot report dates it");
        assert_eq!(h.hog.cpu_pct, Some(83));
        s.apply(&hog(None, Some("TERM 100, 101")));
        let h = &s.hogs["h:100"];
        assert_eq!(h.hog.stopped.as_deref(), Some("TERM 100, 101"));
        assert!(h.hog.cpu_pct.is_none(), "a stopped group is no longer hot");
        s.apply(&hog(None, None));
        assert!(s.hogs.is_empty(), "an empty report clears it");
    }

    #[test]
    fn a_hog_report_counts_only_from_the_host_it_names() {
        let body = |host: &str| {
            Known::ProcessHog(ProcessHog {
                host: host.into(),
                pgid: 100,
                procs: 1,
                pids: vec![100],
                cpu_pct: Some(80),
                chain: Vec::new(),
                started: None,
                since: None,
                stopped: None,
                stopped_at: None,
            })
        };
        let mut s = State::default();
        s.apply(&ev(ActorKind::Agent, body("h")).into_event());
        assert!(s.hogs.is_empty(), "an agent cannot report a process hog");
        s.apply(&ev(ActorKind::Host, body("other")).into_event());
        assert!(s.hogs.is_empty(), "host:h cannot report for another host");
        s.apply(&ev(ActorKind::Host, body("h")).into_event());
        assert_eq!(s.hogs.len(), 1);
    }

    #[test]
    fn a_hung_report_counts_only_from_the_host_it_names() {
        let body = |host: &str| {
            Known::ProcessHung(ProcessHung {
                host: host.into(),
                pid: 30,
                pids: vec![30],
                agent: None,
                command: None,
                started: None,
                evidence: Some("0% CPU".into()),
                since: None,
                checked: None,
                notice: None,
            })
        };
        let mut s = State::default();
        s.apply(&ev(ActorKind::Agent, body("h")).into_event());
        assert!(s.hung.is_empty(), "an agent cannot report a process hung");
        s.apply(&ev(ActorKind::Host, body("other")).into_event());
        assert!(s.hung.is_empty(), "host:h cannot report for another host");
        assert!(crate::doctor::hung_pids(&s, "h", Utc::now()).is_empty());
        s.apply(&ev(ActorKind::Host, body("h")).into_event());
        assert_eq!(s.hung.len(), 1);
        let mut clear = ev(ActorKind::Agent, body("h"));
        if let Known::ProcessHung(d) = &mut clear.body {
            d.evidence = None;
        }
        s.apply(&clear.into_event());
        assert_eq!(s.hung.len(), 1, "nor clear one");
    }

    #[test]
    fn presence() {
        let a = "agent:h/s/a".to_string();
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: a.clone(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: None,
            }),
        );
        let busy = ev(
            ActorKind::Host,
            Known::AgentState(AgentStateChanged {
                agent: a.clone(),
                state: AgentState::Working,
                session: None,
            }),
        );
        let events = [up.into_event(), busy.into_event()];
        let s = State::fold(&events);
        assert_eq!(s.agents[&a].state, AgentState::Working);
        assert_eq!(s.agents[&a].since, events[1].ts);

        let down = ev(
            ActorKind::Host,
            Known::AgentDown(AgentDown {
                agent: a.clone(),
                reason: None,
                session: None,
            }),
        );
        let s = State::fold(events.iter().chain([&down.into_event()]));
        assert!(s.agents.is_empty());
    }

    /// A record written before the agent last started working names a stop it has left. The
    /// event carries no field for it, so an older binary reads the same log.
    #[test]
    fn a_stuck_record_older_than_the_last_working_stretch_is_refused() {
        let a = "agent:h/s/a".to_string();
        let host = |k| ev(ActorKind::Host, k).into_event();
        let up = host(Known::AgentUp(AgentUp {
            agent: a.clone(),
            host: "h".into(),
            kind: Some("claude".into()),
            state: AgentState::Working,
            pane: None,
        }));
        let idle = host(Known::AgentState(AgentStateChanged {
            agent: a.clone(),
            state: AgentState::Idle,
            session: None,
        }));
        let record = host(Known::AgentStuck(AgentStuck {
            agent: a.clone(),
            cause: Some(StuckCause::Waiting),
            detail: "q".into(),
            until: None,
            session: None,
        }));
        let mut s = State::fold([&up, &idle]);
        let mut old = record.clone();
        old.ts = s.agents[&a].worked.unwrap() - chrono::Duration::minutes(1);
        s.apply(&old);
        assert!(s.episodes.is_empty());
        s.apply(&record);
        assert!(s.episodes.contains_key(&a));
    }

    /// The wire rule: events an older host writes parse and fold, and the served state still
    /// carries `stuck` and `signals` in the shape an older `ps`, `tui` or board reads.
    #[test]
    fn old_shape_events_fold_and_the_state_keeps_the_old_maps() {
        let a = "agent:h/s/a";
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: None,
            }),
        )
        .into_event();
        let old = |ty: &str, data: serde_json::Value| {
            let mut v = serde_json::to_value(&up).unwrap();
            v["id"] = ulid::Ulid::new().to_string().into();
            v["type"] = ty.into();
            v["data"] = data;
            v["ts"] = serde_json::to_value(Utc::now()).unwrap();
            serde_json::from_value::<Event>(v).unwrap()
        };
        let signal = old(
            "agent.signal",
            serde_json::json!({"agent": a, "program": "claude", "signal": "error", "detail": "boom"}),
        );
        let stuck = old(
            "agent.stuck",
            serde_json::json!({"agent": a, "cause": "error", "detail": "error: boom"}),
        );
        let mut s = State::fold([&up, &signal, &stuck]);
        let v = serde_json::to_value(&s).unwrap();
        assert_eq!(v["signals"][a]["signal"], "error");
        assert_eq!(v["signals"][a]["program"], "claude");
        assert_eq!(v["signals"][a]["detail"], "boom");
        assert_eq!(v["stuck"][a]["cause"], "error");
        assert_eq!(v["stuck"][a]["detail"], "error: boom");
        s.apply(&old(
            "agent.signal",
            serde_json::json!({"agent": a, "program": "claude", "signal": "prompt"}),
        ));
        assert!(s.stuck.is_empty() && s.signals.is_empty());
    }

    #[test]
    fn an_older_agent_up_does_not_take_the_session_the_agent_is_in() {
        let a = "agent:h/s/a".to_string();
        let up = |id: &str, state, pane: &str| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a.clone(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state,
                    pane: Some(pane.into()),
                }),
            )
            .into_event();
            e.id = id.into();
            e
        };
        let older = ulid::Ulid::from_parts(2_000, 1).to_string();
        let newer = ulid::Ulid::from_parts(3_000, 1).to_string();
        let older_up = up(&older, AgentState::Idle, "w:1");
        let newer_up = up(&newer, AgentState::Working, "w:2");
        let s = State::fold([&newer_up, &older_up]);
        assert_eq!(s.agents[&a].session, newer);
        assert_eq!(s.agents[&a].state, AgentState::Working);
        assert_eq!(s.agents[&a].pane.as_deref(), Some("w:2"));
    }

    #[test]
    fn an_older_agent_up_does_not_revive_the_agents_last_session() {
        let a = "agent:h/s/a".to_string();
        let up = |id: &str| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a.clone(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: Some("w:1".into()),
                }),
            )
            .into_event();
            e.id = id.into();
            e
        };
        let older = ulid::Ulid::from_parts(2_000, 1).to_string();
        let newer = ulid::Ulid::from_parts(3_000, 1).to_string();
        let down = ev(
            ActorKind::Host,
            Known::AgentDown(AgentDown {
                agent: a.clone(),
                reason: None,
                session: Some(newer.clone()),
            }),
        )
        .into_event();
        let (newer_up, older_up) = (up(&newer), up(&older));
        let s = State::fold([&newer_up, &down, &older_up]);
        assert!(!s.agents.contains_key(&a));
    }

    #[test]
    fn a_usage_sample_of_an_older_session_changes_nothing() {
        let a = "agent:h/s/a".to_string();
        let older = ulid::Ulid::from_parts(2_000, 1).to_string();
        let newer = ulid::Ulid::from_parts(3_000, 1).to_string();
        let mut up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: a.clone(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        up.id = newer.clone();
        let usage = |session: Option<&str>, cwd: &str, random: u128| {
            let mut data = serde_json::json!({ "agent": a, "cwd": cwd });
            if let Some(session) = session {
                data["session"] = session.into();
            }
            serde_json::from_value(serde_json::json!({
                "id": ulid::Ulid::from_parts(4_000, random).to_string(),
                "v": 1,
                "ts": "2026-01-01T00:00:00Z",
                "actor": { "kind": "host", "id": "host:h" },
                "project": "p",
                "type": "agent.usage",
                "data": data,
            }))
            .unwrap()
        };
        let mut s = State::fold([&up]);
        s.apply(&usage(Some(&newer), "/w/new", 1));
        assert_eq!(
            s.agents[&a].usage.as_ref().and_then(|u| u.cwd.as_deref()),
            Some("/w/new")
        );
        s.apply(&usage(Some(&older), "/w/old", 2));
        assert_eq!(
            s.agents[&a].usage.as_ref().and_then(|u| u.cwd.as_deref()),
            Some("/w/new")
        );
        assert_eq!(s.first_cwd.get(&a).map(String::as_str), Some("/w/new"));
    }

    /// #455 part 3: `agent.down` and `agent.state` that name an older session change nothing;
    /// one naming none (an older writer) still applies. `agent.stuck` of an agent that is not up
    /// is dropped; an `agent.up` in another pane or of another program ends the previous one's
    /// stuck record and hook signal, a host restart's re-up keeps them.
    #[test]
    fn events_of_an_older_session_leave_the_current_one_alone() {
        let a = "agent:h/s/a".to_string();
        let up = || {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a.clone(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: Some("w:1".into()),
                }),
            )
            .into_event()
        };
        let state = |session: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::AgentState(AgentStateChanged {
                    agent: a.clone(),
                    state: AgentState::Working,
                    session: session.map(str::to_string),
                }),
            )
            .into_event()
        };
        let down = |session: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a.clone(),
                    reason: None,
                    session: session.map(str::to_string),
                }),
            )
            .into_event()
        };
        let stuck_of = |session: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::AgentStuck(crate::event::AgentStuck {
                    agent: a.clone(),
                    cause: Some(crate::event::StuckCause::Quota),
                    detail: "q".into(),
                    until: None,
                    session: session.map(str::to_string),
                }),
            )
            .into_event()
        };
        let stuck = || stuck_of(None);
        let signal = || {
            ev(
                ActorKind::Agent,
                Known::AgentSignal(crate::event::AgentSignal {
                    agent: a.clone(),
                    program: "claude".into(),
                    signal: "quota".into(),
                    detail: None,
                }),
            )
            .into_event()
        };
        let (first, second) = (up(), up());
        let s = State::fold([&first, &second]);
        // An older session's state, down and stuck record are refused (#477).
        for e in [
            state(Some(&first.id)),
            down(Some(&first.id)),
            stuck_of(Some(&first.id)),
        ] {
            let mut refused = s.clone();
            refused.apply(&e);
            refused.last = s.last.clone();
            assert_eq!(refused, s, "{:?}", e.body);
        }
        // The current session's, or one naming none, apply.
        for st in [state(Some(&second.id)), state(None)] {
            let mut t = s.clone();
            t.apply(&st);
            assert_eq!(t.agents[&a].state, AgentState::Working);
        }
        for d in [down(Some(&second.id)), down(None)] {
            let mut t = s.clone();
            t.apply(&d);
            assert!(t.agents.is_empty());
        }
        // A stuck record of an agent that is not up is dropped.
        let mut gone = State::default();
        gone.apply(&stuck());
        assert!(gone.episodes.is_empty());
        // A host restart re-ups the same program in the same pane: its stopped episode (an
        // account stop, a quota wait) still stands. Another pane or program ends it.
        let mut t = s.clone();
        t.apply(&stuck_of(Some(&second.id)));
        assert!(t.episodes.contains_key(&a), "the current session's applies");
        t.apply(&stuck());
        t.apply(&signal());
        assert!(t.episodes.contains_key(&a));
        t.apply(&up());
        assert!(t.episodes.contains_key(&a), "a re-up keeps it");
        let mut moved = up();
        if let Body::Known(Known::AgentUp(u)) = &mut moved.body {
            u.pane = Some("w:2".into());
        }
        t.apply(&moved);
        assert!(t.episodes.is_empty(), "another pane");
        t.apply(&stuck());
        t.apply(&signal());
        let mut other = up();
        if let Body::Known(Known::AgentUp(u)) = &mut other.body {
            u.pane = Some("w:2".into());
            u.kind = Some("codex".into());
        }
        t.apply(&other);
        assert!(t.episodes.is_empty(), "another program");
    }

    /// #477: a handoff's replacement continues its predecessor's PR: the predecessor's `READY`
    /// binds it too (one implementer, one PR), from the moment it is up.
    #[test]
    fn a_replacement_inherits_its_predecessors_delivery() {
        let (a, a2) = ("agent:h/s/a", "agent:h/s/a-2");
        let up = |id: &str| {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some(format!("w:{id}")),
                }),
            )
            .into_event()
        };
        let mut ready = agent_ev(Known::MsgSent(MsgSent {
            to: "agent:h/s/lead".into(),
            kind: "READY".into(),
            reference: "o/r#5".into(),
            text: "ready".into(),
            closes: Vec::new(),
            group: None,
        }))
        .into_event();
        ready.actor.id = a.into();
        let req = |replaces: Option<&str>, agent: &str| {
            let mut r: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "a-2", "agent": agent, "host": "h", "session": "s", "repo": "o/r",
                "branch": "b", "profile": "p", "brief": "x", "why": "t"
            }))
            .unwrap();
            r.replaces = replaces.map(str::to_string);
            ev(ActorKind::Host, Known::SpawnRequested(Box::new(r))).into_event()
        };
        let role = ev(
            ActorKind::Host,
            Known::AgentRole(crate::event::AgentRole {
                model_role: None,
                agent: a2.into(),
                level: Some(crate::event::Level::Implementer),
                lead: Some("agent:h/s/lead".into()),
                domain: None,
            }),
        )
        .into_event();
        let mut s = State::fold([&up(a), &ready, &req(Some(a), a2), &up(a2), &role]);
        assert_eq!(s.delivered.get(a2), s.delivered.get(a));
        assert!(s.delivered.contains_key(a2));
        assert!(
            s.refuses_assignment(a2, "task:r/9", "agent:h/s/x")
                .is_some(),
            "no second task"
        );
        assert_eq!(
            s.refuses_assignment(a2, "task:r/5", "host:h"),
            None,
            "its handoff's host still moves the predecessor's work to it"
        );
        assert!(
            s.refuses_assignment(a2, "task:r/5", "host:h2").is_some(),
            "another host is no handoff's"
        );
        // Nothing delivered, or no handoff: nothing inherited.
        let fresh = State::fold([&up(a), &req(Some(a), a2), &up(a2)]);
        assert!(!fresh.delivered.contains_key(a2));
        let other = State::fold([&up(a), &ready, &req(None, a2), &up(a2)]);
        assert!(!other.delivered.contains_key(a2));
        // Its own down ends it.
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a2.into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(!s.delivered.contains_key(a2));
    }

    #[test]
    fn a_handoff_replacement_continues_the_prs_lifecycle_as_its_implementer() {
        use crate::pr_lifecycle::{PrLifecycle, ReviewState};
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let new_sha = "ffffffffffffffffffffffffffffffffffffffff";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let up = |id: &str| {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some(format!("w:{id}")),
                }),
            )
            .into_event()
        };
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(a.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let spawn_id = spawn.id.clone();
        let spawned = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: a2.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn_id)
        .into_event();
        let mut s = State::default();
        // Even a lead that takes the work over is its implementer first: independence beats rank.
        s.apply(&role(a2, Level::DomainLead));
        for e in [up(a), ready_by(a, "o/r", 7, sha), spawn, up(a2), spawned] {
            s.apply(&e);
        }
        assert_eq!(s.implementer_of("o/r", 7), Some(a2));
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        assert_eq!(open.ready.as_ref().map(|r| r.worker.as_str()), Some(a2));
        let ReviewState::Due { worker, .. } = &open.review else {
            panic!("review not due: {:?}", open.review)
        };
        assert_eq!(worker, a2);
        // Its own next READY is the same implementer's evidence, not a second implementer's.
        s.apply(&ready_by(a2, "o/r", 7, new_sha));
        let Some(PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        assert_eq!(open.implementer.as_deref(), Some(a2));
        assert_eq!(open.ready.as_ref().map(|r| r.sha.as_str()), Some(new_sha));
        for writer in [a, a2] {
            assert_eq!(
                s.verdict_refused(writer, &ready_verdict(new_sha), Utc::now())
                    .as_deref(),
                Some(format!("{writer} is o/r#7's implementer").as_str()),
                "a handoff must not launder either implementer's own verdict"
            );
        }
    }

    #[test]
    fn a_handoff_refuses_a_ready_verdict_its_replacement_had_already_written() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let up = |id: &str| {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some(format!("w:{id}")),
                }),
            )
            .into_event()
        };
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(a.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let spawn_id = spawn.id.clone();
        let spawned = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: a2.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn_id)
        .into_event();
        let mut s = State::default();
        s.apply(&role_led(a, Level::Implementer, Some(a2)));
        s.apply(&up(a));
        s.apply(&ready_by(a, "o/r", 7, sha));
        // Before the handoff the replacement sits in the implementer's chain, so its verdict
        // counts. Once it takes the work over it is no longer independent of it.
        s.apply(&verdict_by(a2, crate::event::Verdict::Ready, sha));
        assert!(matches!(
            s.verdict_of("o/r", 7),
            Some(crate::pr_lifecycle::VerdictState::Ready { .. })
        ));
        for e in [spawn, up(a2), spawned] {
            s.apply(&e);
        }
        assert_eq!(s.implementer_of("o/r", 7), Some(a2));
        let Some(crate::pr_lifecycle::VerdictState::Refused { why, .. }) = s.verdict_of("o/r", 7)
        else {
            panic!(
                "the replacement's own verdict still counts: {:?}",
                s.verdict_of("o/r", 7)
            )
        };
        assert_eq!(why, &format!("{a2} is o/r#7's implementer"));
    }

    #[test]
    fn only_a_successful_handoff_moves_the_implementer_even_when_events_arrive_late() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let up = |id: &str| {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some(format!("w:{id}")),
                }),
            )
            .into_event()
        };
        let spawn = |a2: &str| {
            let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/r",
                "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
            }))
            .unwrap();
            req.replaces = Some(a.into());
            ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event()
        };
        let result = |spawn: &Event, ok: bool| {
            from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: a2.into(),
                    ok,
                    pane: ok.then(|| "w:dv-7-2".into()),
                    worktree: None,
                    error: (!ok).then(|| "brief did not start".into()),
                }),
            )
            .re(&spawn.id)
            .into_event()
        };
        // A failed handoff never moves the implementer, even if the replacement brief reached
        // an agent.up before the failure was answered.
        let spawn_req = spawn(a2);
        let mut failed = State::default();
        for e in [
            up(a),
            ready_by(a, "o/r", 7, sha),
            spawn_req.clone(),
            up(a2),
            result(&spawn_req, false),
        ] {
            failed.apply(&e);
        }
        assert_eq!(failed.implementer_of("o/r", 7), Some(a));
        // A READY of the replaced worker may fold after the successful handoff evidence. It is
        // the same work: the up replacement is still the implementer it binds.
        let spawn_req = spawn(a2);
        let mut late = State::default();
        for e in [spawn_req.clone(), up(a2), result(&spawn_req, true)] {
            late.apply(&e);
        }
        late.apply(&ready_by(a, "o/r", 7, sha));
        assert_eq!(late.implementer_of("o/r", 7), Some(a2));
    }

    #[test]
    fn a_handoff_result_folded_before_its_request_still_moves_the_implementer() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(a.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: a2.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        let mut s = State::default();
        for e in [ready_by(a, "o/r", 7, sha), result, spawn] {
            s.apply(&e);
        }
        assert_eq!(
            s.implementer_of("o/r", 7),
            Some(a2),
            "the early successful handoff answer must still be evidence once its request lands"
        );
    }

    #[test]
    fn a_predecessors_late_ready_binds_the_replacement_with_the_replacements_context() {
        let old_sha = "0123456789abcdef0123456789abcdef01234567";
        let new_sha = "ffffffffffffffffffffffffffffffffffffffff";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let up = |id: &str| {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some(format!("w:{id}")),
                }),
            )
            .into_event()
        };
        let first_ready = ready_by(a, "o/r", 7, old_sha);
        let late_ready = ready_by(a, "o/r", 7, new_sha);
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/fork",
            "branch": "dv-7", "profile": "codex", "brief": "x", "why": "handoff",
            "lead": "agent:h/s/lead2"
        }))
        .unwrap();
        req.replaces = Some(a.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let spawned = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: a2.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        let mut s = State::default();
        for e in [up(a), first_ready, spawn, up(a2), spawned] {
            s.apply(&e);
        }
        assert_eq!(s.implementer_of("o/r", 7), Some(a2));
        s.apply(&late_ready);
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        let ready = open.ready.as_ref().expect("ready");
        assert_eq!(ready.sha, new_sha);
        assert_eq!(ready.worker, a2);
        assert_eq!(ready.profile.as_deref(), Some("codex"));
        assert_eq!(ready.repo.as_deref(), Some("o/fork"));
        assert_eq!(ready.lead.as_deref(), Some("agent:h/s/lead2"));
        let crate::pr_lifecycle::ReviewState::Due { sha, worker, .. } = &open.review else {
            panic!("review not due: {:?}", open.review)
        };
        assert_eq!(sha, new_sha);
        assert_eq!(worker, a2);
    }

    #[test]
    fn a_replacements_ready_folded_before_its_handoff_is_replayed_when_the_handoff_lands() {
        let old_sha = "0123456789abcdef0123456789abcdef01234567";
        let new_sha = "ffffffffffffffffffffffffffffffffffffffff";
        let (a, a2) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": a2, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(a.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: a2.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        let mut s = State::default();
        s.apply(&ready_by(a, "o/r", 7, old_sha));
        s.apply(&ready_by(a2, "o/r", 7, new_sha));
        s.apply(&spawn);
        s.apply(&result);
        assert_eq!(s.implementer_of("o/r", 7), Some(a2));
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        let ready = open.ready.as_ref().expect("ready");
        assert_eq!(ready.worker, a2);
        assert_eq!(ready.sha, new_sha);
        assert_eq!(ready.profile.as_deref(), Some("devin"));
        assert_eq!(ready.repo.as_deref(), Some("o/r"));
        assert_eq!(ready.lead.as_deref(), Some("host:h"));
        assert!(
            matches!(
                &open.review,
                crate::pr_lifecycle::ReviewState::Due { sha, worker, .. }
                    if sha == new_sha && worker == a2
            ),
            "the replacement's earlier READY must start its own review attempt: {:?}",
            open.review
        );
    }

    #[test]
    fn a_ready_folded_before_its_workers_spawn_is_enriched_when_the_spawn_lands() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7", "agent": worker, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "work",
            "lead": "agent:h/s/lead"
        }))
        .unwrap();
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let mut s = State::default();
        s.apply(&ready_by(worker, "o/r", 7, sha));
        s.apply(&spawn);
        let ready = &s.open_pr("o/r", 7).expect("open").ready;
        let ready = ready.as_ref().expect("ready");
        assert_eq!(ready.profile.as_deref(), Some("devin"));
        assert_eq!(ready.repo.as_deref(), Some("o/r"));
        assert_eq!(ready.lead.as_deref(), Some("agent:h/s/lead"));
    }

    #[test]
    fn a_predecessors_ready_written_after_its_handoff_does_not_move_the_head_back() {
        let old_sha = "0123456789abcdef0123456789abcdef01234567";
        let new_sha = "ffffffffffffffffffffffffffffffffffffffff";
        let (old, new) = ("agent:h/s/dv-7", "agent:h/s/dv-7-2");
        let t0 = Utc::now();
        let mut first = ready_by(old, "o/r", 7, old_sha);
        first.ts = t0;
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": new, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(old.into());
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(2);
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: new.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        result.ts = t0 + chrono::Duration::seconds(3);
        let mut replacement_ready = ready_by(new, "o/r", 7, new_sha);
        replacement_ready.ts = t0 + chrono::Duration::seconds(4);
        let mut late_old_ready = ready_by(old, "o/r", 7, old_sha);
        late_old_ready.ts = t0 + chrono::Duration::seconds(5);
        let mut s = State::default();
        for e in [first, spawn, result, replacement_ready, late_old_ready] {
            s.apply(&e);
        }
        let ready = s
            .open_pr("o/r", 7)
            .expect("open")
            .ready
            .as_ref()
            .expect("ready");
        assert_eq!(ready.worker, new);
        assert_eq!(
            ready.sha, new_sha,
            "a READY the predecessor wrote after the handoff must not regress the replacement's head"
        );
    }

    #[test]
    fn a_reviewer_down_folded_while_the_spawn_was_due_is_kept_when_the_spawn_lands() {
        use crate::pr_lifecycle::ReviewState;
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "{worker} READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(4);
        let mut up = from(
            "host:h",
            Known::AgentUp(AgentUp {
                agent: reviewer.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Working,
            }),
        )
        .into_event();
        up.ts = t0 + chrono::Duration::seconds(1);
        let session = up.id.clone();
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.into(),
                ok: true,
                pane: Some("w:s-rv7".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        result.ts = t0 + chrono::Duration::seconds(2);
        let mut down = from(
            "host:h",
            Known::AgentDown(AgentDown {
                agent: reviewer.into(),
                reason: None,
                session: Some(session),
            }),
        )
        .into_event();
        down.ts = t0 + chrono::Duration::seconds(3);
        let mut ready = ready_by(worker, "o/r", 7, sha);
        ready.ts = t0;
        let down_at = down.ts;

        let mut s = State::default();
        for e in [ready, up, result, down, spawn] {
            s.apply(&e);
        }
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).expect("open").review
        else {
            panic!("not running: {:?}", s.open_pr("o/r", 7).unwrap().review)
        };
        assert_eq!(
            *down_since,
            Some(down_at),
            "the reviewer down that folded before its spawn request must start the down clock"
        );
    }

    #[test]
    fn a_finished_review_releases_a_handoff_that_waited_for_the_reviewers_independence() {
        let (mut s, reviewer, _) = running_review();
        let worker = "agent:h/s/dv-7";
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": reviewer, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        req.replaces = Some(worker.into());
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        let result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.clone(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        s.apply(&spawn);
        s.apply(&result);
        assert_eq!(
            s.implementer_of("o/r", 7),
            Some(worker),
            "the active reviewer must not inherit the work it is reviewing"
        );
        s.apply(
            &from(
                &reviewer,
                Known::ReviewPosted(ReviewPosted {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: sha.into(),
                    findings: 0,
                }),
            )
            .into_event(),
        );
        assert_eq!(
            s.implementer_of("o/r", 7),
            Some(reviewer.as_str()),
            "once the review is finished, the waiting handoff must complete"
        );
    }

    #[test]
    fn a_refused_reviewer_candidate_does_not_starve_a_later_independent_spawn() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let replacement = "agent:h/s/dv-7-2";
        let bad_reviewer = worker;
        let good_reviewer = "agent:h/s/s-rv7-good";
        let t0 = Utc::now();
        let reviewer_spawn = |name: &str, reviewer: &str, seconds: i64| {
            let req: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": name, "agent": reviewer, "host": "h", "session": "s",
                "repo": "o/r", "branch": name, "profile": "sonnet", "brief": "",
                "why": format!(
                    "{replacement} READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
                )
            }))
            .unwrap();
            let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
            spawn.ts = t0 + chrono::Duration::seconds(seconds);
            spawn
        };
        let bad = reviewer_spawn("s-rv7-predecessor", bad_reviewer, 1);
        let good = reviewer_spawn("s-rv7-good", good_reviewer, 2);
        let mut ready = ready_by(worker, "o/r", 7, sha);
        ready.ts = t0;

        let mut handoff_req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7-2", "agent": replacement, "host": "h", "session": "s", "repo": "o/r",
            "branch": "dv-7", "profile": "devin", "brief": "x", "why": "handoff"
        }))
        .unwrap();
        handoff_req.replaces = Some(worker.into());
        let handoff = ev(
            ActorKind::Host,
            Known::SpawnRequested(Box::new(handoff_req)),
        )
        .into_event();
        let result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: replacement.into(),
                ok: true,
                pane: Some("w:dv-7-2".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&handoff.id)
        .into_event();

        let mut s = State::default();
        for e in [bad, good, ready, handoff, result] {
            s.apply(&e);
        }
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        assert!(
            matches!(
                &open.review,
                crate::pr_lifecycle::ReviewState::Requested { reviewer, .. }
                    if reviewer == good_reviewer
            ),
            "the refused predecessor candidate must not starve the later independent reviewer: {:?}",
            open.review
        );
    }

    #[test]
    fn a_verdict_written_before_the_reviewers_spawn_succeeded_stays_refused() {
        use crate::pr_lifecycle::VerdictState;
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "{worker} READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(1);
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.into(),
                ok: true,
                pane: Some("w:s-rv7".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        result.ts = t0 + chrono::Duration::seconds(3);
        let mut ready = ready_by(worker, "o/r", 7, sha);
        ready.ts = t0;
        let mut early_verdict = verdict_by(reviewer, crate::event::Verdict::Ready, sha);
        early_verdict.ts = t0 + chrono::Duration::seconds(2);
        let mut late_verdict = verdict_by(reviewer, crate::event::Verdict::Ready, sha);
        late_verdict.ts = t0 + chrono::Duration::seconds(4);

        let mut s = State::default();
        // Replica order is not causal: the later result folds before the earlier verdict.
        for e in [ready, spawn, result, early_verdict] {
            s.apply(&e);
        }
        let open = s.open_pr("o/r", 7).expect("open");
        assert!(
            matches!(&open.verdict, VerdictState::Refused { by, .. } if by == reviewer),
            "a verdict written before the reviewer spawn succeeded must not count: {:?}",
            open.verdict
        );
        s.apply(&late_verdict);
        let open = s.open_pr("o/r", 7).expect("open");
        assert!(
            matches!(&open.verdict, VerdictState::Ready { by, .. } if by == reviewer),
            "a verdict written after the reviewer spawn succeeded must count: {:?}",
            open.verdict
        );
    }

    #[test]
    fn reviewer_evidence_folded_before_its_ready_is_replayed_when_the_ready_lands() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "agent:h/s/dv-7 READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(1);
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.into(),
                ok: true,
                pane: Some("w:s-rv7".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        result.ts = t0 + chrono::Duration::seconds(2);
        let mut posted = ev(
            ActorKind::Agent,
            Known::ReviewPosted(ReviewPosted {
                repo: "o/r".into(),
                pr: 7,
                sha: sha.into(),
                findings: 2,
            }),
        );
        posted.actor.id = reviewer.into();
        let mut posted = posted.into_event();
        posted.ts = t0 + chrono::Duration::seconds(3);
        let mut ready = ready_by("agent:h/s/dv-7", "o/r", 7, sha);
        ready.ts = t0;
        let mut s = State::default();
        // Replica order is not causal: the post and spawn chain can arrive before the READY.
        for e in [posted, spawn, result, ready] {
            s.apply(&e);
        }
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        assert!(
            matches!(
                open.review,
                crate::pr_lifecycle::ReviewState::Reviewed { findings: 2, .. }
            ),
            "the successful attempt's folded post must count: {:?}",
            open.review
        );
    }

    /// A reviewer's closed task or accepted retire that folded before its READY is one-shot
    /// lifecycle evidence: the replay when the READY lands must apply it again, or the review
    /// stays running forever.
    #[test]
    fn a_reviewers_closed_task_or_retire_folded_before_its_ready_ends_the_review() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let at = |mut e: Event, secs| {
            e.ts = t0 + chrono::Duration::seconds(secs);
            e
        };
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "agent:h/s/dv-7 READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let spawn = at(
            ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event(),
            1,
        );
        let result = at(
            from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.into(),
                    ok: true,
                    pane: Some("w:s-rv7".into()),
                    worktree: None,
                    error: None,
                }),
            )
            .re(&spawn.id)
            .into_event(),
            2,
        );
        let task = "task:r/s-rv7-01234567";
        let created = at(
            from(
                "host:h",
                Known::TaskCreated(TaskCreated {
                    title: "review o/r#7 at 01234567".into(),
                    url: None,
                }),
            )
            .task(task)
            .into_event(),
            3,
        );
        let done = at(
            from(
                reviewer,
                Known::TaskState(TaskStateChanged {
                    state: crate::event::TaskState::Completed,
                }),
            )
            .task(task)
            .into_event(),
            4,
        );
        let retire = at(
            from(
                "agent:h/s/lead",
                Known::RetireRequested(RetireRequested {
                    agent: reviewer.into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                }),
            )
            .into_event(),
            3,
        );
        let retired = at(
            from(
                "host:h",
                Known::RetireResult(RetireResult::new(
                    reviewer.into(),
                    crate::event::RetireOutcome::Retired,
                    "retired".into(),
                )),
            )
            .re(&retire.id)
            .into_event(),
            4,
        );
        let ready = at(ready_by("agent:h/s/dv-7", "o/r", 7, sha), 0);
        for (log, why) in [
            (
                vec![spawn.clone(), result.clone(), created, done, ready.clone()],
                "its task is closed",
            ),
            (
                vec![spawn, result, retire, retired, ready],
                "its agent is retired",
            ),
        ] {
            let s = State::fold(&log);
            let Some(crate::pr_lifecycle::ReviewState::Gone { why: got, .. }) =
                s.open_pr("o/r", 7).map(|o| &o.review)
            else {
                panic!("{why}: {:?}", s.open_pr("o/r", 7))
            };
            assert_eq!(got, why);
        }
    }

    #[test]
    fn a_spawn_result_folded_before_its_request_is_kept_for_that_request() {
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s",
            "repo": "o/r", "branch": "dv-1", "profile": "devin", "brief": "", "why": "work"
        }))
        .unwrap();
        let spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(request))).into_event();
        let result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-1".into(),
                ok: true,
                pane: Some("w:dv-1".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        let wrong_host = from(
            "host:h2",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-1".into(),
                ok: false,
                pane: None,
                worktree: None,
                error: Some("not this host's answer".into()),
            }),
        )
        .re(&spawn.id)
        .into_event();
        let mut s = State::default();
        s.apply(&wrong_host);
        s.apply(&result);
        s.apply(&spawn);
        assert_eq!(
            s.spawns[&spawn.id].result().map(|r| r.ok),
            Some(true),
            "a replica order that answers before the request must not drop the answer"
        );
    }

    #[test]
    fn a_reviewer_result_folded_before_its_request_still_runs_the_review() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "agent:h/s/dv-7 READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(2);
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.into(),
                ok: true,
                pane: Some("w:s-rv7".into()),
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn.id)
        .into_event();
        result.ts = t0 + chrono::Duration::seconds(1);
        let mut ready = ready_by("agent:h/s/dv-7", "o/r", 7, sha);
        ready.ts = t0;
        for order in [
            [ready.clone(), result.clone(), spawn.clone()],
            [result, spawn, ready],
        ] {
            let mut s = State::default();
            for e in order {
                s.apply(&e);
            }
            let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
                panic!("no open lifecycle")
            };
            assert!(
                matches!(
                    open.review,
                    crate::pr_lifecycle::ReviewState::Running { .. }
                ),
                "the early result must move the review beyond Requested: {:?}",
                open.review
            );
        }
    }

    #[test]
    fn a_finished_attempts_spawn_is_not_replayed_into_a_fresh_same_sha_ready() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let reviewer = "agent:h/s/s-rv7-01234567";
        let t0 = Utc::now();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv7-01234567", "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": "s-rv7-01234567", "profile": "sonnet", "brief": "",
            "why": format!(
                "agent:h/s/dv-7 READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        let mut first_ready = ready_by("agent:h/s/dv-7", "o/r", 7, sha);
        first_ready.ts = t0;
        let mut spawn = ev(ActorKind::Host, Known::SpawnRequested(Box::new(req))).into_event();
        spawn.ts = t0 + chrono::Duration::seconds(1);
        let mut failed = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.into(),
                ok: false,
                pane: None,
                worktree: None,
                error: Some("brief did not start".into()),
            }),
        )
        .re(&spawn.id)
        .into_event();
        failed.ts = t0 + chrono::Duration::seconds(2);
        let mut second_ready = ready_by("agent:h/s/dv-7", "o/r", 7, sha);
        second_ready.ts = t0 + chrono::Duration::seconds(3);
        let mut s = State::default();
        for e in [first_ready, spawn, failed, second_ready] {
            s.apply(&e);
        }
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("no open lifecycle")
        };
        assert!(
            matches!(open.review, crate::pr_lifecycle::ReviewState::Due { .. }),
            "the old attempt must not satisfy or close the new one: {:?}",
            open.review
        );
    }

    /// #470: the session a `run --detach` job started in outlives its group's record, belongs to
    /// the first agent that recorded it, keeps its earliest job's start, and goes with that
    /// agent's `agent.down`.
    #[test]
    fn a_detached_jobs_session_outlives_its_record_until_its_agent_is_down() {
        use crate::event::ProcessDetached;
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let t0 = Utc::now() - chrono::Duration::hours(1);
        let job = |by: &str, pid: u32, started: Option<DateTime<Utc>>, sid| {
            let host = by == "host:h";
            ev(
                if host {
                    ActorKind::Host
                } else {
                    ActorKind::Agent
                },
                Known::ProcessDetached(ProcessDetached {
                    host: "h".into(),
                    pid,
                    agent: if host { a.into() } else { by.into() },
                    cmd: None,
                    started,
                    sid,
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        for e in [
            job(a, 10, Some(t0), Some(500)),
            job(a, 11, Some(t0 - chrono::Duration::minutes(5)), Some(500)),
            job(b, 12, Some(t0), Some(500)),
            job(b, 13, Some(t0), Some(600)),
        ] {
            let mut e = e;
            e.actor.id = match &e.body {
                Body::Known(Known::ProcessDetached(d)) => d.agent.clone(),
                _ => unreachable!(),
            };
            s.apply(&e);
        }
        let j = &s.job_sessions["h:500"];
        assert_eq!(j.agent, a, "b never takes a's session");
        assert_eq!(
            j.started,
            t0 - chrono::Duration::minutes(5),
            "the earliest job"
        );
        assert_eq!(s.job_sessions["h:600"].agent, b);
        // The host clears the group's record when its leader exits: the session stays.
        let mut clear = job("host:h", 10, None, None);
        clear.actor.id = "host:h".into();
        s.apply(&clear);
        assert!(!s.detached.contains_key("h:10"));
        assert!(s.job_sessions.contains_key("h:500"));
        s.apply(&up_ev(a));
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a.into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(!s.job_sessions.contains_key("h:500"), "gone with its agent");
        assert!(s.job_sessions.contains_key("h:600"));
        // #477: another agent's later leader record moves nothing: its start is its own claim.
        let t1 = t0 + chrono::Duration::minutes(1);
        let mut later = job(a, 600, Some(t1), Some(600));
        later.actor.id = a.into();
        s.apply(&later);
        assert_eq!(s.job_sessions["h:600"].agent, b);
        // The same agent's later leader takes its own session over: its start is the new one's.
        let mut t = s.clone();
        let mut gone = job("host:h", 600, None, None);
        gone.actor.id = "host:h".into();
        t.apply(&gone);
        let mut again = job(b, 600, Some(t0 + chrono::Duration::minutes(2)), Some(600));
        again.actor.id = b.into();
        t.apply(&again);
        assert_eq!(
            (
                t.job_sessions["h:600"].agent.as_str(),
                t.job_sessions["h:600"].started
            ),
            (b, t0 + chrono::Duration::minutes(2))
        );
        // The host's end (it saw pid 600 alive and newer) hands the session to the newer
        // group record that leads it; the clear leaves the group records alone.
        let mut end = job("host:h", 600, None, Some(600));
        end.actor.id = "host:h".into();
        s.apply(&end);
        assert_eq!(
            (
                s.job_sessions["h:600"].agent.as_str(),
                s.job_sessions["h:600"].started
            ),
            (a, t1)
        );
        assert!(
            s.detached.contains_key("h:600"),
            "the group record is not the session's"
        );
        // No newer group record: the session just ends.
        s.apply(&end);
        assert!(
            s.job_sessions.is_empty(),
            "a's record is no newer than itself"
        );
    }

    /// #455: `agent.up` opens a session (its own event id); `agent.seen` is the heartbeat of one
    /// session, and a heartbeat of an older session changes nothing.
    #[test]
    fn an_agent_seen_of_an_older_session_does_not_change_the_state() {
        let a = "agent:h/s/a".to_string();
        let up = || {
            ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a.clone(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: Some("w:1".into()),
                }),
            )
            .into_event()
        };
        let seen = |session: &str, state| {
            ev(
                ActorKind::Host,
                Known::AgentSeen(AgentSeen {
                    agent: a.clone(),
                    session: session.into(),
                    state,
                }),
            )
            .into_event()
        };
        let (first, second) = (up(), up());
        let mut s = State::fold([&first, &second]);
        // Something a `working` report clears, so a refused one that clears it shows.
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::AgentSignal(AgentSignal {
                    agent: a.clone(),
                    program: "claude".into(),
                    signal: "permission".into(),
                    detail: None,
                }),
            )
            .into_event(),
        );
        assert!(!s.episodes.is_empty());
        assert_eq!(
            s.agents[&a].session, second.id,
            "the latest agent.up opens the session"
        );
        for stale in [first.id.as_str(), "01UNKNOWN"] {
            let mut refused = s.clone();
            refused.apply(&seen(stale, AgentState::Working));
            refused.last = s.last.clone();
            assert_eq!(refused, s, "the heartbeat of session {stale} is refused");
        }
        s.apply(&seen(&second.id, AgentState::Working));
        assert_eq!(
            s.agents[&a].state,
            AgentState::Working,
            "the current one is folded"
        );
        assert!(s.agents[&a].worked.is_some());
        // The same state again keeps the stretch's start.
        let since = s.agents[&a].since;
        let mut again = seen(&second.id, AgentState::Working);
        again.ts = since + chrono::Duration::minutes(5);
        s.apply(&again);
        assert_eq!(s.agents[&a].since, since);
        // A heartbeat never brings an agent in.
        let mut gone = State::default();
        gone.apply(&seen(&second.id, AgentState::Working));
        assert!(gone.agents.is_empty());
    }

    /// #455: hooks of an agent that is not up (a pane-id name after a rename, an old pane) write
    /// nothing into the state.
    #[test]
    fn a_signal_of_an_agent_that_is_not_up_is_dropped() {
        let sig = agent_ev(Known::AgentSignal(AgentSignal {
            agent: "agent:h/s/w:1".into(),
            program: "claude".into(),
            signal: "permission".into(),
            detail: None,
        }))
        .into_event();
        let s = State::fold([&sig]);
        assert!(s.episodes.is_empty());
    }

    #[test]
    fn a_role_is_declared_overwritten_and_removed() {
        let a = "agent:h/s/a".to_string();
        let role = |level: Option<Level>, by| {
            ev(
                by,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: a.clone(),
                    level,
                    lead: Some("agent:h/s/lead".into()),
                    domain: Some("payments".into()),
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        s.apply(&role(Some(Level::DomainLead), ActorKind::Host));
        let r = &s.roles[&a];
        assert_eq!(r.level, Level::DomainLead);
        assert_eq!(r.lead.as_deref(), Some("agent:h/s/lead"));
        assert_eq!(r.by, "host:h");

        s.apply(&role(Some(Level::Implementer), ActorKind::Agent));
        assert_eq!(s.roles[&a].level, Level::Implementer);
        assert_eq!(s.roles[&a].by, "agent:h/s/a");

        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a.clone(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(s.roles.contains_key(&a), "a role survives agent.down");

        s.apply(&role(None, ActorKind::Agent));
        assert!(s.roles.is_empty());
    }

    #[test]
    fn held_rings_count_while_the_text_repeats_and_reset_on_new_text_idle_or_a_state_change() {
        let t0 = Utc::now();
        let a = "agent:h/s/a";
        let mut s = State::default();
        let mut n = 0;
        let mut ev = |s: &mut State, kind: ActorKind, actor: &str, body| {
            n += 1;
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + chrono::Duration::minutes(n);
            s.apply(&e);
        };
        let ring = |kind: &str, text: &str| {
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: kind.into(),
                reference: a.into(),
                text: text.into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let state = |st| {
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: st,
                session: None,
            })
        };
        ev(
            &mut s,
            ActorKind::Agent,
            a,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
            }),
        );
        for want in 1..=3 {
            ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "x"));
            assert_eq!(held(&s, a), Some(("x".to_string(), want)));
        }
        ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "y"));
        assert_eq!(held(&s, a), Some(("y".to_string(), 1)));
        // another ring kind for the same agent leaves the HELD streak alone, IDLE ends it
        ev(&mut s, ActorKind::Host, "host:h", ring("UNMANAGED", "u"));
        assert_eq!(held(&s, a).unwrap().1, 1);
        ev(&mut s, ActorKind::Host, "host:h", ring("IDLE", "i"));
        assert!(held(&s, a).is_none());
        // a same-state report keeps it; a real state change, working and down clear it
        ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "y"));
        ev(&mut s, ActorKind::Agent, a, state(AgentState::Idle));
        assert!(held(&s, a).is_some());
        ev(&mut s, ActorKind::Agent, a, state(AgentState::Blocked));
        assert!(held(&s, a).is_none());
        ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "y"));
        ev(&mut s, ActorKind::Agent, a, state(AgentState::Working));
        assert!(held(&s, a).is_none());
        ev(&mut s, ActorKind::Agent, a, state(AgentState::Idle));
        ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "y"));
        let up = |st| {
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: st,
            })
        };
        ev(&mut s, ActorKind::Agent, a, up(AgentState::Idle));
        assert!(held(&s, a).is_some());
        ev(&mut s, ActorKind::Agent, a, up(AgentState::Blocked));
        assert!(held(&s, a).is_none());
        ev(&mut s, ActorKind::Host, "host:h", ring("HELD", "y"));
        ev(
            &mut s,
            ActorKind::Agent,
            a,
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        );
        assert!(held(&s, a).is_none());
    }

    #[test]
    fn a_report_is_kept_and_an_idle_ring_marked_until_the_agent_works_or_goes_down() {
        let t0 = Utc::now();
        let at = |mins: i64, kind: ActorKind, actor: &str, body| {
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let a = "agent:h/s/a";
        let msg = |kind: &str, reference: &str| {
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: kind.into(),
                reference: reference.into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let state = |st| {
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: st,
                session: None,
            })
        };
        let mut s = State::default();
        s.apply(&at(
            0,
            ActorKind::Agent,
            a,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
            }),
        ));
        s.apply(&at(1, ActorKind::Agent, a, msg("DONE", "r")));
        assert_eq!(s.reports[a].kind, "DONE");
        s.apply(&at(2, ActorKind::Host, "host:h", msg("IDLE", a)));
        s.apply(&at(3, ActorKind::Host, "host:h", msg("UNMANAGED", a)));
        assert!(s.idle[a].ring().at().is_some());
        assert!(s.idle[a].unmanaged.is_some());
        // working clears the idle ring, not the unmanaged one
        s.apply(&at(4, ActorKind::Agent, a, state(AgentState::Working)));
        assert!(s.idle[a].ring().at().is_none());
        assert!(s.idle[a].unmanaged.is_some());
        // but "rung IDLE once" outlives a state change: only `agent.down` ends it
        assert!(s.idle[a].asked_once);
        s.apply(&at(
            5,
            ActorKind::Host,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        ));
        assert!(s.reports.is_empty() && s.idle.is_empty());
    }

    fn held(s: &State, id: &str) -> Option<(String, u32)> {
        match s.idle.get(id)?.ring() {
            crate::idle_state::Ring::Held { text, n, .. } => Some((text.clone(), *n)),
            _ => None,
        }
    }

    #[test]
    fn a_host_ring_is_refused_for_an_agent_down_working_or_in_an_older_stretch() {
        let t0: DateTime<Utc> = "2026-11-22T10:00:00Z".parse().unwrap();
        let min = |m| t0 + chrono::Duration::minutes(m);
        let ev = |s: &mut State, m: i64, kind, re: Option<String>, body: Known| {
            let actor = Actor {
                kind,
                id: "host:h".into(),
            };
            let mut e = Envelope::new(actor, "p", body);
            e.re = re;
            let mut e = e.into_event();
            e.ts = min(m);
            s.apply(&e);
        };
        let a = "agent:h/s/a";
        let ring = |kind: &str| {
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: kind.into(),
                reference: a.into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let st = |state| {
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state,
                session: None,
            })
        };
        let mut s = State::default();
        let host = ActorKind::Host;
        // not up
        ev(&mut s, 0, host, None, ring("IDLE"));
        ev(&mut s, 0, host, None, ring("UNMANAGED"));
        assert!(s.idle.is_empty(), "{:?}", s.idle);
        let up = Known::AgentUp(AgentUp {
            agent: a.into(),
            host: "h".into(),
            kind: None,
            pane: None,
            state: AgentState::Idle,
        });
        ev(&mut s, 1, host, None, up);
        let old = s.agents[a].stretch().to_rfc3339();
        ev(&mut s, 2, host, None, st(AgentState::Working));
        // decided before it worked, folded while it works
        ev(&mut s, 3, host, Some(old.clone()), ring("IDLE"));
        assert!(!s.idle.contains_key(a) || s.idle[a].ring().at().is_none());
        ev(&mut s, 4, host, None, st(AgentState::Idle));
        ev(&mut s, 5, host, Some(old), ring("IDLE"));
        assert!(
            !s.idle.get(a).is_some_and(|e| e.asked_once),
            "older stretch"
        );
        let now = s.agents[a].stretch().to_rfc3339();
        ev(&mut s, 6, host, Some(now), ring("IDLE"));
        assert_eq!(s.idle[a].ring().at(), Some(min(6)));
    }

    #[test]
    fn an_auto_retire_of_an_older_stretch_is_dropped() {
        let t0: DateTime<Utc> = "2026-11-22T10:00:00Z".parse().unwrap();
        let ev = |s: &mut State, m: i64, re: Option<String>, body: Known| {
            let actor = Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            };
            let mut e = Envelope::new(actor, "p", body);
            e.re = re;
            let mut e = e.into_event();
            e.ts = t0 + chrono::Duration::minutes(m);
            s.apply(&e);
        };
        let a = "agent:h/s/a";
        let ask = |rule: Option<&str>| {
            Known::RetireRequested(RetireRequested {
                agent: a.into(),
                host: "h".into(),
                decide: None,
                rule: rule.map(str::to_string),
                replace_lead: None,
            })
        };
        let st = |state| {
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state,
                session: None,
            })
        };
        let rule = Some(crate::idle::AUTO_RETIRE_RULE);
        let mut s = State::default();
        let up = Known::AgentUp(AgentUp {
            agent: a.into(),
            host: "h".into(),
            kind: None,
            pane: None,
            state: AgentState::Idle,
        });
        ev(&mut s, 0, None, up);
        let old = s.agents[a].stretch().to_rfc3339();
        ev(&mut s, 1, None, st(AgentState::Working));
        ev(&mut s, 2, None, st(AgentState::Idle));
        ev(&mut s, 3, Some(old), ask(rule));
        assert!(s.retires.is_empty(), "older stretch");
        let now = s.agents[a].stretch().to_rfc3339();
        ev(&mut s, 4, Some(now.clone()), ask(rule));
        ev(&mut s, 5, Some(now), ask(rule));
        assert_eq!(s.retires.len(), 1, "one open ask");
        ev(&mut s, 6, None, ask(None));
        assert_eq!(s.retires.len(), 2, "a person's ask is not the rule's");
        // an older host names no stretch: its ask stands
        s.retires.clear();
        ev(&mut s, 7, None, ask(rule));
        assert_eq!(s.retires.len(), 1);
    }

    #[test]
    fn a_lead_answer_written_before_the_question_does_not_close_it() {
        let t0: DateTime<Utc> = "2026-11-22T10:00:00Z".parse().unwrap();
        let tell = |s: &mut State, m: i64, from: &str, to: &str, kind: &str| {
            let actor = Actor {
                kind: ActorKind::Agent,
                id: from.into(),
            };
            let body = Known::MsgSent(MsgSent {
                to: to.into(),
                kind: kind.into(),
                reference: "r".into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            });
            let mut e = Envelope::new(actor, "p", body).into_event();
            e.ts = t0 + chrono::Duration::minutes(m);
            s.apply(&e);
        };
        let (a, lead) = ("agent:h/s/a", "agent:h/s/lead");
        let mut s = State::default();
        for id in [a, lead] {
            let actor = Actor {
                kind: ActorKind::Agent,
                id: id.into(),
            };
            let up = Known::AgentUp(AgentUp {
                agent: id.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
            });
            s.apply(&Envelope::new(actor, "p", up).into_event());
        }
        tell(&mut s, 10, a, lead, "QUESTION");
        tell(&mut s, 9, lead, a, "FIX");
        assert!(s.waiting.contains_key(a));
        tell(&mut s, 11, lead, a, "FIX");
        assert!(!s.waiting.contains_key(a));
    }

    #[test]
    fn a_tell_from_anyone_but_a_host_is_remembered() {
        let t0 = Utc::now();
        let at = |mins: i64, actor: &str, body| {
            let mut e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let (a, lead, peer) = ("agent:h/s/a", "agent:h/s/lead", "agent:h/s/peer");
        let tell = |to: &str| {
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: "FIX".into(),
                reference: "r".into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let mut s = State::default();
        for id in [a, lead, peer] {
            s.apply(&at(
                0,
                id,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                }),
            ));
        }
        s.roles.insert(
            a.into(),
            Role {
                model_role: None,
                level: Level::Implementer,
                lead: Some(lead.into()),
                domain: None,
                by: "x".into(),
                since: t0,
            },
        );
        s.apply(&at(1, peer, tell(a)));
        assert_eq!(s.told[a], t0 + chrono::Duration::minutes(1), "a peer too");
        s.apply(&at(2, lead, tell(a)));
        assert_eq!(s.told[a], t0 + chrono::Duration::minutes(2));
        // a broadcast is new work only from its lead
        for (mins, from) in [(7, peer), (8, lead)] {
            let mut e = at(mins, from, tell(a));
            let Body::Known(Known::MsgSent(m)) = &mut e.body else {
                unreachable!()
            };
            m.group = Some("g".into());
            s.apply(&e);
            let want = if from == lead { 8 } else { 2 };
            assert_eq!(s.told[a], t0 + chrono::Duration::minutes(want), "{from}");
        }
        s.apply(&at(2, lead, tell(a)));
        // neither its own tell nor one to an agent that is not up counts
        s.apply(&at(2, a, tell(a)));
        s.apply(&at(2, lead, tell("agent:h/s/ghost")));
        assert_eq!(s.told.len(), 1);
        for kind in [ActorKind::Host, ActorKind::Hub] {
            let mut e = at(9, "host:h", tell(a));
            e.actor.kind = kind;
            s.apply(&e);
        }
        assert_eq!(s.told[a], t0 + chrono::Duration::minutes(2));
        s.apply(&at(
            3,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        ));
        assert!(s.told.is_empty());
    }

    #[test]
    fn a_blocked_or_question_tell_stays_unanswered_until_the_lead_tells_the_agent_or_it_works() {
        let t0 = Utc::now();
        let at = |mins: i64, kind: ActorKind, actor: &str, id: &str, re: Option<&str>, body| {
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            );
            e.id = id.into();
            e.re = re.map(str::to_string);
            let mut e = e.into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let (a, lead) = ("agent:h/s/a", "agent:h/s/lead");
        let msg = |to: &str, kind: &str| {
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: kind.into(),
                reference: "r".into(),
                text: "which way?".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let up = |state| {
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state,
            })
        };
        let min = chrono::Duration::minutes(10);
        let at20 = t0 + chrono::Duration::minutes(20);
        let fresh = || {
            let mut s = State::default();
            s.apply(&at(0, ActorKind::Agent, a, "u", None, up(AgentState::Idle)));
            s.apply(&at(1, ActorKind::Agent, a, "m", None, msg(lead, "BLOCKED")));
            s
        };
        // idle, nobody answered, past the limit: unanswered; before it: not yet
        let s = fresh();
        assert_eq!(s.unanswered("h", at20, min).len(), 1);
        assert!(
            s.unanswered("h", t0 + chrono::Duration::minutes(5), min)
                .is_empty()
        );
        assert!(s.unanswered("other", at20, min).is_empty());
        // an ask from an agent that is not up is not tracked
        let mut s = State::default();
        s.apply(&at(1, ActorKind::Agent, a, "m", None, msg(lead, "BLOCKED")));
        assert!(s.waiting.is_empty());
        // a status kind is no ask
        let mut s = State::default();
        s.apply(&at(0, ActorKind::Agent, a, "u", None, up(AgentState::Idle)));
        s.apply(&at(1, ActorKind::Agent, a, "m", None, msg(lead, "DONE")));
        assert!(s.unanswered("h", at20, min).is_empty());
        // the lead tells the agent anything: answered
        let mut s = fresh();
        s.apply(&at(2, ActorKind::Agent, lead, "r", None, msg(a, "ANSWER")));
        assert!(s.unanswered("h", at20, min).is_empty());
        // somebody else telling it is no answer
        let mut s = fresh();
        s.apply(&at(
            2,
            ActorKind::Agent,
            "agent:h/s/z",
            "r",
            None,
            msg(a, "HI"),
        ));
        assert_eq!(s.unanswered("h", at20, min).len(), 1);
        // the agent resumes working: answered
        let mut s = fresh();
        s.apply(&at(
            2,
            ActorKind::Host,
            "host:h",
            "w",
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: None,
            }),
        ));
        assert!(s.unanswered("h", at20, min).is_empty());
        // the host's STILL-WAITING (re = the ask) is rung once
        let mut s = fresh();
        s.apply(&at(
            12,
            ActorKind::Host,
            "host:h",
            "sw",
            Some("m"),
            msg(lead, STILL_WAITING),
        ));
        assert!(s.unanswered("h", at20, min).is_empty());
        // a role-addressed ask is answered by whoever holds the role
        let mut s = State::default();
        s.apply(&at(0, ActorKind::Agent, a, "u", None, up(AgentState::Idle)));
        s.apply(&at(
            1,
            ActorKind::Agent,
            a,
            "m",
            None,
            msg(COORDINATOR, "QUESTION"),
        ));
        assert_eq!(s.unanswered("h", at20, min).len(), 1);
    }

    #[test]
    fn a_tell_goes_sent_then_delivered_then_read_and_only_its_recipient_reads_it() {
        let t0 = Utc::now();
        let at = |mins, actor: &str, re: Option<&str>, body| {
            let kind = if actor.starts_with("host:") {
                ActorKind::Host
            } else {
                ActorKind::Agent
            };
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            );
            e.id = format!("e{mins}");
            e.re = re.map(str::to_string);
            let mut e = e.into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let to = "agent:h/s/b";
        let sent = Known::MsgSent(MsgSent {
            to: to.into(),
            kind: "ASK".into(),
            reference: "r".into(),
            text: "t".into(),
            closes: Vec::new(),
            group: None,
        });
        let delivered = || {
            Known::MsgDelivered(MsgDelivered {
                to: to.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            })
        };
        let mut s = State::default();
        s.apply(&at(0, "agent:h/s/a", None, sent));
        assert_eq!(s.mail_status("e0"), Some(MailStatus::Sent));
        s.apply(&at(1, "host:h", Some("e0"), delivered()));
        assert!(
            s.msgs().is_empty(),
            "delivered: no longer waiting for a ring"
        );
        assert_eq!(s.mail_status("e0"), Some(MailStatus::Delivered));
        assert_eq!(
            s.unread_for(to, t0 + chrono::Duration::minutes(9)).len(),
            1,
            "delivered and unread: still in the inbox"
        );
        assert!(s.unread_for("agent:h/s/a", t0).is_empty());
        assert_eq!(s.outbox("agent:h/s/a")[0].3, MailStatus::Delivered);
        let u = &s.unread()["e0"];
        assert_eq!(
            (u.rings, u.delivered, u.msg.since),
            (1, t0 + chrono::Duration::minutes(1), t0)
        );
        // A retransmit: delivered again, the ring counted, the clock restarted.
        s.apply(&at(6, "host:h", Some("e0"), delivered()));
        assert_eq!(s.unread()["e0"].rings, 2);
        assert_eq!(
            s.unread()["e0"].delivered,
            t0 + chrono::Duration::minutes(6)
        );
        // Someone else's ack is not an ack.
        s.apply(&at(
            7,
            "agent:h/s/c",
            Some("e0"),
            Known::MsgRead(MsgRead {}),
        ));
        assert_eq!(s.mail_status("e0"), Some(MailStatus::Delivered));
        s.apply(&at(8, to, Some("e0"), Known::MsgRead(MsgRead {})));
        assert!(s.unread().is_empty());
        assert_eq!(s.mail_status("e0"), Some(MailStatus::Read));
        assert_eq!(
            s.mail["e0"].ended(),
            Some(t0 + chrono::Duration::minutes(8))
        );
        assert!(
            s.unread_for(to, t0 + chrono::Duration::minutes(9))
                .is_empty()
        );
        assert_eq!(s.outbox("agent:h/s/a")[0].3, MailStatus::Read);
        // An expired tell is never shown, even before its host closes it.
        s.apply(&at(
            10,
            "agent:h/s/a",
            None,
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: "FYI".into(),
                reference: "r".into(),
                text: "old".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert_eq!(s.unread_for(to, t0 + chrono::Duration::hours(23)).len(), 1);
        assert!(
            s.unread_for(to, t0 + chrono::Duration::hours(25))
                .is_empty()
        );
        // Read is kept 24 h, then pruned by a later event.
        s.apply(&at(
            8 + 24 * 60 + 1,
            "agent:h/s/a",
            None,
            Known::MsgSent(MsgSent {
                to: "agent:h/s/c".into(),
                kind: "FYI".into(),
                reference: "r".into(),
                text: "later".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert_eq!(s.mail_status("e0"), None);
    }

    #[test]
    fn a_tell_pulled_before_its_ring_is_never_rung_and_a_dropped_report_is_not_unread() {
        let t0 = Utc::now();
        let at = |mins, actor: &str, re: Option<&str>, body| {
            let kind = if actor.starts_with("host:") {
                ActorKind::Host
            } else {
                ActorKind::Agent
            };
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            );
            e.id = format!("e{mins}");
            e.re = re.map(str::to_string);
            let mut e = e.into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let sent = |to: &str| {
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: "DONE".into(),
                reference: "r".into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let mut s = State::default();
        s.apply(&at(0, "agent:h/s/a", None, sent("agent:h/s/b")));
        s.apply(&at(
            1,
            "agent:h/s/b",
            Some("e0"),
            Known::MsgRead(MsgRead {}),
        ));
        assert!(s.msgs().is_empty() && s.unread().is_empty());
        assert_eq!(s.mail_status("e0"), Some(MailStatus::Read));
        // A stale report closed unrung (`attempts: 0`) was never shown: it is not unread.
        s.apply(&at(2, "agent:h/s/a", None, sent("agent:h/s/b")));
        s.apply(&at(
            3,
            "host:h",
            Some("e2"),
            Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/b".into(),
                observed: AgentState::Idle,
                rung: None,
                attempts: Some(0),
                ack: false,
                session: None,
            }),
        ));
        assert!(s.unread().is_empty());
        assert_eq!(s.mail_status("e2"), Some(MailStatus::Dropped));
        // A ring older than the ack (no `ack`): delivered for good, never unread, never rung again.
        s.apply(&at(4, "agent:h/s/a", None, sent("agent:h/s/b")));
        s.apply(&at(
            5,
            "host:h",
            Some("e4"),
            Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/b".into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: false,
                session: None,
            }),
        ));
        assert!(s.msgs().is_empty() && s.unread().is_empty());
    }

    #[test]
    fn expired_and_orphaned_tells_go_to_the_coordinator_from_the_recipients_host_once() {
        let now = Utc::now();
        let mut s = State::default();
        let msg = |to: &str, kind: &str, mins: i64| Msg {
            from: "agent:h/s/lead".into(),
            to: to.into(),
            kind: kind.into(),
            reference: "x#1".into(),
            text: "which?".into(),
            since: now - chrono::Duration::minutes(mins),
        };
        let up = |s: &mut State, id: &str| {
            s.agents.insert(
                id.into(),
                serde_json::from_value(serde_json::json!({
                    "host": agent_host(id), "state": "idle", "since": now
                }))
                .unwrap(),
            );
        };
        up(&mut s, "agent:h/s/a");
        up(&mut s, "agent:k/s/far");
        s.mail.insert(
            "fresh".into(),
            crate::tell::Mail::sent(msg("agent:h/s/a", "ASK", 60)),
        );
        s.mail.insert(
            "old".into(),
            crate::tell::Mail::sent(msg("agent:h/s/a", "ASK", 25 * 60)),
        );
        s.mail.insert(
            "unread-old".into(),
            crate::tell::Mail::delivered(
                msg("agent:h/s/a", "FYI", 25 * 60),
                now - chrono::Duration::hours(24),
                6,
            ),
        );
        // Down 11 min: its tells go. Down 2 min (a listing flap) with a 30 min old tell: it waits.
        s.agents
            .insert_away("agent:h/s/gone".into(), now - chrono::Duration::minutes(11));
        s.agents
            .insert_away("agent:h/s/flap".into(), now - chrono::Duration::minutes(2));
        s.mail.insert(
            "gone".into(),
            crate::tell::Mail::sent(msg("agent:h/s/gone", "ASK", 12)),
        );
        s.mail.insert(
            "flap".into(),
            crate::tell::Mail::sent(msg("agent:h/s/flap", "ASK", 30)),
        );
        s.mail.insert(
            "never-seen".into(),
            crate::tell::Mail::sent(msg("agent:h/s/nobody", "ASK", 30)),
        );
        s.mail.insert(
            "elsewhere".into(),
            crate::tell::Mail::sent(msg("agent:k/s/far", "ASK", 25 * 60)),
        );
        s.mail.insert(
            "dl".into(),
            crate::tell::Mail::sent(msg(COORDINATOR, DEADLETTER, 50 * 60)),
        );
        let got = s.dead_letters("h", now);
        let ids: Vec<&str> = got.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, vec!["gone", "old", "unread-old"], "{got:?}");
        let (_, dl) = &got[1];
        assert_eq!(
            (dl.to.as_str(), dl.kind.as_str()),
            (COORDINATOR, DEADLETTER)
        );
        assert_eq!(dl.reference, "x#1");
        assert!(
            dl.text.starts_with(
                "[expired, queued 25h00m ago from agent:h/s/lead to agent:h/s/a, sent "
            ) && dl.text.ends_with("] which?"),
            "{}",
            dl.text
        );
        assert!(got[0].1.text.starts_with("[recipient gone, "));
        assert_eq!(s.dead_letters("k", now).len(), 1, "the far host's own");
        // The coordinator's host also hands over expired tells, for a recipient's host that is gone:
        // the same events, by the same ids.
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: "agent:k/s/far".into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
            .into_event(),
        );
        let ids: Vec<String> = s
            .dead_letters("k", now)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(
            ids,
            vec!["elsewhere", "old", "unread-old"],
            "never a gone one"
        );

        // The host's dead letter closes the original in the same event; an agent's does not.
        let dead = |actor: ActorKind, re: &str| {
            let mut e = ev(actor, Known::MsgSent(got[1].1.clone()))
                .re(re)
                .into_event();
            e.ts = now;
            e
        };
        s.apply(&dead(ActorKind::Agent, "old"));
        assert!(s.msgs().contains_key("old"));
        s.apply(&dead(ActorKind::Host, "old"));
        s.apply(&dead(ActorKind::Host, "unread-old"));
        assert!(!s.msgs().contains_key("old") && s.unread().is_empty());
        let ids: Vec<String> = s
            .dead_letters("h", now)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(ids, vec!["gone".to_string()], "each goes once");
        // A second hand-over of a tell already closed (a lagging view) adds nothing.
        let n = s.msgs().len();
        s.apply(&dead(ActorKind::Host, "old"));
        assert_eq!(s.msgs().len(), n);
    }

    #[test]
    fn informational_tells_never_go_back_unread_while_a_task_does() {
        let now = Utc::now();
        let (worker, lead) = ("agent:h/s/worker", "agent:h/s/lead");
        let up = |agent: &str, state: AgentState| {
            let mut e = ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: agent.into(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state,
                }),
            )
            .into_event();
            e.ts = now - chrono::Duration::minutes(30);
            e
        };
        let tell = |kind: &str| {
            let mut e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: lead.into(),
                },
                "p",
                Known::MsgSent(MsgSent {
                    to: worker.into(),
                    kind: kind.into(),
                    reference: "x#1".into(),
                    text: "nothing to do".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event();
            e.ts = now - chrono::Duration::minutes(11);
            e
        };
        for kind in ["ACK", "INFO", "FYI"] {
            let events = [
                up(worker, AgentState::Idle),
                up(lead, AgentState::Idle),
                role("agent:h/s/root", Level::RootCoordinator),
                role_led(lead, Level::DomainLead, Some("agent:h/s/root")),
                tell(kind),
            ];
            let s = State::fold(&events);
            assert!(s.escalations("h", now).is_empty(), "{kind}");
        }

        let events = [
            up(worker, AgentState::Idle),
            up(lead, AgentState::Idle),
            role("agent:h/s/root", Level::RootCoordinator),
            role_led(lead, Level::DomainLead, Some("agent:h/s/root")),
            tell("TASK"),
        ];
        let mut s = State::fold(&events);
        // Delivered 11 min ago, still unread.
        for (id, msg) in std::mem::take(&mut s.mail) {
            let delivered = now - chrono::Duration::minutes(11);
            s.mail
                .insert(id, crate::tell::Mail::delivered(msg.msg, delivered, 1));
        }
        assert_eq!(s.escalations("h", now).len(), 1, "TASK");
    }

    #[test]
    fn unheeded_is_the_oldest_tell_rung_again_and_unread_past_the_stall() {
        let now = Utc::now();
        let min = chrono::Duration::minutes(15);
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            serde_json::from_value(serde_json::json!({
                "host": "h", "state": "done", "since": now
            }))
            .unwrap(),
        );
        let put = |s: &mut State, id: &str, from: &str, kind: &str, mins: i64, rings: u32| {
            s.mail.insert(
                id.into(),
                crate::tell::Mail::delivered(
                    Msg {
                        from: from.into(),
                        to: "agent:h/s/a".into(),
                        kind: kind.into(),
                        reference: "x#1".into(),
                        text: "t".into(),
                        since: now - chrono::Duration::minutes(mins),
                    },
                    now,
                    rings,
                ),
            );
        };
        // Rung once (no retransmit wait yet), too fresh, a status report, an FYI, its own: none.
        put(&mut s, "once", "agent:h/s/lead", "ASK", 40, 1);
        put(&mut s, "fresh", "agent:h/s/lead", "ASK", 10, 3);
        put(&mut s, "fix", "agent:h/s/lead", "FIX", 40, 3);
        put(&mut s, "fyi", "agent:h/s/lead", "FYI", 40, 3);
        put(&mut s, "own", "agent:h/s/a", "NOTE", 40, 3);
        assert!(s.unheeded("agent:h/s/a", now, min).is_none());
        put(&mut s, "go", "agent:h/s/lead", "GO", 20, 2);
        put(&mut s, "ask", "agent:h/s/lead", "ASK", 30, 4);
        let m = s.unheeded("agent:h/s/a", now, min).expect("unheeded");
        assert_eq!(m.kind, "ASK");
        assert!(s.unheeded("agent:h/s/other", now, min).is_none());
    }

    fn esc_state(state: &str, since_mins: i64, now: DateTime<Utc>) -> State {
        let mut s = State::default();
        for (id, st, since) in [
            (
                "agent:h/s/a",
                state,
                now - chrono::Duration::minutes(since_mins),
            ),
            ("agent:h/s/lead", "idle", now),
        ] {
            s.agents.insert(
                id.into(),
                serde_json::from_value(serde_json::json!({
                    "host": "h", "state": st, "since": since
                }))
                .unwrap(),
            );
        }
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        s.apply(&role_led(
            "agent:h/s/lead",
            Level::DomainLead,
            Some("agent:h/s/root"),
        ));
        s
    }

    fn esc_tell(s: &mut State, id: &str, now: DateTime<Utc>) {
        esc_tell_delivered(s, id, now, 11);
    }

    /// An 11 min old tell, delivered `mins` ago and unread.
    fn esc_tell_delivered(s: &mut State, id: &str, now: DateTime<Utc>, mins: i64) {
        let msg = Msg {
            from: "agent:h/s/lead".into(),
            to: "agent:h/s/a".into(),
            kind: "ASK".into(),
            reference: format!("x#{id}"),
            text: "go".into(),
            since: now - chrono::Duration::minutes(11),
        };
        let at = now - chrono::Duration::minutes(mins);
        s.mail
            .insert(id.into(), crate::tell::Mail::delivered(msg, at, 1));
    }

    #[test]
    fn a_recipient_working_30_min_is_not_bounced_but_one_working_over_an_hour_is() {
        let now = Utc::now();
        let mut s = esc_state("working", 30, now);
        esc_tell(&mut s, "t", now);
        assert!(s.escalations("h", now).is_empty());
        let mut s = esc_state("working", 61, now);
        esc_tell(&mut s, "t", now);
        let got = s.escalations("h", now);
        assert_eq!(got.len(), 1);
        assert!(
            got[0].1.text.contains("no turn boundary for 1h01m"),
            "{}",
            got[0].1.text
        );
    }

    #[test]
    fn the_letter_names_why_and_the_hung_boundary_is_60_min() {
        let now = Utc::now();
        for (state, mins, want) in [
            ("idle", 10, Some("is idle")),
            ("done", 10, Some("is idle")),
            ("blocked", 10, Some("is blocked")),
            ("unknown", 0, None),
            ("working", 59, None),
            ("working", 60, Some("no turn boundary for 1h00m")),
        ] {
            let mut s = esc_state(state, mins, now);
            esc_tell(&mut s, "t", now);
            let got = s.escalations("h", now);
            match want {
                None => assert!(got.is_empty(), "{state} {mins}"),
                Some(w) => assert!(got[0].1.text.contains(w), "{state}: {}", got[0].1.text),
            }
        }
    }

    #[test]
    fn an_agent_that_just_went_idle_gets_ten_minutes_from_the_delivery_and_a_later_tell_goes_alone()
    {
        let now = Utc::now();
        let mut s = esc_state("idle", 0, now);
        esc_tell_delivered(&mut s, "t", now, 0);
        assert!(s.escalations("h", now).is_empty(), "just delivered");
        // A tell never delivered to an idle agent is still to be rung, not bounced.
        let mut s = esc_state("idle", 30, now);
        esc_tell(&mut s, "t", now);
        let msg = s.mail["t"].msg.clone();
        s.mail.insert("t".into(), crate::tell::Mail::sent(msg));
        assert!(s.escalations("h", now).is_empty(), "never delivered");
        // Blocked: the dialog keeps the ring out, so it bounces 10 min after the later of the
        // send and the block.
        for (mins, n) in [(10, 1), (2, 0)] {
            let mut s = esc_state("blocked", mins, now);
            esc_tell(&mut s, "t", now);
            let msg = s.mail["t"].msg.clone();
            s.mail.insert("t".into(), crate::tell::Mail::sent(msg));
            let got = s.escalations("h", now);
            assert_eq!(got.len(), n, "blocked {mins} min");
            if n == 1 {
                assert!(got[0].1.text.contains("is blocked (ring not delivered)"));
            }
        }
        let mut s = esc_state("blocked", 0, now);
        esc_tell(&mut s, "t", now);
        s.mail
            .retain(|_, m| !matches!(m.state(), crate::tell::MailState::Delivered { .. }));
        s.mail.insert(
            "u".into(),
            crate::tell::Mail::sent(Msg {
                from: "agent:h/s/lead".into(),
                to: "agent:h/s/a".into(),
                kind: "ASK".into(),
                reference: "x#u".into(),
                text: "go".into(),
                since: now - chrono::Duration::minutes(30),
            }),
        );
        assert!(s.escalations("h", now).is_empty(), "never delivered");
        let mut s = esc_state("idle", 0, now);
        esc_tell_delivered(&mut s, "t", now, 10);
        let got = s.escalations("h", now);
        assert_eq!(got.len(), 1);
        s.apply(
            &ev(ActorKind::Host, Known::MsgSent(got[0].1.clone()))
                .re("t")
                .into_event(),
        );
        // A later tell, delivered 10 min ago, bounces once on its own.
        esc_tell_delivered(&mut s, "u", now, 10);
        let got = s.escalations("h", now);
        assert_eq!(got.len(), 1);
        assert!(got[0].1.closes.is_empty() && got[0].1.text.contains("x#u"));
        s.apply(
            &ev(ActorKind::Host, Known::MsgSent(got[0].1.clone()))
                .re("u")
                .into_event(),
        );
        assert!(s.escalations("h", now).is_empty());
    }

    #[test]
    fn two_senders_get_their_own_letters_and_a_read_tell_does_not_hide_the_rest() {
        let now = Utc::now();
        let mut s = esc_state("idle", 30, now);
        esc_tell(&mut s, "a", now);
        esc_tell(&mut s, "b", now);
        let mut other = s.mail["a"].clone();
        other.msg.from = "agent:h/s/root".into();
        s.agents
            .insert("agent:h/s/root".into(), s.agents["agent:h/s/lead"].clone());
        s.mail.insert("c".into(), other);
        let got = s.escalations("h", now);
        let mut to: Vec<&str> = got.iter().map(|(_, l)| l.to.as_str()).collect();
        to.sort();
        assert_eq!(to, ["agent:h/s/lead", "agent:h/s/root"]);
        // The lead's letter names a and b; `a` is read before the host's letter folds.
        let (id, l) = got.iter().find(|(_, l)| l.to == "agent:h/s/lead").unwrap();
        s.mail.remove(id);
        s.apply(
            &ev(ActorKind::Host, Known::MsgSent(l.clone()))
                .re(id)
                .into_event(),
        );
        assert_eq!(s.escalated.len(), 1, "only the still-queued one is marked");
        // An agent's UNREAD marks nothing.
        let n = s.escalated.len();
        s.apply(
            &ev(ActorKind::Agent, Known::MsgSent(l.clone()))
                .re("b")
                .into_event(),
        );
        assert_eq!(s.escalated.len(), n);
        // A second letter for tells already handed back is dropped.
        let before = s.unread().len();
        s.apply(
            &ev(ActorKind::Host, Known::MsgSent(l.clone()))
                .re(id)
                .into_event(),
        );
        assert_eq!(s.unread().len(), before);
    }

    #[test]
    fn three_unread_tells_to_one_recipient_are_one_letter_naming_all_three() {
        let now = Utc::now();
        let mut s = esc_state("idle", 30, now);
        for id in ["a", "b", "c"] {
            esc_tell(&mut s, id, now);
        }
        let got = s.escalations("h", now);
        assert_eq!(got.len(), 1);
        let (_, l) = &got[0];
        assert_eq!(l.closes.len(), 2);
        assert!(
            ["x#a", "x#b", "x#c"].iter().all(|r| l.text.contains(r)),
            "{}",
            l.text
        );
        s.apply(
            &ev(ActorKind::Host, Known::MsgSent(l.clone()))
                .re(&got[0].0)
                .into_event(),
        );
        assert!(s.escalations("h", now).is_empty(), "all three marked");
    }

    #[test]
    fn a_tell_an_idle_agent_leaves_unread_goes_back_to_its_sender_once_and_stays_queued() {
        let now = Utc::now();
        let mut s = State::default();
        let msg = |from: &str, kind: &str, mins: i64| Msg {
            from: from.into(),
            to: "agent:h/s/a".into(),
            kind: kind.into(),
            reference: "x#1".into(),
            text: "stop and rebase".into(),
            since: now - chrono::Duration::minutes(mins),
        };
        let up = |s: &mut State, id: &str, state: &str| {
            s.agents.insert(
                id.into(),
                serde_json::from_value(serde_json::json!({
                    "host": agent_host(id), "state": state, "since": now
                }))
                .unwrap(),
            );
        };
        up(&mut s, "agent:h/s/a", "idle");
        up(&mut s, "agent:h/s/lead", "idle");
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        s.apply(&role_led(
            "agent:h/s/lead",
            Level::DomainLead,
            Some("agent:h/s/root"),
        ));
        s.mail.insert(
            "old".into(),
            crate::tell::Mail::sent(msg("agent:h/s/lead", "ASK", 11)),
        );
        s.mail.insert(
            "young".into(),
            crate::tell::Mail::sent(msg("agent:h/s/lead", "ASK", 9)),
        );
        // Nobody to tell: a sender that is not up, or one that is up but unmanaged (no spawn
        // record, no role): the fleet never rings it on its own.
        s.mail.insert(
            "orphan".into(),
            crate::tell::Mail::sent(msg("agent:h/s/gone", "ASK", 30)),
        );
        up(&mut s, "agent:h/s/stray", "idle");
        s.mail.insert(
            "stray".into(),
            crate::tell::Mail::sent(msg("agent:h/s/stray", "ASK", 30)),
        );
        // Nothing for the sender to act on: a status report, or the fleet's own letters.
        s.mail.insert(
            "report".into(),
            crate::tell::Mail::sent(msg("agent:h/s/lead", "DONE", 30)),
        );
        s.mail.insert(
            "dl".into(),
            crate::tell::Mail::sent(msg("agent:h/s/lead", DEADLETTER, 30)),
        );
        s.mail.insert(
            "rung".into(),
            crate::tell::Mail::delivered(
                Msg {
                    to: "agent:h/s/b".into(),
                    ..msg("agent:h/s/lead", "TASK", 20)
                },
                now - chrono::Duration::minutes(15),
                2,
            ),
        );
        up(&mut s, "agent:h/s/b", "idle");
        // All delivered 11 min ago and unread: the recipient had its 10 min.
        for (id, msg) in std::mem::take(&mut s.mail) {
            let delivered = now - chrono::Duration::minutes(11);
            s.mail
                .insert(id, crate::tell::Mail::delivered(msg.msg, delivered, 1));
        }
        let got = s.escalations("h", now);
        let ids: Vec<&str> = got.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, vec!["old", "rung"], "{got:?}");
        let (_, back) = &got[0];
        assert_eq!(
            (
                back.to.as_str(),
                back.kind.as_str(),
                back.reference.as_str()
            ),
            ("agent:h/s/lead", UNREAD, "x#1")
        );
        assert!(
            back.text
                .starts_with("[unread 0h11m: agent:h/s/a is idle and has not read it")
                && back.text.ends_with("] ASK x#1: stop and rebase"),
            "{}",
            back.text
        );
        assert!(
            s.escalations("k", now).is_empty(),
            "only the recipient's host"
        );
        // #460: stopped on its account, the agent cannot read until a human logs in.
        let mut stopped = s.clone();
        stopped.episodes.insert(
            "agent:h/s/a".into(),
            signalled("account", None, "claude", now).unwrap(),
        );
        let ids: Vec<String> = stopped
            .escalations("h", now)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(ids, ["rung"], "only b's tell goes back");
        // Mid-turn, the agent cannot read: no escalation.
        up(&mut s, "agent:h/s/a", "working");
        up(&mut s, "agent:h/s/b", "working");
        assert!(s.escalations("h", now).is_empty());
        up(&mut s, "agent:h/s/a", "blocked");
        up(&mut s, "agent:h/s/b", "blocked");

        // The host's letter marks the tell, which stays queued; an agent's does not.
        let letter = |actor: ActorKind, re: &str| {
            ev(actor, Known::MsgSent(got[0].1.clone()))
                .re(re)
                .into_event()
        };
        s.apply(&letter(ActorKind::Agent, "old"));
        assert_eq!(s.escalations("h", now).len(), 2);
        s.apply(&letter(ActorKind::Host, "old"));
        s.apply(&letter(ActorKind::Host, "rung"));
        assert!(s.escalations("h", now).is_empty(), "each goes back once");
        assert!(s.unread().contains_key("old") && s.unread().contains_key("rung"));
        // Read: the mark goes with the tell, and a letter for it (a lagging view) adds nothing.
        s.apply(
            &ev(ActorKind::Agent, Known::MsgRead(MsgRead {}))
                .re("old")
                .into_event(),
        );
        assert!(!s.escalated.contains("old"), "pruned with its tell");
        let n = s.msgs().len();
        s.apply(&letter(ActorKind::Host, "old"));
        assert_eq!(s.msgs().len(), n);
    }

    #[test]
    fn stale_reports_go_to_the_coordinator_as_one_digest_that_closes_them_all() {
        let now = Utc::now();
        let mut s = State::default();
        let msg = |kind: &str, hours: i64, text: &str| Msg {
            from: "agent:h/s/o-1".into(),
            to: "agent:h/s/lead".into(),
            kind: kind.into(),
            reference: "r#1".into(),
            text: text.into(),
            since: now - chrono::Duration::hours(hours),
        };
        s.mail.insert(
            "01B".into(),
            crate::tell::Mail::sent(msg("MERGED", 7, "merged abc")),
        );
        s.mail.insert(
            "01A".into(),
            crate::tell::Mail::sent(msg("DONE", 30, "done")),
        );
        s.mail.insert(
            "01C".into(),
            crate::tell::Mail::sent(msg("MERGED", 5, "fresh")),
        );
        s.mail.insert(
            "01D".into(),
            crate::tell::Mail::sent(msg("ASK", 7, "a question")),
        );
        s.mail.insert(
            "01E".into(),
            crate::tell::Mail::sent(msg("SLOW", 30, "open too long")),
        );
        let (ids, d) = s.report_digest("h", now).unwrap();
        assert_eq!(ids, vec!["01A", "01B"], "oldest first, reports only");
        assert_eq!((d.to.as_str(), d.kind.as_str()), (COORDINATOR, DEADLETTER));
        let lines: Vec<&str> = d.text.lines().collect();
        assert_eq!(lines[0], "2 status reports unread over 6 h:");
        assert_eq!(lines[1], "- 30h00m ago o-1 → lead DONE r#1: done");
        assert_eq!(lines.len(), 3);
        assert!(s.report_digest("k", now).is_none(), "another host's");
        let dl: Vec<String> = s
            .dead_letters("h", now)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert!(
            !dl.contains(&"01A".to_string()),
            "an expired report goes in the digest only"
        );
        assert!(
            dl.contains(&"01E".to_string()),
            "SLOW is not a status report: it dead-letters, never digests"
        );
        let e = ev(ActorKind::Host, Known::MsgSent(d)).into_event();
        s.apply(&e);
        assert!(!s.msgs().contains_key("01A") && !s.msgs().contains_key("01B"));
        assert!(s.msgs().contains_key("01C") && s.msgs().contains_key("01D"));
        assert!(s.report_digest("h", now).is_none(), "handed over once");
    }

    fn digesting_state(now: DateTime<Utc>, state: &str) -> State {
        let mut s = State::default();
        let root = "agent:h/s/root";
        s.agents.insert(
            root.into(),
            serde_json::from_value(serde_json::json!({
                "host": "h", "state": state, "since": now
            }))
            .unwrap(),
        );
        s.roles.insert(
            root.into(),
            Role {
                model_role: None,
                level: Level::RootCoordinator,
                lead: None,
                domain: None,
                by: root.into(),
                since: now,
            },
        );
        s
    }

    fn relay(id: &str, from: &str, kind: &str, text: &str, since: DateTime<Utc>) -> (String, Msg) {
        (
            id.into(),
            Msg {
                from: from.into(),
                to: COORDINATOR.into(),
                kind: kind.into(),
                reference: "owner/repo#1".into(),
                text: text.into(),
                since,
            },
        )
    }

    #[test]
    fn relayed_tells_to_a_busy_coordinator_batch_into_one_digest() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        for (id, secs, text) in [
            ("z-last", 20, "fifth"),
            ("a-first", 100, "first"),
            ("m-third", 60, "third"),
            ("b-second", 80, "second"),
            ("y-fourth", 40, "fourth"),
        ] {
            let (id, m) = relay(
                id,
                "agent:h/s/worker",
                "INFO",
                text,
                now - chrono::Duration::seconds(secs),
            );
            s.mail.insert(id, crate::tell::Mail::sent(m));
        }
        let window = chrono::Duration::seconds(120);
        let plan = s.tell_digest("h", now, window);
        assert_eq!(plan.held.len(), 5);
        assert!(plan.digest.is_none(), "inside the window");

        let remote = s.tell_digest("elsewhere", now + chrono::Duration::seconds(21), window);
        assert!(
            remote.held.is_empty(),
            "only the coordinator's host digests"
        );
        let plan = s.tell_digest("h", now + chrono::Duration::seconds(21), window);
        let (ids, digest) = plan.digest.expect("oldest crossed the window");
        assert_eq!(
            ids,
            vec!["a-first", "b-second", "m-third", "y-fourth", "z-last"]
        );
        assert_eq!(digest.to, COORDINATOR);
        assert_eq!(digest.kind, TELL_DIGEST);
        assert_eq!(digest.reference, "digest");
        assert_eq!(digest.closes, ids);
        let lines: Vec<&str> = digest.text.lines().collect();
        assert_eq!(lines[0], "5 relayed tells:");
        assert_eq!(
            lines[1],
            "- agent:h/s/worker INFO owner/repo#1: first (event a-first)"
        );
        assert!(lines[5].ends_with("fifth (event z-last)"), "{lines:?}");
    }

    #[test]
    fn an_urgent_relay_flushes_the_digest_inside_the_window() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        for (id, kind, secs) in [("i1", "INFO", 30), ("r1", "READY", 10)] {
            let (id, m) = relay(
                id,
                "agent:h/s/worker",
                kind,
                "ready for review",
                now - chrono::Duration::seconds(secs),
            );
            s.mail.insert(id, crate::tell::Mail::sent(m));
        }
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        let (ids, _) = plan.digest.expect("READY flushes now");
        assert_eq!(ids, vec!["i1", "r1"]);
    }

    #[test]
    fn a_relayed_tell_already_unread_joins_the_digest_instead_of_ringing_again() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        let (id, m) = relay(
            "u1",
            "agent:h/s/worker",
            "INFO",
            "already rung once",
            now - chrono::Duration::minutes(3),
        );
        s.mail.insert(
            id,
            crate::tell::Mail::delivered(m, now - chrono::Duration::minutes(2), 1),
        );
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        let (ids, _) = plan.digest.expect("the unread relay batches");
        assert_eq!(ids, vec!["u1"]);
    }

    #[test]
    fn digesting_never_holds_a_human_a_forced_report_or_a_standing_leads_ask_or_bug() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        let lead = "agent:h/s/lead";
        s.roles.insert(
            lead.into(),
            Role {
                model_role: None,
                level: Level::DomainLead,
                lead: Some("agent:h/s/root".into()),
                domain: None,
                by: lead.into(),
                since: now,
            },
        );
        for (id, from, kind, text) in [
            ("human", "human:board", "ANSWER", "picked"),
            (
                "forced",
                "agent:h/s/worker",
                "DONE",
                "done [forced past 1 unread tell: ASK r from lead]",
            ),
            ("ask", lead, "ASK", "please confirm"),
            ("bug", lead, "BUG", "this is wrong"),
        ] {
            let (id, m) = relay(id, from, kind, text, now - chrono::Duration::minutes(3));
            s.mail.insert(id, crate::tell::Mail::sent(m));
        }
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        assert!(plan.held.is_empty(), "{plan:?}");
        assert!(plan.digest.is_none());
    }

    /// #414: the host's own ROTATE nudge is no relay. Digested, it lived under the digest's
    /// id, and the rotating session's ack of the nudge missed it.
    #[test]
    fn the_hosts_rotate_nudge_never_joins_a_digest() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        let root = s.coordinator().unwrap().to_string();
        let (id, mut m) = relay(
            "rot",
            "host:h",
            crate::rotate::NUDGE_KIND,
            "rotate",
            now - chrono::Duration::minutes(3),
        );
        m.to = root;
        s.mail.insert(id, crate::tell::Mail::sent(m));
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        assert!(plan.held.is_empty(), "{plan:?}");
        assert!(plan.digest.is_none());
    }

    /// The scheduler's wake is itself the wake: folded into a digest it lived under the
    /// digest's id, and the next tick no longer saw it as pending.
    #[test]
    fn a_tick_wake_never_joins_a_digest() {
        let now = Utc::now();
        let mut s = digesting_state(now, "working");
        for (id, kind, secs) in [
            ("done", "DONE", 4),
            ("tick", crate::tick::TICK_KIND, 3),
            ("ready", "READY", 2),
        ] {
            let from = if id == "tick" {
                "host:h"
            } else {
                "agent:h/s/worker"
            };
            let (id, m) = relay(
                id,
                from,
                kind,
                "state changed",
                now - chrono::Duration::minutes(secs),
            );
            s.mail.insert(id, crate::tell::Mail::sent(m));
        }
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        assert!(!plan.held.contains("tick"), "{plan:?}");
        let (ids, _) = plan.digest.expect("READY flushes the digest now");
        assert_eq!(ids, vec!["done", "ready"]);
    }

    #[test]
    fn a_lone_calm_relay_to_an_idle_coordinator_waits_out_the_window() {
        let now = Utc::now();
        let mut s = digesting_state(now, "idle");
        let (id, m) = relay(
            "one",
            "agent:h/s/worker",
            "DONE",
            "one",
            now - chrono::Duration::seconds(10),
        );
        s.mail.insert(id, crate::tell::Mail::sent(m));
        let window = chrono::Duration::seconds(120);
        let plan = s.tell_digest("h", now, window);
        assert_eq!(plan.held, BTreeSet::from(["one".to_string()]));
        assert!(plan.digest.is_none(), "inside the window");
        let plan = s.tell_digest("h", now + chrono::Duration::seconds(111), window);
        let (ids, digest) = plan.digest.expect("the window is up");
        assert_eq!(ids, vec!["one"]);
        assert!(digest.text.starts_with("1 relayed tell:"), "{digest:?}");
    }

    #[test]
    fn a_lone_urgent_relay_to_an_idle_coordinator_goes_direct() {
        let now = Utc::now();
        let mut s = digesting_state(now, "idle");
        for kind in ["BLOCKED", "URGENT"] {
            s.mail.clear();
            let (id, m) = relay(
                "one",
                "agent:h/s/worker",
                kind,
                "stuck",
                now - chrono::Duration::seconds(10),
            );
            s.mail.insert(id, crate::tell::Mail::sent(m));
            let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
            assert!(plan.held.is_empty(), "{kind}: {plan:?}");
            assert!(plan.digest.is_none(), "{kind}");
        }
        let mut s = digesting_state(now, "working");
        let (id, m) = relay(
            "one",
            "agent:h/s/worker",
            "BLOCKED",
            "stuck",
            now - chrono::Duration::seconds(10),
        );
        s.mail.insert(id, crate::tell::Mail::sent(m));
        let plan = s.tell_digest("h", now, chrono::Duration::seconds(120));
        let (ids, _) = plan
            .digest
            .expect("a busy coordinator gets it as a digest now");
        assert_eq!(ids, vec!["one"]);
    }

    /// #504: only the recipient's host reports a ring; a batched tell can be read on its own.
    #[test]
    fn a_ring_from_another_host_counts_for_nothing_and_a_digested_tell_can_be_read() {
        let mut s = State::default();
        let apply = |s: &mut State, id: &str, kind, actor: &str, re: Option<&str>, body| {
            let mut e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                body,
            );
            e.id = id.into();
            e.re = re.map(str::to_string);
            s.apply(&e.into_event());
        };
        let sent = |kind: &str, closes: &[&str]| {
            Known::MsgSent(MsgSent {
                to: "agent:h/s/b".into(),
                kind: kind.into(),
                reference: "r".into(),
                text: "t".into(),
                closes: closes.iter().map(|s| s.to_string()).collect(),
                group: None,
            })
        };
        let ring = |ack| {
            Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/b".into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack,
                session: None,
            })
        };
        use ActorKind::{Agent, Host};
        apply(&mut s, "t1", Agent, "agent:h/s/a", None, sent("ASK", &[]));
        apply(&mut s, "d0", Host, "host:old", Some("t1"), ring(false));
        assert_eq!(s.mail_status("t1"), Some(MailStatus::Sent), "not removed");
        apply(&mut s, "d1", Host, "host:h", Some("t1"), ring(true));
        apply(&mut s, "d2", Host, "host:old", Some("t1"), ring(true));
        assert_eq!(s.unread()["t1"].rings, 1, "a second host's ring");
        apply(&mut s, "t2", Agent, "agent:h/s/a", None, sent("OK", &[]));
        apply(
            &mut s,
            "g",
            Host,
            "host:h",
            None,
            sent(TELL_DIGEST, &["t2"]),
        );
        apply(
            &mut s,
            "r",
            Agent,
            "agent:h/s/b",
            Some("t2"),
            Known::MsgRead(MsgRead {}),
        );
        assert_eq!(s.mail_status("t2"), Some(MailStatus::Read));
    }

    /// #504: a late `msg.delivered` counts neither while the role is vacant nor after the
    /// recipient was born again.
    #[test]
    fn a_late_ring_of_a_gone_recipient_counts_for_nothing() {
        let mut s = State::default();
        let apply = |s: &mut State, id: &str, actor: &str, re: Option<&str>, body| {
            let kind = if actor.starts_with("host:") {
                ActorKind::Host
            } else {
                ActorKind::Agent
            };
            let id_ = actor.to_string();
            let mut e = Envelope::new(Actor { kind, id: id_ }, "p", body);
            e.id = id.into();
            e.re = re.map(str::to_string);
            s.apply(&e.into_event());
        };
        let up = || {
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/b".into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            })
        };
        let sent = |to: &str| {
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: "ASK".into(),
                reference: "r".into(),
                text: "t".into(),
                closes: Vec::new(),
                group: None,
            })
        };
        let ring = |session: Option<&str>| {
            Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/b".into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: session.map(str::to_string),
            })
        };
        apply(&mut s, "t1", "agent:h/s/a", None, sent(COORDINATOR));
        apply(&mut s, "d1", "host:h", Some("t1"), ring(None));
        assert_eq!(s.mail_status("t1"), Some(MailStatus::Sent), "vacant role");
        apply(&mut s, "u1", "agent:h/s/b", None, up());
        apply(&mut s, "u2", "agent:h/s/b", None, up());
        apply(&mut s, "t2", "agent:h/s/a", None, sent("agent:h/s/b"));
        apply(&mut s, "d2", "host:h", Some("t2"), ring(Some("u1")));
        assert_eq!(s.mail_status("t2"), Some(MailStatus::Sent), "older session");
        apply(&mut s, "d3", "host:h", Some("t2"), ring(Some("u2")));
        assert_eq!(s.mail_status("t2"), Some(MailStatus::Delivered));
    }

    /// #504: a report naming a session of an agent that is down counts for nothing, and a digest
    /// never holds a digest.
    #[test]
    fn a_down_agents_report_and_a_nested_digest_are_refused() {
        let mut s = State::default();
        let apply = |s: &mut State, id: &str, actor: &str, re: Option<&str>, body| {
            let kind = if actor.starts_with("host:") {
                ActorKind::Host
            } else {
                ActorKind::Agent
            };
            let id_ = actor.to_string();
            let mut e = Envelope::new(Actor { kind, id: id_ }, "p", body);
            e.id = id.into();
            e.re = re.map(str::to_string);
            s.apply(&e.into_event());
        };
        let sent = |kind: &str, closes: &[&str]| {
            Known::MsgSent(MsgSent {
                to: "agent:h/s/b".into(),
                kind: kind.into(),
                reference: "r".into(),
                text: "t".into(),
                closes: closes.iter().map(|s| s.to_string()).collect(),
                group: None,
            })
        };
        let up = Known::AgentUp(AgentUp {
            agent: "agent:h/s/b".into(),
            host: "h".into(),
            kind: None,
            state: AgentState::Idle,
            pane: None,
        });
        let down = Known::AgentDown(AgentDown {
            agent: "agent:h/s/b".into(),
            reason: None,
            session: None,
        });
        let ring = Known::MsgDelivered(MsgDelivered {
            to: "agent:h/s/b".into(),
            observed: AgentState::Working,
            rung: None,
            attempts: Some(1),
            ack: true,
            session: Some("u1".into()),
        });
        apply(&mut s, "u1", "agent:h/s/b", None, up);
        apply(&mut s, "t1", "agent:h/s/a", None, sent("ASK", &[]));
        apply(&mut s, "x", "host:h", None, down);
        apply(&mut s, "d1", "host:h", Some("t1"), ring);
        assert_eq!(s.mail_status("t1"), Some(MailStatus::Sent), "down agent");
        apply(&mut s, "g1", "host:h", None, sent(TELL_DIGEST, &["t1"]));
        apply(&mut s, "g2", "host:h", None, sent(TELL_DIGEST, &["g1"]));
        assert_eq!(s.mail_status("g2"), None, "a digest of a digest");
        let read = Known::MsgRead(MsgRead {});
        apply(&mut s, "r", "agent:h/s/b", Some("g1"), read);
        assert_eq!(s.mail_status("t1"), Some(MailStatus::Read));
    }

    /// #548: rings are counted against who was rung: the next holder of a role, or a program
    /// started after that one left, has had none.
    #[test]
    fn a_new_recipient_has_had_no_ring() {
        let mut s = State::default();
        let apply = |s: &mut State, id: &str, at: i64, actor: &str, re: Option<&str>, body| {
            let kind = if actor.starts_with("host:") {
                ActorKind::Host
            } else {
                ActorKind::Agent
            };
            let id_ = actor.to_string();
            let mut e = Envelope::new(Actor { kind, id: id_ }, "p", body);
            e.id = id.into();
            e.re = re.map(str::to_string);
            e.ts = DateTime::from_timestamp(at, 0).unwrap();
            s.apply(&e.into_event());
        };
        let up = |name: &str| {
            Known::AgentUp(AgentUp {
                agent: format!("agent:h/s/{name}"),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            })
        };
        let role = |name: &str| {
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: format!("agent:h/s/{name}"),
                level: Some(Level::RootCoordinator),
                lead: None,
                domain: None,
            })
        };
        let ring = |name: &str| {
            Known::MsgDelivered(MsgDelivered {
                to: format!("agent:h/s/{name}"),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            })
        };
        let sent = Known::MsgSent(MsgSent {
            to: COORDINATOR.into(),
            kind: "ASK".into(),
            reference: "r".into(),
            text: "t".into(),
            closes: Vec::new(),
            group: None,
        });
        apply(&mut s, "u1", 1, "agent:h/s/b", None, up("b"));
        apply(&mut s, "r1", 2, "agent:h/s/b", None, role("b"));
        apply(&mut s, "t1", 3, "agent:h/s/a", None, sent);
        apply(&mut s, "d1", 4, "host:h", Some("t1"), ring("b"));
        apply(&mut s, "d2", 5, "host:h", Some("t1"), ring("b"));
        assert_eq!(s.unread()["t1"].rings, 2);
        apply(&mut s, "u2", 6, "agent:h/s/c", None, up("c"));
        apply(&mut s, "r2", 7, "agent:h/s/c", None, role("c"));
        assert_eq!(s.unread()["t1"].rings, 0, "the new holder");
        apply(&mut s, "d3", 8, "host:h", Some("t1"), ring("c"));
        assert_eq!(s.unread()["t1"].rings, 1);
        let down = Known::AgentDown(AgentDown {
            agent: "agent:h/s/c".into(),
            reason: Some("agent left the pane".into()),
            session: None,
        });
        apply(&mut s, "x", 9, "host:h", None, down);
        apply(&mut s, "u3", 10, "agent:h/s/c", None, up("c"));
        apply(&mut s, "r3", 11, "agent:h/s/c", None, role("c"));
        assert_eq!(s.unread()["t1"].rings, 0, "a new program");
        apply(&mut s, "d4", 12, "host:h", Some("t1"), ring("c"));
        let cleared = Known::AgentCleared(AgentCleared {
            agent: "agent:h/s/c".into(),
        });
        apply(&mut s, "c", 13, "host:h", None, cleared);
        assert_eq!(s.unread()["t1"].rings, 0, "a cleared conversation");
    }

    #[test]
    fn reading_a_tell_digest_acks_every_batched_tell() {
        let now = Utc::now();
        let root = "agent:h/s/root";
        let mut s = digesting_state(now, "working");
        for (id, text) in [("t1", "first"), ("t2", "second")] {
            let (id, m) = relay(id, "agent:h/s/worker", "INFO", text, now);
            s.mail.insert(id, crate::tell::Mail::sent(m));
        }
        let digest = MsgSent {
            to: COORDINATOR.into(),
            kind: TELL_DIGEST.into(),
            reference: "digest".into(),
            text: "2 relayed tells:
- agent:h/s/worker INFO owner/repo#1: first (event t1)
- agent:h/s/worker INFO owner/repo#1: second (event t2)"
                .into(),
            closes: vec!["t1".into(), "t2".into()],
            group: None,
        };
        let mut sent = ev(ActorKind::Host, Known::MsgSent(digest)).into_event();
        sent.id = "d1".into();
        s.apply(&sent);
        assert!(!s.msgs().contains_key("t1") && !s.msgs().contains_key("t2"));
        assert!(s.msgs().contains_key("d1"));
        assert_eq!(s.batched("d1").len(), 2);
        assert_eq!(s.unread_for(root, now).len(), 1, "only the digest shows");

        let read = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: root.into(),
            },
            "p",
            Known::MsgRead(MsgRead {}),
        )
        .re("d1")
        .into_event();
        s.apply(&read);
        assert!(s.batched("d1").is_empty());
        for id in ["d1", "t1", "t2"] {
            assert_eq!(s.mail_status(id), Some(MailStatus::Read), "{id}");
        }
        assert!(
            s.outbox("agent:h/s/worker")
                .iter()
                .all(|(_, _, _, status)| *status == MailStatus::Read)
        );
    }

    #[test]
    fn an_agent_down_is_gone_from_then_and_back_up_is_not() {
        let mut s = State::default();
        let up = Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: None,
            state: AgentState::Idle,
            pane: None,
        });
        let down = || {
            Known::AgentDown(AgentDown {
                agent: "agent:h/s/a".into(),
                reason: None,
                session: None,
            })
        };
        s.apply(&ev(ActorKind::Host, down()).into_event());
        assert!(
            s.agents.away_ids().next().is_none(),
            "never up: no down time"
        );
        s.apply(&ev(ActorKind::Host, up.clone()).into_event());
        let e = ev(ActorKind::Host, down()).into_event();
        s.apply(&e);
        assert_eq!(s.agents.away_since("agent:h/s/a"), Some(e.ts));
        s.apply(&ev(ActorKind::Host, up).into_event());
        assert!(s.agents.away_ids().next().is_none());
    }

    /// #201 review: a long-lived agent restarting in its pane must not lose its spawn record to
    /// the 24 h prune while it is down for a moment.
    #[test]
    fn an_agent_that_left_its_pane_keeps_its_spawn_record_for_its_return() {
        let t0 = Utc::now();
        let at = |hours: i64, body| {
            let mut e = ev(ActorKind::Host, body).into_event();
            e.ts = t0 + chrono::Duration::hours(hours);
            e
        };
        let a = "agent:h/s/a";
        let up = || {
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            })
        };
        let down = |reason: &str| {
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: Some(reason.into()),
                session: None,
            })
        };
        let spawn = |s: &mut State| {
            let req: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "a", "agent": a, "host": "h", "session": "s", "repo": "o/r",
                "branch": "b", "profile": "p", "brief": "", "why": "t"
            }))
            .unwrap();
            s.spawns.insert(
                "sp".into(),
                crate::state::Spawn::requested(req, "x".into(), "p".into(), t0)
                    .with_answer_for_test(None, Some(t0)),
            );
        };
        let mut s = State::default();
        spawn(&mut s);
        s.apply(&at(0, up()));
        s.apply(&at(25, down("agent left the pane")));
        assert!(s.spawns.contains_key("sp"), "left, not closed");
        s.apply(&at(26, up()));
        assert!(s.spawns.contains_key("sp") && !s.agents.returning("agent:h/s/a"));
        // a real close still lets it go
        s.apply(&at(27, down("pane closed")));
        s.apply(&at(60, up()));
        s.apply(&at(61, down("pane closed")));
        assert!(!s.spawns.contains_key("sp"));
    }

    #[test]
    fn a_message_to_coordinator_follows_the_role_to_its_current_holder() {
        let t0 = Utc::now();
        let at = |mins, body| {
            let mut e = ev(ActorKind::Host, body).into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let up = |name: &str| {
            Known::AgentUp(AgentUp {
                agent: format!("agent:h/s/{name}"),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            })
        };
        let root = |name: &str| {
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: format!("agent:h/s/{name}"),
                level: Some(Level::RootCoordinator),
                lead: None,
                domain: None,
            })
        };
        let down = |name: &str| {
            Known::AgentDown(AgentDown {
                agent: format!("agent:h/s/{name}"),
                reason: None,
                session: None,
            })
        };
        let sent = Known::MsgSent(MsgSent {
            to: COORDINATOR.into(),
            kind: "DONE".into(),
            reference: "x".into(),
            text: "t".into(),
            closes: Vec::new(),
            group: None,
        });
        let mut s = State::default();
        s.apply(&at(0, sent));
        assert_eq!(s.recipient(COORDINATOR), None, "nobody holds the role yet");
        s.apply(&at(1, root("w1:p1")));
        assert_eq!(
            s.coordinator(),
            None,
            "a holder that is not up is no holder"
        );
        s.apply(&at(2, up("w1:p1")));
        assert_eq!(s.recipient(COORDINATOR), Some("agent:h/s/w1:p1"));
        // A handover: the new holder wins while the old one is still up with its role.
        s.apply(&at(3, up("w2:p1")));
        s.apply(&at(4, root("w2:p1")));
        assert_eq!(s.recipient(COORDINATOR), Some("agent:h/s/w2:p1"));
        // The new holder gone: the old one, still up and still declared, holds it again.
        s.apply(&at(5, down("w2:p1")));
        assert_eq!(s.recipient(COORDINATOR), Some("agent:h/s/w1:p1"));
        // A restart in another pane: the old pane is gone, the role is declared again.
        s.apply(&at(6, down("w1:p1")));
        assert_eq!(s.recipient(COORDINATOR), None);
        s.apply(&at(7, up("w3:p1")));
        s.apply(&at(8, root("w3:p1")));
        assert_eq!(s.recipient(COORDINATOR), Some("agent:h/s/w3:p1"));
        // `coordinator rotate`: a fresh session under the same name in the same pane holds the
        // role with no new declaration.
        s.apply(&at(9, down("w3:p1")));
        s.apply(&at(10, up("w3:p1")));
        assert_eq!(s.recipient(COORDINATOR), Some("agent:h/s/w3:p1"));
        // The queued message still names the role, not a pane.
        assert_eq!(s.msgs().values().next().unwrap().to, COORDINATOR);
        assert_eq!(s.recipient("agent:h/s/b"), Some("agent:h/s/b"));
    }

    #[test]
    fn the_chain_walks_leads_and_stops_at_a_cycle() {
        let a = |name| format!("agent:h/s/{name}");
        let role = |level, lead: Option<&str>| AgentRole {
            model_role: None,
            agent: a("x"),
            level,
            lead: lead.map(str::to_string),
            domain: None,
        };
        let set = |id: &str, level, lead: Option<&str>| {
            let mut d = role(Some(level), lead);
            d.agent = id.to_string();
            ev(ActorKind::Agent, Known::AgentRole(d)).into_event()
        };
        let events: Vec<Event> = [
            set(&a("impl"), Level::Implementer, Some(&a("lead"))),
            set(&a("lead"), Level::DomainLead, Some(&a("root"))),
            set(&a("root"), Level::RootCoordinator, None),
            set(&a("loop-a"), Level::Implementer, Some(&a("loop-b"))),
            set(&a("loop-b"), Level::Implementer, Some(&a("loop-a"))),
        ]
        .into_iter()
        .collect();
        let s = State::fold(&events);
        assert_eq!(s.chain(&a("impl")), [a("lead").as_str(), "agent:h/s/root"]);
        assert_eq!(
            s.chain(&a("loop-a")),
            ["agent:h/s/loop-b", "agent:h/s/loop-a"]
        );
        assert!(
            s.reports(&a("lead")).is_empty(),
            "a report that is not up is not listed"
        );
        let mut s = s;
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: a("impl"),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        let reports: Vec<&str> = s.reports(&a("lead")).iter().map(|s| s.as_str()).collect();
        assert_eq!(reports, ["agent:h/s/impl"]);
    }

    #[test]
    fn resources_follow_their_holder_and_queue() {
        let since = Utc::now();
        let hold = |pid| ResourceHold {
            host: "h".into(),
            resource: "sim".into(),
            pid,
            cwd: None,
            scope: None,
            since,
        };
        let released = |pid| {
            Known::ResourceReleased(ResourceReleased {
                host: "h".into(),
                resource: "sim".into(),
                pid,
            })
        };
        let fold = |bodies: Vec<Known>| {
            let events: Vec<Event> = bodies
                .into_iter()
                .map(|b| ev(ActorKind::Host, b).into_event())
                .collect();
            State::fold(&events)
        };
        let queued = vec![
            Known::ResourceTaken(hold(1)),
            Known::ResourceWaiting(hold(2)),
            Known::ResourceWaiting(hold(3)),
            released(Some(1)),
            Known::ResourceTaken(hold(2)),
        ];
        let s = fold(queued.clone());
        let r = &s.resources["h:sim"];
        assert_eq!(r.holder.as_ref().map(|h| h.pid), Some(2));
        assert_eq!(r.waiting.iter().map(|w| w.pid).collect::<Vec<_>>(), [3]);
        let mut all_gone = queued.clone();
        all_gone.extend([released(Some(3)), released(Some(2))]);
        assert!(fold(all_gone).resources.is_empty());
        let mut reset = queued;
        reset.push(released(None));
        assert!(
            fold(reset).resources.is_empty(),
            "a release without pid clears it"
        );
    }

    #[test]
    fn refused_kills_keep_the_latest() {
        let events: Vec<Event> = (0..MAX_REFUSED as u32 + 3)
            .map(|pid| {
                agent_ev(Known::KillRefused(KillRefused {
                    host: "h".into(),
                    pid,
                    name: "zsh".into(),
                    reason: "your own ancestor".into(),
                }))
                .into_event()
            })
            .collect();
        let s = State::fold(&events);
        assert_eq!(s.refused_kills.len(), MAX_REFUSED);
        assert_eq!(s.refused_kills[0].pid, 3);
    }

    #[test]
    fn refused_panes_keep_the_latest_with_who_typed() {
        let events: Vec<Event> = (0..MAX_REFUSED + 3)
            .map(|i| {
                agent_ev(Known::PaneRefused(PaneRefused {
                    host: "h".into(),
                    pane: format!("w{i}:p1"),
                    agent: "dv".into(),
                    command: "herdr pane send-text w:p1 hi".into(),
                }))
                .into_event()
            })
            .collect();
        let s = State::fold(&events);
        assert_eq!(s.refused_panes.len(), MAX_REFUSED);
        assert_eq!(s.refused_panes[0].pane, "w3:p1");
        assert_eq!(s.refused_panes[0].by, events[0].actor.id);
    }

    #[test]
    fn task_lifecycle_and_ownership() {
        let t = "task:p/1";
        let events: Vec<Event> = [
            agent_ev(Known::TaskCreated(TaskCreated {
                title: "one".into(),
                url: None,
            })),
            agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/a".into(),
                lead: None,
            })),
            agent_ev(Known::DepAdded(Dep {
                on: "task:p/0".into(),
            })),
        ]
        .into_iter()
        .map(Envelope::into_event)
        .collect();
        let mut s = State::fold(&events);
        assert_eq!(s.tasks[t].title, "one");
        assert_eq!(s.tasks[t].state(), TaskState::Working);
        assert_eq!(s.owner_of(t), Some("agent:h/s/a"));
        assert!(s.tasks[t].blocked_by.contains("task:p/0"));

        s.apply(
            &agent_ev(Known::DepRemoved(Dep {
                on: "task:p/0".into(),
            }))
            .into_event(),
        );
        assert!(s.tasks[t].blocked_by.is_empty());
        s.apply(
            &agent_ev(Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }))
            .into_event(),
        );
        assert_eq!(s.owner_of(t), None, "a finished task is free");
        assert_eq!(
            s.tasks[t].owner_or_finisher(),
            Some("agent:h/s/a"),
            "history kept"
        );
    }

    #[test]
    fn unassign_frees_the_task() {
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/a".into(),
                lead: None,
            }))
            .into_event(),
        );
        assert_eq!(
            s.tasks["task:p/1"].title, "task:p/1",
            "created on first sight"
        );
        s.apply(&agent_ev(Known::TaskUnassigned(TaskUnassigned { reason: None })).into_event());
        assert_eq!(s.owner_of("task:p/1"), None);
    }

    fn task_ev(actor: &str, body: Known) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: actor.into(),
            },
            "p",
            body,
        )
        .task("task:p/1")
    }

    fn assign_ev(actor: &str, agent: &str) -> Envelope<Known> {
        task_ev(
            actor,
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: agent.into(),
                lead: None,
            }),
        )
    }

    fn handoff_req_ev(agent: &str, replaces: &str) -> Event {
        let mut r: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a-2", "agent": agent, "host": "h", "session": "s", "repo": "o/r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        r.replaces = Some(replaces.into());
        ev(ActorKind::Host, Known::SpawnRequested(Box::new(r))).into_event()
    }

    #[test]
    fn a_late_state_naming_an_old_attempt_does_not_close_the_new_owners_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let second = assign_ev(b, b).into_event();
        // Written by the new owner, who may write the task: only the stale attempt stops it.
        let late = task_ev(
            b,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let s = State::fold(&[first, release, second, late]);
        assert_eq!(s.owner_of("task:p/1"), Some(b));
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
    }

    #[test]
    fn a_late_state_of_the_same_owners_old_attempt_does_not_close_its_reclaim() {
        let a = "agent:h/s/a";
        let first = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let reclaim = assign_ev(a, a).into_event();
        let reclaim_id = reclaim.id.clone();
        let late = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let s = State::fold(&[first, release, reclaim, late]);
        assert_eq!(s.owner_of("task:p/1"), Some(a));
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
        assert_eq!(s.tasks["task:p/1"].attempt(), Some(reclaim_id.as_str()));
    }

    #[test]
    fn a_stale_takeover_does_not_steal_a_reclaimed_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let reclaim = assign_ev(a, a).into_event();
        let takeover = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: b.into(),
                lead: None,
            }),
        )
        .task("task:p/1")
        .re(&first.id)
        .into_event();
        let handoff = handoff_req_ev(b, a);
        let s = State::fold(&[handoff, first, release, reclaim, takeover]);
        assert_eq!(s.owner_of("task:p/1"), Some(a));
    }

    #[test]
    fn a_stale_takeover_does_not_claim_an_orphaned_task_of_a_later_attempt() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let reclaim = assign_ev(a, a).into_event();
        let reclaim_id = reclaim.id.clone();
        let release_again = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&reclaim.id)
            .into_event();
        let takeover = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: b.into(),
                lead: None,
            }),
        )
        .task("task:p/1")
        .re(&first.id)
        .into_event();
        let handoff = handoff_req_ev(b, a);
        let s = State::fold(&[handoff, first, release, reclaim, release_again, takeover]);
        assert_eq!(s.owner_of("task:p/1"), None);
        assert_eq!(s.tasks["task:p/1"].attempt(), Some(reclaim_id.as_str()));
    }

    #[test]
    fn a_takeover_that_names_the_current_assignment_moves_the_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let takeover = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: b.into(),
                lead: None,
            }),
        )
        .task("task:p/1")
        .re(&first.id)
        .into_event();
        let handoff = handoff_req_ev(b, a);
        let s = State::fold(&[handoff, first, takeover]);
        assert_eq!(s.owner_of("task:p/1"), Some(b));
    }

    #[test]
    fn reclaiming_an_orphaned_task_keeps_its_open_substate_and_refreshes_the_attempt() {
        let a = "agent:h/s/a";
        let assigned = assign_ev(a, a).into_event();
        let input_required = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::InputRequired,
            }),
        )
        .re(&assigned.id)
        .into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&assigned.id)
            .into_event();
        let reclaim = assign_ev(a, a).into_event();
        let reclaim_id = reclaim.id.clone();
        let reclaim_ts = reclaim.ts;
        let s = State::fold(&[assigned, input_required, release, reclaim]);
        let t = &s.tasks["task:p/1"];
        assert_eq!(t.state(), TaskState::InputRequired);
        assert_eq!(t.attempt(), Some(reclaim_id.as_str()));
        assert_eq!(t.assigned_at(), Some(reclaim_ts));
    }

    #[test]
    fn the_task_transition_table_lists_every_state_event_pair() {
        let owner = "agent:h/s/a";
        let attempt = "attempt-1";
        let at = Utc::now();
        let phases = [
            ("queued", TaskPhase::Queued),
            (
                "owned",
                TaskPhase::Owned {
                    owner: owner.into(),
                    assignment: attempt.into(),
                    assigned_at: at,
                    sub: OpenTaskState::InputRequired,
                },
            ),
            (
                "orphaned",
                TaskPhase::Orphaned {
                    last_owner: owner.into(),
                    assignment: attempt.into(),
                    sub: OpenTaskState::InputRequired,
                },
            ),
            (
                "finished",
                TaskPhase::Finished {
                    outcome: TaskOutcome::Completed,
                    last_owner: Some(owner.into()),
                    by: owner.into(),
                    assignment: Some(attempt.into()),
                    terminal: Some("terminal-1".into()),
                },
            ),
        ];
        let moves = [
            "assigned",
            "unassigned",
            "submitted",
            "working",
            "input-required",
            "completed",
            "failed",
            "canceled",
            "owner-ended",
        ];
        // Rows are the phases above, columns the moves, each written by the owner naming the
        // current attempt (a reclaim names the terminal state), with no handoff in the context.
        // A cell is where the move lands, or `-` for a refusal. No-op releases on ownerless
        // tasks are listed moves: the orphan sweep writes release before its cancel without
        // caring which ownerless shape it found.
        let table = [
            [
                "owned/working",
                "queued",
                "queued",
                "-",
                "-",
                "finished/completed",
                "finished/failed",
                "finished/canceled",
                "queued",
            ],
            [
                "-",
                "orphaned/input-required",
                "-",
                "owned/working",
                "owned/input-required",
                "finished/completed",
                "finished/failed",
                "finished/canceled",
                "orphaned/input-required",
            ],
            [
                "owned/input-required",
                "orphaned/input-required",
                "-",
                "-",
                "-",
                "finished/completed",
                "finished/failed",
                "finished/canceled",
                "orphaned/input-required",
            ],
            [
                "owned/working",
                "-",
                "-",
                "-",
                "-",
                "-",
                "-",
                "-",
                "finished/completed",
            ],
        ];
        let name = |v: serde_json::Value| v.as_str().unwrap().to_string();
        let shape = |p: Result<TaskPhase, String>| match p {
            Err(_) => "-".to_string(),
            Ok(TaskPhase::Queued) => "queued".into(),
            Ok(TaskPhase::Owned { sub, .. }) => format!("owned/{}", name(serde_json::json!(sub))),
            Ok(TaskPhase::Orphaned { sub, .. }) => {
                format!("orphaned/{}", name(serde_json::json!(sub)))
            }
            Ok(TaskPhase::Finished { outcome, .. }) => {
                format!("finished/{}", name(serde_json::json!(outcome)))
            }
        };
        let s = State::default();
        for (row, (phase_name, phase)) in phases.iter().enumerate() {
            for (col, mv) in moves.iter().enumerate() {
                let state = |state| Known::TaskState(TaskStateChanged { state });
                let body = match *mv {
                    "owner-ended" => {
                        for strict in [false, true] {
                            assert_eq!(
                                shape(s.next_task_mode(phase, TaskMove::OwnerEnded(owner), strict)),
                                table[row][col],
                                "{phase_name} + {mv}"
                            );
                        }
                        continue;
                    }
                    "assigned" => Known::TaskAssigned(TaskAssigned {
                        expect: None,
                        agent: owner.into(),
                        lead: None,
                    }),
                    "unassigned" => Known::TaskUnassigned(TaskUnassigned { reason: None }),
                    "submitted" => state(TaskState::Submitted),
                    "working" => state(TaskState::Working),
                    "input-required" => state(TaskState::InputRequired),
                    "completed" => state(TaskState::Completed),
                    "failed" => state(TaskState::Failed),
                    "canceled" => state(TaskState::Canceled),
                    _ => unreachable!(),
                };
                let mut e = task_ev(owner, body);
                match phase {
                    TaskPhase::Finished {
                        terminal: Some(terminal),
                        ..
                    } if *mv == "assigned" => e = e.re(terminal.clone()),
                    TaskPhase::Owned { assignment, .. }
                    | TaskPhase::Orphaned { assignment, .. } => e = e.re(assignment.clone()),
                    _ => {}
                }
                let e = e.into_event();
                // The hub's check and the fold agree on every listed move.
                for strict in [false, true] {
                    assert_eq!(
                        shape(s.next_task_mode(phase, TaskMove::Event(&e), strict)),
                        table[row][col],
                        "{phase_name} + {mv} (strict: {strict})"
                    );
                }
            }
        }

        // Off the table: on a claimed task, a write that names no attempt or an older one, or
        // comes from outside the owner's chain, is refused by the hub; the fold keeps a write
        // with no `re` as history.
        for (phase_name, phase) in &phases[1..3] {
            for body in [
                Known::TaskUnassigned(TaskUnassigned { reason: None }),
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
            ] {
                let bare = task_ev(owner, body.clone()).into_event();
                assert!(
                    s.next_task_mode(phase, TaskMove::Event(&bare), true)
                        .unwrap_err()
                        .contains("must name the current assignment"),
                    "{phase_name}: no re"
                );
                assert!(
                    s.next_task_mode(phase, TaskMove::Event(&bare), false)
                        .is_ok(),
                    "{phase_name}: history with no re"
                );
                let stale = task_ev(owner, body.clone()).re("attempt-0").into_event();
                for strict in [false, true] {
                    assert!(
                        s.next_task_mode(phase, TaskMove::Event(&stale), strict)
                            .unwrap_err()
                            .contains("older assignment"),
                        "{phase_name}: stale re"
                    );
                }
                // Releasing what is already ownerless stays the idempotent no-op from the table.
                let noop = matches!(phase, TaskPhase::Orphaned { .. })
                    && matches!(body, Known::TaskUnassigned(_));
                let foreign = task_ev("agent:h/s/z", body).re(attempt).into_event();
                for strict in [false, true] {
                    let next = s.next_task_mode(phase, TaskMove::Event(&foreign), strict);
                    if noop {
                        assert_eq!(next.as_ref(), Ok(phase), "{phase_name}: foreign no-op");
                    } else {
                        assert!(
                            next.unwrap_err().contains("is not its lead"),
                            "{phase_name}: foreign writer"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_handoff_does_not_reopen_a_finished_task_even_naming_its_terminal_state() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let done_id = done.id.clone();
        let s = State::fold(&[handoff_req_ev(b, a), first, done]);
        let takeover = assign_ev("host:h", b).re(&done_id);
        let mut takeover = takeover.into_event();
        takeover.actor.kind = ActorKind::Host;
        assert_eq!(
            s.refuses_task_event(&takeover).as_deref(),
            Some("a handoff does not reopen a finished task")
        );
    }

    #[test]
    fn the_hub_refuses_a_takeover_of_an_orphaned_task_that_names_no_assignment() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let first_id = first.id.clone();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let s = State::fold(&[handoff_req_ev(b, a), first, release]);
        let takeover = |re: Option<&str>| {
            let e = assign_ev("host:h", b);
            let mut e = match re {
                Some(re) => e.re(re),
                None => e,
            }
            .into_event();
            e.actor.kind = ActorKind::Host;
            e
        };
        assert_eq!(
            s.refuses_task_event(&takeover(None)).as_deref(),
            Some("the takeover must name the current assignment")
        );
        assert_eq!(s.refuses_task_event(&takeover(Some(&first_id))), None);
    }

    #[test]
    fn a_foreign_state_change_does_not_close_an_owned_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let up = up_ev(a);
        let assigned = assign_ev(a, a).into_event();
        let foreign = task_ev(
            b,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&assigned.id)
        .into_event();
        let s = State::fold(&[up, assigned, foreign]);
        assert_eq!(s.owner_of("task:p/1"), Some(a));
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
    }

    #[test]
    fn a_foreign_release_does_not_free_an_owned_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let assigned = assign_ev(a, a).into_event();
        let foreign = task_ev(b, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&assigned.id)
            .into_event();
        let s = State::fold(&[assigned, foreign]);
        assert_eq!(s.owner_of("task:p/1"), Some(a));
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
    }

    #[test]
    fn a_foreign_state_change_does_not_close_an_orphaned_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let assigned = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&assigned.id)
            .into_event();
        let foreign = task_ev(
            b,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&assigned.id)
        .into_event();
        let s = State::fold(&[assigned, release, foreign]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
    }

    #[test]
    fn the_last_owners_late_terminal_state_closes_an_orphaned_task() {
        let a = "agent:h/s/a";
        let assigned = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&assigned.id)
            .into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&assigned.id)
        .into_event();
        let s = State::fold(&[assigned, release, done]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Completed);
    }

    #[test]
    fn a_task_serializes_the_legacy_fields_old_readers_need() {
        #[derive(serde::Deserialize)]
        struct LegacyTask {
            state: TaskState,
            owner: Option<String>,
        }

        let a = "agent:h/s/a";
        let assigned = assign_ev(a, a).into_event();
        let s = State::fold(std::slice::from_ref(&assigned));
        let json = serde_json::to_value(&s.tasks["task:p/1"]).unwrap();
        assert_eq!(json["state"], "working");
        assert_eq!(json["owner"], a);
        assert!(json["assigned_at"].is_string());
        assert_eq!(json["phase"]["kind"], "owned");
        assert!(json.get("expect").is_none(), "an unset expect stays absent");
        let legacy: LegacyTask = serde_json::from_value(json).unwrap();
        assert_eq!(legacy.state, TaskState::Working);
        assert_eq!(legacy.owner.as_deref(), Some(a));

        // Old readers find who finished a task in `owner`; queued and released tasks have none.
        let created = task_ev(
            a,
            Known::TaskCreated(TaskCreated {
                title: "t".into(),
                url: None,
            }),
        )
        .into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&assigned.id)
            .into_event();
        let done = |re: &str| {
            task_ev(
                a,
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
            )
            .re(re)
            .into_event()
        };
        for (events, state, owner) in [
            (vec![created.clone()], "submitted", None),
            (vec![assigned.clone(), release.clone()], "working", None),
            (
                vec![assigned.clone(), done(&assigned.id)],
                "completed",
                Some(a),
            ),
            (
                vec![assigned.clone(), release, done(&assigned.id)],
                "completed",
                Some(a),
            ),
        ] {
            let json = serde_json::to_value(&State::fold(&events).tasks["task:p/1"]).unwrap();
            assert_eq!(json["state"], state, "{json}");
            assert_eq!(json["owner"].as_str(), owner, "{json}");
        }

        let schema = schemars::schema_for!(Task).to_value();
        for field in ["state", "owner", "assigned_at"] {
            assert!(
                schema["properties"].get(field).is_some(),
                "schema is missing compatibility field {field}"
            );
        }
        assert!(
            schema["properties"]["state"].get("enum").is_some(),
            "the compatibility state schema must not reference a definition Task does not have"
        );
    }

    #[test]
    fn a_finished_task_does_not_reopen_or_move_between_terminals_on_a_state_event() {
        let a = "agent:h/s/a";
        let assigned = assign_ev(a, a).into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&assigned.id)
        .into_event();
        let reopen = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Working,
            }),
        )
        .into_event();
        let failed = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Failed,
            }),
        )
        .into_event();
        let s = State::fold(&[assigned, done, reopen, failed]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Completed);
    }

    #[test]
    fn a_stale_release_does_not_free_the_new_owners_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let release = task_ev(a, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let second = assign_ev(b, b).into_event();
        // Written by the new owner, who may release the task: only the stale attempt stops it.
        let stale_release = task_ev(b, Known::TaskUnassigned(TaskUnassigned { reason: None }))
            .re(&first.id)
            .into_event();
        let s = State::fold(&[first, release, second, stale_release]);
        assert_eq!(s.owner_of("task:p/1"), Some(b));
    }

    #[test]
    fn a_task_state_written_before_phases_deserializes() {
        let at = "2025-01-02T03:04:05Z";
        let legacy = |state: &str, owner: serde_json::Value| {
            serde_json::json!({
                "project": "p",
                "title": "t",
                "url": null,
                "state": state,
                "since": at,
                "owner": owner,
                "lead": null,
                "assigned_at": at,
                "blocked_by": [],
                "handoffs": []
            })
        };
        let owned: Task =
            serde_json::from_value(legacy("input-required", "agent:h/s/a".into())).unwrap();
        assert_eq!(owned.state(), TaskState::InputRequired);
        assert_eq!(owned.owner(), Some("agent:h/s/a"));
        assert!(owned.assigned_at().is_some());
        assert_eq!(
            owned.attempt(),
            None,
            "a compatibility attempt is not an event id a writer may name"
        );

        let orphaned: Task =
            serde_json::from_value(legacy("working", serde_json::Value::Null)).unwrap();
        assert_eq!(orphaned.state(), TaskState::Working);
        assert_eq!(orphaned.owner(), None);

        let finished: Task =
            serde_json::from_value(legacy("completed", "agent:h/s/a".into())).unwrap();
        assert_eq!(finished.state(), TaskState::Completed);
        assert_eq!(finished.owner_or_finisher(), Some("agent:h/s/a"));
    }

    #[test]
    fn a_pre_attempt_takeover_without_re_still_folds_as_written() {
        let old = "agent:h/s/a";
        let new = "agent:h/s/a-2";
        let spawn = handoff_req_ev(new, old);
        let first = assign_ev(old, old).into_event();
        let takeover = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: new.into(),
                lead: None,
            }),
        )
        .task("task:p/1")
        .into_event();
        let s = State::fold(&[spawn, first, takeover]);
        assert_eq!(s.owner_of("task:p/1"), Some(new));
    }

    #[test]
    fn a_terminal_state_of_a_task_never_created_does_not_create_it() {
        let done = task_ev(
            "agent:h/s/a",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .into_event();
        let s = State::fold(&[done]);
        assert!(!s.tasks.contains_key("task:p/1"));
    }

    #[test]
    fn a_no_op_state_or_release_write_does_not_create_the_task() {
        let ownerless = task_ev(
            "agent:h/s/a",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        )
        .into_event();
        let submitted = task_ev(
            "agent:h/s/a",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Submitted,
            }),
        )
        .into_event();
        let s = State::fold(&[ownerless, submitted]);
        assert!(!s.tasks.contains_key("task:p/1"));
    }

    #[test]
    fn a_dependency_or_handoff_of_a_task_never_created_does_not_create_it() {
        let dep = task_ev(
            "agent:h/s/a",
            Known::DepAdded(Dep {
                on: "task:p/0".into(),
            }),
        )
        .into_event();
        let handoff = task_ev(
            "agent:h/s/a",
            Known::Handoff(Handoff {
                to: "agent:h/s/b".into(),
                next: "continue".into(),
                done: None,
                evidence: Vec::new(),
                learned: None,
            }),
        )
        .into_event();
        let s = State::fold(&[dep.clone(), handoff.clone()]);
        assert!(!s.tasks.contains_key("task:p/1"));

        let created = task_ev(
            "agent:h/s/a",
            Known::TaskCreated(TaskCreated {
                title: "created after its metadata".into(),
                url: None,
            }),
        )
        .into_event();
        let s = State::fold(&[dep, handoff, created]);
        assert!(s.tasks["task:p/1"].blocked_by.is_empty());
        assert!(s.tasks["task:p/1"].handoffs.is_empty());
    }

    #[test]
    fn a_second_assignment_is_refused_in_the_fold() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let second = assign_ev(b, b).into_event();
        let s = State::fold(&[first, second]);
        assert_eq!(s.owner_of("task:p/1"), Some(a));
    }

    #[test]
    fn a_gone_owner_releases_open_tasks_and_resolves_their_blockers() {
        let owner = "agent:h/s/a";
        let blocker = |task: &str| {
            agent_ev(Known::BlockerRaised(BlockerRaised {
                what: "wait".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
            }))
            .task(task)
            .into_event()
        };
        let events: Vec<Event> = [
            up_ev(owner),
            agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: owner.into(),
                lead: None,
            }))
            .into_event(),
            blocker("task:p/1"),
            blocker("task:p/2"),
            ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: owner.into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        ]
        .into();
        let s = State::fold(&events);
        assert_eq!(s.owner_of("task:p/1"), None);
        assert_eq!(
            s.blockers.len(),
            1,
            "only the blocker on the released task resolves"
        );
        assert_eq!(
            s.blockers.values().next().and_then(|b| b.task.as_deref()),
            Some("task:p/2")
        );
    }

    #[test]
    fn a_late_answer_spares_a_replacement_that_has_since_gone_down_again() {
        let owner = "agent:h/s/a";
        let up = |pane: &str| {
            by(
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: owner.into(),
                    host: "h".into(),
                    kind: None,
                    pane: Some(pane.into()),
                    state: AgentState::Idle,
                }),
            )
            .into_event()
        };
        let assigned = agent_ev(Known::TaskAssigned(TaskAssigned {
            expect: None,
            agent: owner.into(),
            lead: None,
        }))
        .into_event();
        let req = by(
            "agent:h/s/lead",
            Known::RetireRequested(RetireRequested {
                agent: owner.into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        );
        let id = req.id.clone();
        let down = by(
            "host:h",
            Known::AgentDown(AgentDown {
                agent: owner.into(),
                session: None,
                reason: None,
            }),
        )
        .into_event();
        let result = by(
            "host:h",
            Known::RetireResult(RetireResult::new(
                owner.into(),
                RetireOutcome::Retired,
                "t".into(),
            )),
        )
        .re(&id)
        .into_event();
        let mut s = State::default();
        // A domain lead's task survives `agent.down`.
        for e in [up("p1"), assigned, req.into_event(), up("p2")] {
            s.apply(&e);
        }
        s.roles.insert(
            owner.into(),
            Role {
                model_role: None,
                level: crate::event::Level::DomainLead,
                lead: None,
                domain: None,
                by: owner.into(),
                since: chrono::Utc::now(),
            },
        );
        s.apply(&down);
        s.apply(&result);
        assert_eq!(s.owner_of("task:p/1"), Some(owner));
        assert!(!s.retires[&id].removed());
    }

    #[test]
    fn an_older_hosts_keep_answer_releases_nothing() {
        let owner = "agent:h/s/a";
        let assigned = agent_ev(Known::TaskAssigned(TaskAssigned {
            expect: None,
            agent: owner.into(),
            lead: None,
        }))
        .into_event();
        let req = by(
            "agent:h/s/lead",
            Known::RetireRequested(RetireRequested {
                agent: owner.into(),
                host: "h".into(),
                decide: Some("keep".into()),
                rule: None,
                replace_lead: None,
            }),
        );
        let id = req.id.clone();
        let result = by(
            "host:h",
            Known::RetireResult(RetireResult {
                agent: owner.into(),
                ok: true,
                outcome: None,
                text: "kept".into(),
            }),
        )
        .re(&id)
        .into_event();
        let s = State::fold(&[assigned, req.into_event(), result]);
        assert_eq!(s.owner_of("task:p/1"), Some(owner));
    }

    #[test]
    fn a_retired_owner_releases_open_tasks_but_a_refused_retire_does_not() {
        let owner = "agent:h/s/a";
        let retire = |outcome: RetireOutcome, re_up: bool| {
            let assigned = agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: owner.into(),
                lead: None,
            }))
            .into_event();
            let blocker = agent_ev(Known::BlockerRaised(BlockerRaised {
                what: "wait".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
            }))
            .into_event();
            let req = by(
                "agent:h/s/lead",
                Known::RetireRequested(RetireRequested {
                    agent: owner.into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                }),
            );
            let id = req.id.clone();
            let result = by(
                "host:h",
                Known::RetireResult(RetireResult::new(owner.into(), outcome, "t".into())),
            )
            .re(&id)
            .into_event();
            let up = |pane: &str| {
                by(
                    "host:h",
                    Known::AgentUp(AgentUp {
                        agent: owner.into(),
                        host: "h".into(),
                        kind: None,
                        pane: Some(pane.into()),
                        state: AgentState::Idle,
                    }),
                )
                .into_event()
            };
            let mut events = vec![up("p1"), assigned, blocker, req.into_event()];
            if re_up {
                events.push(up("p2"));
            }
            events.push(result);
            State::fold(&events)
        };
        // Kept, refused and expired answers release nothing; nor does a late `retired` for
        // a life that has since been replaced (#507).
        for (outcome, re_up) in [
            (RetireOutcome::Kept, false),
            (RetireOutcome::Expired, false),
            (RetireOutcome::Retired, true),
        ] {
            let s = retire(outcome, re_up);
            assert_eq!(s.owner_of("task:p/1"), Some(owner), "{outcome:?} {re_up}");
        }
        let refused = retire(RetireOutcome::Refused, false);
        assert_eq!(refused.owner_of("task:p/1"), Some(owner));
        assert_eq!(refused.blockers.len(), 1);
        let retired = retire(RetireOutcome::Retired, false);
        assert_eq!(retired.owner_of("task:p/1"), None);
        assert!(retired.blockers.is_empty());
    }

    #[test]
    fn an_implementation_leads_task_is_released_on_down() {
        let owner = "agent:h/s/lead";
        let events: Vec<Event> = [
            up_ev(owner),
            role(owner, Level::ImplementationLead),
            agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: owner.into(),
                lead: None,
            }))
            .into_event(),
            ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: owner.into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        ]
        .into();
        let s = State::fold(&events);
        assert_eq!(s.owner_of("task:p/1"), None);
    }

    #[test]
    fn a_domain_or_root_leads_task_survives_down_but_not_an_explicit_retire() {
        for level in [Level::DomainLead, Level::RootCoordinator] {
            let owner = "agent:h/s/lead";
            let down = |s: &mut State| {
                s.apply(
                    &ev(
                        ActorKind::Host,
                        Known::AgentDown(AgentDown {
                            agent: owner.into(),
                            reason: None,
                            session: None,
                        }),
                    )
                    .into_event(),
                );
            };
            let assign = |s: &mut State| {
                s.apply(&role(owner, level));
                s.apply(
                    &agent_ev(Known::TaskAssigned(TaskAssigned {
                        expect: None,
                        agent: owner.into(),
                        lead: None,
                    }))
                    .into_event(),
                );
            };

            let mut restarted = State::default();
            assign(&mut restarted);
            down(&mut restarted);
            assert_eq!(
                restarted.owner_of("task:p/1"),
                Some(owner),
                "{level} comes back under the same id"
            );
            restarted.apply(
                &ev(
                    ActorKind::Host,
                    Known::AgentUp(AgentUp {
                        agent: owner.into(),
                        host: "h".into(),
                        kind: None,
                        state: AgentState::Idle,
                        pane: None,
                    }),
                )
                .into_event(),
            );
            assert_eq!(restarted.owner_of("task:p/1"), Some(owner));

            let mut retired = State::default();
            assign(&mut retired);
            let req = by(
                "agent:h/s/root",
                Known::RetireRequested(RetireRequested {
                    agent: owner.into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: Some("respawn of a broken pane".into()),
                }),
            );
            let id = req.id.clone();
            retired.apply(&req.into_event());
            retired.apply(
                &by(
                    "host:h",
                    Known::RetireResult(RetireResult {
                        agent: owner.into(),
                        ok: true,
                        outcome: None,
                        text: "retired".into(),
                    }),
                )
                .re(&id)
                .into_event(),
            );
            assert_eq!(
                retired.owner_of("task:p/1"),
                None,
                "a replacement retire releases even a {level}'s task"
            );
        }
    }

    #[test]
    fn releasing_a_dead_owners_task_clears_its_assignment_age() {
        let mut s = State::default();
        s.apply(&up_ev("agent:h/s/gone"));
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/gone".into(),
                lead: None,
            }))
            .into_event(),
        );
        assert!(s.tasks["task:p/1"].assigned_at().is_some());
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: "agent:h/s/gone".into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(s.owner_of("task:p/1"), None);
        assert_eq!(s.tasks["task:p/1"].assigned_at(), None);
    }

    #[test]
    fn orphaned_open_tasks_are_open_tasks_whose_owner_is_not_a_live_agent() {
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/gone".into(),
                lead: None,
            }))
            .into_event(),
        );
        s.apply(
            &task_ev(
                "agent:h/s/gone",
                Known::TaskUnassigned(TaskUnassigned { reason: None }),
            )
            .into_event(),
        );
        assert_eq!(
            s.orphaned_tasks(),
            vec!["task:p/1"],
            "ownerless is orphaned too: the fold itself may have released a dead owner"
        );
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/gone".into(),
                lead: None,
            }))
            .into_event(),
        );
        assert_eq!(s.orphaned_tasks(), vec!["task:p/1"]);
        s.apply(&role("agent:h/s/lead", Level::DomainLead));
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/lead".into(),
                lead: None,
            }))
            .task("task:p/2")
            .into_event(),
        );
        assert_eq!(
            s.orphaned_tasks(),
            vec!["task:p/1", "task:p/2"],
            "a lead with no live agent is part of the backlog sweep"
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/gone".into(),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(
            s.orphaned_tasks(),
            vec!["task:p/2"],
            "a live owner is not orphaned"
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/lead".into(),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        assert!(s.orphaned_tasks().is_empty());
    }

    #[test]
    fn a_never_assigned_submitted_task_is_queued_work_not_orphaned() {
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskCreated(TaskCreated {
                title: "queued".into(),
                url: None,
            }))
            .into_event(),
        );
        assert!(
            s.orphaned_tasks().is_empty(),
            "a submitted task that never had an owner is queued work, not orphaned"
        );
    }

    #[test]
    fn blockers_asks_msgs_open_and_close() {
        let mut s = State::default();
        let b = agent_ev(Known::BlockerRaised(BlockerRaised {
            what: "sim".into(),
            owner: None,
            unblocks_when: None,
            pid: None,
            started: None,
        }));
        let bid = b.id.clone();
        s.apply(&b.into_event());
        let ask = agent_ev(Known::AskRaised(AskRaised {
            question: "a or b?".into(),
            options: vec!["a".into(), "b".into()],
            recommendation: Some("a".into()),
            context: None,
            cause: None,
        }));
        s.apply(&ask.into_event());
        let m = ev(
            ActorKind::Agent,
            Known::MsgSent(MsgSent {
                to: "agent:h/s/b".into(),
                kind: "FYI".into(),
                reference: "task:p/1".into(),
                text: "hi".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        let mid = m.id.clone();
        s.apply(&m.into_event());
        assert_eq!((s.blockers.len(), s.asks.len(), s.msgs().len()), (1, 1, 1));

        s.apply(
            &ev(
                ActorKind::Agent,
                Known::BlockerResolved(BlockerResolved { note: None }),
            )
            .re(&bid)
            .into_event(),
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::MsgDelivered(MsgDelivered {
                    to: "agent:h/s/b".into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: None,
                    ack: false,
                    session: None,
                }),
            )
            .re(&mid)
            .into_event(),
        );
        assert_eq!((s.blockers.len(), s.msgs().len()), (0, 0));
    }

    fn role(agent: &str, level: Level) -> Event {
        role_led(agent, level, None)
    }

    fn role_led(agent: &str, level: Level, lead: Option<&str>) -> Event {
        ev(
            ActorKind::Agent,
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: agent.into(),
                level: Some(level),
                lead: lead.map(Into::into),
                domain: None,
            }),
        )
        .into_event()
    }

    #[test]
    fn the_fleet_tree_is_the_root_and_every_chain_that_reaches_it() {
        let mut s = State::default();
        s.apply(
            &ev(
                ActorKind::Agent,
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/stray".into(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                }),
            )
            .into_event(),
        );
        assert!(s.outside_tree("agent:h/s/stray"));
        assert!(!s.in_tree("agent:h/s/stray"));
        // A role whose lead chain stops short of the root is still outside.
        s.apply(&role("agent:h/s/stray", Level::Implementer));
        assert!(s.outside_tree("agent:h/s/stray"));
        assert!(!s.in_tree("agent:h/s/stray"));
        // Reach the root and the pane is in the tree; a name that is not up is no pane.
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        s.apply(&role_led(
            "agent:h/s/stray",
            Level::Implementer,
            Some("agent:h/s/root"),
        ));
        assert!(s.in_tree("agent:h/s/stray"));
        assert!(!s.outside_tree("agent:h/s/stray"));
        assert!(!s.outside_tree("agent:h/s/ghost"));
        assert!(!s.in_tree("agent:h/s/ghost"));
        // A spawn record's lead is the same chain — and a requester pane that is itself
        // outside the fleet (no role, no spawn) acts for the coordinator: the spawn joins
        // the tree under it. `agent:h/s/a` here has no role and no spawn.
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let req = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(req)));
        s.apply(&req.into_event());
        assert!(s.in_tree("agent:h/s/dv-1"));
        // A requester WITH a role passes its own chain through: a dead end stays outside.
        let mut s2 = State::default();
        s2.apply(&role("agent:h/s/a", Level::Implementer));
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        s2.apply(&ev(ActorKind::Agent, Known::SpawnRequested(Box::new(req))).into_event());
        assert!(!s2.in_tree("agent:h/s/dv-1"));
        // A cycle in the chain never counts as reaching the root.
        let mut s = State::default();
        s.apply(&role_led(
            "agent:h/s/x",
            Level::Implementer,
            Some("agent:h/s/y"),
        ));
        s.apply(&role_led(
            "agent:h/s/y",
            Level::Implementer,
            Some("agent:h/s/x"),
        ));
        assert!(!s.in_tree("agent:h/s/x"));
    }

    fn ask_by(agent: &str, q: &str) -> Event {
        let mut e = ev(
            ActorKind::Agent,
            Known::AskRaised(AskRaised {
                question: q.into(),
                options: vec!["a".into(), "b".into(), "c".into()],
                recommendation: None,
                context: None,
                cause: None,
            }),
        )
        .task("task:p/1");
        e.actor.id = agent.into();
        e.into_event()
    }

    #[test]
    fn the_inbox_holds_only_lead_level_questions() {
        let mut s = State::default();
        for (agent, level) in [
            ("agent:h/s/impl", Level::Implementer),
            ("agent:h/s/il", Level::ImplementationLead),
            ("agent:h/s/dl", Level::DomainLead),
            ("agent:h/s/rc", Level::RootCoordinator),
        ] {
            s.apply(&role(agent, level));
            s.apply(&ask_by(agent, agent));
        }
        s.apply(&ask_by("agent:h/s/norole", "no role declared"));
        let by: Vec<_> = s.inbox().into_iter().map(|i| i.ask.by).collect();
        assert_eq!(
            by.len(),
            3,
            "implementer and role-less asks stay out: {by:?}"
        );
        assert!(
            !by.iter()
                .any(|b| b.ends_with("/impl") || b.ends_with("/norole"))
        );
        assert_eq!(
            s.asks.len(),
            5,
            "they are still open asks for everyone else"
        );
    }

    #[test]
    fn a_withdrawn_ask_leaves_the_open_asks_and_is_kept_with_its_reason() {
        let mut s = State::default();
        let ask = ask_by("agent:h/s/dl", "ship it?");
        let aid = ask.id.clone();
        s.apply(&ask);
        let mut w = ev(
            ActorKind::Agent,
            Known::AskWithdrawn(AskWithdrawn {
                reason: "merged already".into(),
            }),
        )
        .re(&aid);
        w.actor.id = "agent:h/s/dl".into();
        s.apply(&w.into_event());
        assert!(s.asks.is_empty(), "gone from the open asks");
        let w = &s.withdrawn[&aid];
        assert_eq!(w.reason, "merged already");
        assert_eq!(w.by, "agent:h/s/dl");
        assert_eq!(w.ask.question, "ship it?", "the ask itself is kept");

        // A withdrawn ask prunes like an answered one: 24 h after it was written.
        let mut late = ask_by("agent:h/s/dl", "later");
        late.ts = w.at + ANSWER_KEPT + chrono::Duration::seconds(1);
        s.apply(&late);
        assert!(!s.withdrawn.contains_key(&aid));
    }

    #[test]
    fn may_withdraw_is_the_asker_its_lead_chain_or_the_root() {
        let mut s = State::default();
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        s.apply(&role_led(
            "agent:h/s/lead",
            Level::DomainLead,
            Some("agent:h/s/root"),
        ));
        s.apply(&role_led(
            "agent:h/s/worker",
            Level::Implementer,
            Some("agent:h/s/lead"),
        ));
        let ask = ask_by("agent:h/s/worker", "ship it?");
        s.apply(&ask);
        let a = &s.asks[&ask.id];
        assert!(s.may_withdraw("agent:h/s/worker", a), "the asker");
        assert!(s.may_withdraw("agent:h/s/lead", a), "its lead");
        assert!(s.may_withdraw("agent:h/s/root", a), "the root");
        assert!(!s.may_withdraw("agent:h/s/other", a), "a stranger");
        assert!(!s.may_withdraw("agent:h/s/lead2", a), "off the chain");
    }

    #[test]
    fn an_answer_is_sent_then_acked_and_leaves_the_open_asks() {
        let mut s = State::default();
        s.apply(&role("agent:h/s/dl", Level::DomainLead));
        let ask = ask_by("agent:h/s/dl", "ship it?");
        let aid = ask.id.clone();
        s.apply(&ask);
        let mut msg = ev(
            ActorKind::Human,
            Known::MsgSent(MsgSent {
                to: "agent:h/s/dl".into(),
                kind: "ANSWER".into(),
                reference: aid.clone(),
                text: "b".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        msg.actor.id = "human:board".into();
        let mid = msg.id.clone();
        s.apply(&msg.into_event());
        let mut ans = ev(
            ActorKind::Human,
            Known::AskAnswered(AskAnswered {
                answer: "b".into(),
                approve: false,
                approves: None,
                msg: mid.clone(),
            }),
        )
        .re(&aid);
        ans.actor.id = "human:board".into();
        s.apply(&ans.into_event());
        assert!(s.asks.is_empty(), "an answered ask is no longer open");
        let item = &s.inbox()[0];
        assert_eq!(item.answer.as_ref().map(|a| a.answer.as_str()), Some("b"));
        assert_eq!(item.answer.as_ref().and_then(|a| a.acked), None, "sent");

        s.apply(
            &ev(
                ActorKind::Host,
                Known::MsgDelivered(MsgDelivered {
                    to: "agent:h/s/dl".into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: None,
                    ack: false,
                    session: None,
                }),
            )
            .re(&mid)
            .into_event(),
        );
        assert!(
            s.inbox()[0].answer.as_ref().unwrap().acked.is_some(),
            "acked"
        );
    }

    /// #548: the hub reads `agent.cleared` before any host writes it, so a rollback to it replays
    /// the log.
    #[test]
    fn agent_cleared_is_read() {
        let mut s = State::default();
        let cleared = Known::AgentCleared(AgentCleared {
            agent: "agent:h/s/a".into(),
        });
        let actor = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        s.apply(&Envelope::new(actor, "p", cleared).into_event());
        assert_eq!(s.unknown, 0);
    }

    #[test]
    fn unknown_events_are_counted_not_applied() {
        let mut v = serde_json::to_value(agent_ev(Known::TaskCreated(TaskCreated {
            title: "x".into(),
            url: None,
        })))
        .unwrap();
        v["type"] = "cost.spent".into();
        let e: Event = serde_json::from_value(v).unwrap();
        let s = State::fold([&e]);
        assert_eq!(s.unknown, 1);
        assert!(s.tasks.is_empty());
        assert_eq!(s.last.as_deref(), Some(e.id.as_str()));
    }

    #[test]
    fn newer_version_of_a_known_type_is_skipped() {
        let mut e = agent_ev(Known::TaskAssigned(TaskAssigned {
            expect: None,
            agent: "agent:h/s/a".into(),
            lead: None,
        }))
        .into_event();
        e.v = 2;
        let s = State::fold([&e]);
        assert_eq!(s.unknown, 1);
        assert_eq!(s.owner_of("task:p/1"), None);
    }

    #[test]
    fn reclaiming_a_finished_task_reopens_it() {
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/a".into(),
                lead: None,
            }))
            .into_event(),
        );
        s.apply(
            &agent_ev(Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }))
            .into_event(),
        );
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/b".into(),
                lead: None,
            }))
            .into_event(),
        );
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
        assert_eq!(s.owner_of("task:p/1"), Some("agent:h/s/b"));
    }

    #[test]
    fn a_claim_naming_an_old_attempt_does_not_reopen_a_finished_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let stale_claim = assign_ev(b, b).re(&first.id).into_event();
        let s = State::fold(&[first, done, stale_claim]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Completed);
        assert_eq!(s.owner_of("task:p/1"), None);
    }

    #[test]
    fn a_claim_without_the_close_does_not_reopen_a_finished_task() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let close = done.id.clone();
        let s = State::fold(&[first, done]);

        let stale_claim = assign_ev(b, b).into_event();
        assert_eq!(
            s.refuses_task_event(&stale_claim).as_deref(),
            Some("the reclaim must name the terminal state it reopens"),
            "a claim decided before the close must not reopen it"
        );
        let stale_claim = assign_ev(b, b).re("some-other-close").into_event();
        assert_eq!(
            s.refuses_task_event(&stale_claim).as_deref(),
            Some("the reclaim must name the terminal state it reopens")
        );

        let reclaim = assign_ev(b, b).re(&close).into_event();
        assert_eq!(s.refuses_task_event(&reclaim), None);
    }

    #[test]
    fn a_pre_attempt_foreign_orphan_sweep_still_folds_as_written() {
        let owner = "agent:h/s/a";
        let sweeper = "agent:h/s/sweeper";
        let assigned = assign_ev(owner, owner).into_event();
        let release = task_ev(
            sweeper,
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        )
        .into_event();
        let cancel = task_ev(
            sweeper,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Canceled,
            }),
        )
        .into_event();
        let s = State::fold(&[assigned, release, cancel]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Canceled);
        assert_eq!(s.owner_of("task:p/1"), None);
    }

    #[test]
    fn a_pre_attempt_reclaim_of_a_finished_task_still_folds_as_written() {
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let first = assign_ev(a, a).into_event();
        let done = task_ev(
            a,
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .re(&first.id)
        .into_event();
        let legacy_reclaim = assign_ev(b, b).into_event();
        let s = State::fold(&[first, done, legacy_reclaim]);
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
        assert_eq!(s.owner_of("task:p/1"), Some(b));
    }

    #[test]
    fn late_state_change_does_not_revive_a_downed_agent() {
        let a = "agent:h/s/a".to_string();
        let mut s = State::default();
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentDown(AgentDown {
                    agent: a.clone(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentState(AgentStateChanged {
                    agent: a,
                    state: AgentState::Working,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(s.agents.is_empty());
    }

    #[test]
    fn first_task_created_names_the_task() {
        let mut s = State::default();
        let created = |title: &str| {
            agent_ev(Known::TaskCreated(TaskCreated {
                title: title.into(),
                url: None,
            }))
            .into_event()
        };
        s.apply(&created("winner"));
        s.apply(&created("loser"));
        assert_eq!(s.tasks["task:p/1"].title, "winner");
    }

    #[test]
    fn a_finished_task_stays_finished_on_a_bare_state_event() {
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/a".into(),
                lead: None,
            }))
            .into_event(),
        );
        s.apply(
            &agent_ev(Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }))
            .into_event(),
        );
        s.apply(
            &agent_ev(Known::TaskState(TaskStateChanged {
                state: TaskState::Working,
            }))
            .into_event(),
        );
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Completed);
        assert_eq!(
            s.owner_of("task:p/1"),
            None,
            "a finished task has no live owner"
        );
    }

    #[test]
    fn deps_accumulate_per_task() {
        let created = agent_ev(Known::TaskCreated(TaskCreated {
            title: "t".into(),
            url: None,
        }))
        .into_event();
        let mut events = vec![created];
        events.extend((0..20).map(|i| {
            agent_ev(Known::DepAdded(Dep {
                on: format!("task:p/{i}"),
            }))
            .into_event()
        }));
        assert_eq!(State::fold(&events).tasks["task:p/1"].blocked_by.len(), 20);
    }

    #[test]
    fn a_retire_is_answered_once_and_only_by_the_host_it_names() {
        use crate::event::{RetireRequested, RetireResult};
        let mut s = State::default();
        let req = by(
            "agent:mac/s/me",
            Known::RetireRequested(RetireRequested {
                agent: "agent:kir/s/dv-1".into(),
                host: "kir".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        );
        let id = req.id.clone();
        s.apply(&req.into_event());
        assert!(s.retires[&id].open());
        let answer = |host: &str, ok: bool| {
            by(
                host,
                Known::RetireResult(RetireResult {
                    agent: "agent:kir/s/dv-1".into(),
                    ok,
                    outcome: None,
                    text: format!("from {host}"),
                }),
            )
            .re(&id)
            .into_event()
        };
        s.apply(&answer("host:mac", true));
        assert!(s.retires[&id].open(), "another host cannot answer");
        s.apply(&answer("host:kir", false));
        s.apply(&answer("host:kir", true));
        let r = s.retires[&id].closed().unwrap();
        assert!(
            r.0 == crate::event::RetireOutcome::Refused && r.1 == "from host:kir",
            "the first answer stands"
        );
    }

    #[test]
    fn a_merge_is_answered_once_and_only_by_the_host_it_names() {
        use crate::event::{MergeDone, MergeRequested, MergeResult};
        let mut s = State::default();
        let req = by(
            "agent:mac/s/me",
            Known::MergeRequested(MergeRequested {
                repo: "o/r".into(),
                pr: 7,
                sha: "abcdef1".into(),
                host: "box".into(),
                allow_pin_rewind: None,
                skip_review: None,
            }),
        );
        let id = req.id.clone();
        s.apply(&req.into_event());
        assert_eq!(s.merges[&id].by, "agent:mac/s/me");
        let answer = |host: &str, ok: bool| {
            by(
                host,
                Known::MergeResult(MergeResult {
                    ok,
                    text: format!("from {host}"),
                }),
            )
            .re(&id)
            .into_event()
        };
        s.apply(&answer("host:mac", true));
        assert!(s.merges[&id].result.is_none(), "another host cannot answer");
        s.apply(&answer("host:box", false));
        s.apply(&answer("host:box", true));
        let r = s.merges[&id].result.as_ref().unwrap();
        assert!(
            !r.ok && r.text == "from host:box",
            "the first answer stands"
        );
        let before = s.clone();
        s.apply(
            &by(
                "host:box",
                Known::MergeDone(MergeDone {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: "a".repeat(40),
                    commit: None,
                    skip_review: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(
            s.merges, before.merges,
            "merge.done is a record in the log only"
        );
    }

    #[test]
    fn an_answered_ok_merge_outlives_the_prune_while_its_pr_lifecycle_is_open() {
        use crate::event::{MergeDone, MergeRequested, MergeResult};
        let t0 = "2026-12-06T10:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut s = State::default();
        let mut req = by(
            "agent:mac/s/me",
            Known::MergeRequested(MergeRequested {
                repo: "o/r".into(),
                pr: 7,
                sha: "a".repeat(40),
                host: "box".into(),
                allow_pin_rewind: None,
                skip_review: None,
            }),
        )
        .into_event();
        req.ts = t0;
        let id = req.id.clone();
        s.apply(&req);
        let mut result = by(
            "host:box",
            Known::MergeResult(MergeResult {
                ok: true,
                text: "merge issued".into(),
            }),
        )
        .re(&id)
        .into_event();
        result.ts = t0 + chrono::Duration::minutes(1);
        s.apply(&result);
        let tick = |at: DateTime<Utc>| {
            let mut e = by(
                "host:box",
                Known::MergeResult(MergeResult {
                    ok: false,
                    text: "unrelated".into(),
                }),
            )
            .re("no-such-request")
            .into_event();
            e.ts = at;
            e
        };
        s.apply(&tick(t0 + chrono::Duration::hours(25)));
        assert!(
            s.merges.contains_key(&id),
            "an issued merge is still the watcher evidence while the PR is open"
        );
        let mut done = by(
            "host:box",
            Known::MergeDone(MergeDone {
                repo: "o/r".into(),
                pr: 7,
                sha: "a".repeat(40),
                commit: Some("m".into()),
                skip_review: None,
            }),
        )
        .into_event();
        done.ts = t0 + chrono::Duration::hours(26);
        s.apply(&done);
        s.apply(&tick(t0 + chrono::Duration::hours(51)));
        assert!(
            !s.merges.contains_key(&id),
            "the terminal lifecycle no longer needs the request record"
        );
    }

    #[test]
    fn a_tree_sweep_is_answered_once_and_only_by_the_host_it_names() {
        let mut s = State::default();
        let req = by(
            "host:mac",
            Known::TreesRequested(TreesRequested {
                agent: "agent:mac/s/dv-1".into(),
                host: "box".into(),
                repo: "o/r".into(),
            }),
        );
        let id = req.id.clone();
        s.apply(&req.into_event());
        assert_eq!(s.sweeps[&id].request.host, "box");
        let answer = |host: &str, text: &str| {
            by(
                host,
                Known::TreesResult(TreesResult {
                    agent: "agent:mac/s/dv-1".into(),
                    ok: true,
                    text: text.into(),
                }),
            )
            .re(&id)
            .into_event()
        };
        s.apply(&answer("host:mac", "mac"));
        assert!(s.sweeps[&id].result.is_none(), "another host cannot answer");
        s.apply(&answer("host:box", "first"));
        s.apply(&answer("host:box", "second"));
        assert_eq!(s.sweeps[&id].result.as_ref().unwrap().text, "first");
    }

    fn by(id: &str, body: Known) -> Envelope<Known> {
        let kind = if id.starts_with("host:") {
            ActorKind::Host
        } else {
            ActorKind::Agent
        };
        let actor = Actor {
            kind,
            id: id.into(),
        };
        Envelope::new(actor, "p", body)
    }

    fn queue_ev(host: &str, target: &str) -> Known {
        Known::SpawnQueued(SpawnQueued {
            target: target.into(),
            args: vec![target.into()],
            host: host.into(),
            dir: "/w".into(),
            reason: "host box is over its spawn limits: load".into(),
        })
    }

    fn unqueue_ev(outcome: Unqueued) -> Known {
        Known::SpawnUnqueued(SpawnUnqueued {
            outcome,
            detail: String::new(),
        })
    }

    fn queue_phase(s: &State, id: &str) -> crate::queued::Phase {
        s.queued[id].phase.clone()
    }

    /// A minimal `spawn.requested` body — what the queue retry re-issues.
    fn spawn_req() -> Known {
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:box/s/dv-1", "host": "box", "session": "s",
            "repo": "r", "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        Known::SpawnRequested(Box::new(request))
    }

    #[test]
    fn a_queued_spawn_waits_until_its_host_starts_it_or_its_requester_drops_it() {
        let mut s = State::default();
        let (a, b) = (
            by("agent:box/s/lead", queue_ev("box", "o/r#7")),
            by("agent:box/s/lead", queue_ev("box", "o/r#7")),
        );
        let (ia, ib) = (a.id.clone(), b.id.clone());
        s.apply(&a.into_event());
        s.apply(&b.into_event());
        assert_eq!(s.queued[&ia].by, "agent:box/s/lead");
        assert_eq!(s.queued.len(), 2);
        assert_eq!(
            queue_phase(&s, &ia),
            crate::queued::Phase::Waiting { tries: 0 }
        );
        // Only its host ends it; only its requester drops it.
        s.apply(
            &by("host:other", unqueue_ev(Unqueued::Started))
                .re(&ia)
                .into_event(),
        );
        s.apply(
            &by("agent:box/s/x", unqueue_ev(Unqueued::Dropped))
                .re(&ia)
                .into_event(),
        );
        s.apply(
            &by("host:box", unqueue_ev(Unqueued::Dropped))
                .re(&ib)
                .into_event(),
        );
        assert_eq!(s.queued.len(), 2, "{:?}", s.queued.keys());
        s.apply(
            &by("host:box", unqueue_ev(Unqueued::Started))
                .re(&ia)
                .into_event(),
        );
        s.apply(
            &by("agent:box/s/lead", unqueue_ev(Unqueued::Dropped))
                .re(&ib)
                .into_event(),
        );
        assert!(
            matches!(
                queue_phase(&s, &ia),
                crate::queued::Phase::Left {
                    outcome: Unqueued::Started,
                    ..
                }
            ),
            "{:?}",
            s.queued[&ia].phase
        );
        assert!(
            matches!(
                queue_phase(&s, &ib),
                crate::queued::Phase::Left {
                    outcome: Unqueued::Dropped,
                    ..
                }
            ),
            "{:?}",
            s.queued[&ib].phase
        );
    }

    /// A `spawn.requested` naming the entry in `re` is the start: it closes the entry itself,
    /// so a host that stops after writing it never retries the entry a second time.
    #[test]
    fn a_queue_request_closes_the_entry_it_names_and_a_second_is_refused() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        let retry = by(
            "host:box",
            Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
        );
        let retry_at = retry.ts;
        s.apply(&retry.re(&iq).into_event());
        assert_eq!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Trying {
                attempt: 1,
                at: retry_at
            }
        );
        let req = by("agent:box/s/lead", spawn_req()).re(&iq);
        let ir = req.id.clone();
        s.apply(&req.into_event());
        assert!(s.spawns.contains_key(&ir));
        assert!(
            matches!(
                queue_phase(&s, &iq),
                crate::queued::Phase::Left {
                    outcome: Unqueued::Started,
                    spawn: Some(spawn),
                    ..
                } if spawn == ir
            ),
            "{:?}",
            s.queued[&iq].phase
        );
        // A second request for the entry never existed: no spawn record, the outcome stands.
        let req2 = by("agent:box/s/lead", spawn_req()).re(&iq);
        let ir2 = req2.id.clone();
        s.apply(&req2.into_event());
        assert!(!s.spawns.contains_key(&ir2));
        // And a drop after the start is refused too.
        s.apply(
            &by("agent:box/s/lead", unqueue_ev(Unqueued::Dropped))
                .re(&iq)
                .into_event(),
        );
        assert!(matches!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Left {
                outcome: Unqueued::Started,
                ..
            }
        ));
    }

    /// The drop-vs-start race: whichever folds first wins. A drop that beats the request makes
    /// the request not exist — a dropped spawn cannot start.
    #[test]
    fn a_drop_that_folded_first_refuses_the_retry_request() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        s.apply(
            &by(
                "host:box",
                Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
            )
            .re(&iq)
            .into_event(),
        );
        s.apply(
            &by("agent:box/s/lead", unqueue_ev(Unqueued::Dropped))
                .re(&iq)
                .into_event(),
        );
        assert!(matches!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Left {
                outcome: Unqueued::Dropped,
                ..
            }
        ));
        let req = by("agent:box/s/lead", spawn_req()).re(&iq);
        let ir = req.id.clone();
        s.apply(&req.into_event());
        assert!(!s.spawns.contains_key(&ir), "a dropped spawn never starts");
    }

    /// Only the entry's requester starts it; only its host claims it.
    #[test]
    fn a_strangers_request_or_claim_moves_no_queue_entry() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        for who in ["host:other", "agent:box/s/lead"] {
            s.apply(
                &by(
                    who,
                    Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
                )
                .re(&iq)
                .into_event(),
            );
        }
        let req = by("agent:box/s/other", spawn_req()).re(&iq);
        let ir = req.id.clone();
        s.apply(&req.into_event());
        assert_eq!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Waiting { tries: 0 }
        );
        assert!(!s.spawns.contains_key(&ir));
    }

    /// The retry's `decide` may reroute: the request starts whichever host it names, and the
    /// retrying host's `started` (kept for older hubs) never stands in for the request.
    #[test]
    fn a_rerouted_retry_starts_and_only_its_request_says_started() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        s.apply(
            &by(
                "host:box",
                Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
            )
            .re(&iq)
            .into_event(),
        );
        // The fallback folds first (the request is still spooled): it must not close it.
        s.apply(
            &by("host:box", unqueue_ev(Unqueued::Started))
                .re(&iq)
                .into_event(),
        );
        assert!(queue_phase(&s, &iq).open(), "{:?}", queue_phase(&s, &iq));
        let mut rerouted = spawn_req();
        if let Known::SpawnRequested(r) = &mut rerouted {
            r.host = "other".into();
        }
        let req = by("agent:box/s/lead", rerouted).re(&iq);
        let ir = req.id.clone();
        s.apply(&req.into_event());
        assert_eq!(s.spawns[&ir].request.host, "other");
        assert!(matches!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Left {
                outcome: Unqueued::Started,
                spawn: Some(_),
                ..
            }
        ));
    }

    /// The retry's request may fold before its entry: it starts the entry on replay, unless
    /// an older drop replays first.
    #[test]
    fn a_request_before_its_entry_replays_in_time_order() {
        for dropped in [false, true] {
            let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
            let iq = q.id.clone();
            let drop_ = by("agent:box/s/lead", unqueue_ev(Unqueued::Dropped))
                .re(&iq)
                .into_event();
            let mut req = by("agent:box/s/lead", spawn_req()).re(&iq).into_event();
            req.ts = drop_.ts + chrono::Duration::seconds(1);
            let mut s = State::default();
            // Folded newest first: only the replay's sort puts the drop ahead.
            s.apply(&req);
            if dropped {
                s.apply(&drop_);
            }
            assert!(s.spawns.is_empty(), "it waits for its entry");
            s.apply(&q.into_event());
            assert_eq!(s.spawns.contains_key(&req.id), !dropped);
        }
    }

    /// A log from before tells named their entry: the close after one is already told.
    #[test]
    fn a_tell_without_re_covers_the_close_that_follows_it() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        s.apply(
            &by(
                "host:box",
                Known::MsgSent(MsgSent {
                    to: "agent:box/s/lead".into(),
                    kind: "SPAWN-FAILED".into(),
                    reference: "o/r#7".into(),
                    text: "nope".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event(),
        );
        s.apply(
            &by("host:box", unqueue_ev(Unqueued::Expired))
                .re(&iq)
                .into_event(),
        );
        assert!(matches!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Left { told: true, .. }
        ));
    }

    /// A retry claim or an outcome that folds before its `spawn.queued` (a merge is not
    /// causal) waits and replays when the entry arrives, writer check included.
    #[test]
    fn a_queue_event_before_the_entry_waits_for_it() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        // A retry claim, a foreign host's outcome and the host's own all arrive early.
        let retry = by(
            "host:box",
            Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
        )
        .re(&iq);
        // Older than the host's own: it would win if the replay skipped the writer check.
        let wrong = by("host:other", unqueue_ev(Unqueued::Expired)).re(&iq);
        let fail = by("host:box", unqueue_ev(Unqueued::Failed)).re(&iq);
        s.apply(&retry.into_event());
        s.apply(&fail.into_event());
        s.apply(&wrong.into_event());
        s.apply(&q.into_event());
        assert!(!s.early_queue_events.contains_key(&iq));
        assert!(
            matches!(
                queue_phase(&s, &iq),
                crate::queued::Phase::Left {
                    outcome: Unqueued::Failed,
                    ..
                }
            ),
            "{:?}",
            s.queued[&iq].phase
        );
    }

    /// A `Failed`/`Expired` close is owed its tell: `told` flips only when the host's
    /// `SPAWN-FAILED` naming the entry folds, not before.
    #[test]
    fn a_failed_close_is_owed_its_tell_until_the_tell_folds() {
        let mut s = State::default();
        let q = by("agent:box/s/lead", queue_ev("box", "o/r#7"));
        let iq = q.id.clone();
        s.apply(&q.into_event());
        s.apply(
            &by("host:box", unqueue_ev(Unqueued::Failed))
                .re(&iq)
                .into_event(),
        );
        let untold = |s: &State| {
            matches!(
                queue_phase(s, &iq),
                crate::queued::Phase::Left {
                    outcome: Unqueued::Failed,
                    told: false,
                    ..
                }
            )
        };
        assert!(untold(&s));
        // Another host's or an agent's SPAWN-FAILED does not mark it.
        let tell = |actor: &str| {
            by(
                actor,
                Known::MsgSent(MsgSent {
                    to: "agent:box/s/lead".into(),
                    kind: "SPAWN-FAILED".into(),
                    reference: "o/r#7".into(),
                    text: "nope".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .re(&iq)
            .into_event()
        };
        s.apply(&tell("host:other"));
        s.apply(&tell("agent:box/s/lead"));
        assert!(untold(&s));
        s.apply(&tell("host:box"));
        assert!(matches!(
            queue_phase(&s, &iq),
            crate::queued::Phase::Left {
                outcome: Unqueued::Failed,
                told: true,
                ..
            }
        ));
    }

    /// `Left` entries are the proof of the outcome for SPAWN_KEPT, then they prune; an open
    /// entry never does.
    #[test]
    fn a_left_queue_entry_prunes_a_day_after_it_closed() {
        let t0 = "2026-12-14T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut s = State::default();
        let (q, w) = (
            by("agent:box/s/lead", queue_ev("box", "o/r#7")),
            by("agent:box/s/lead", queue_ev("box", "o/r#8")),
        );
        let (iq, iw) = (q.id.clone(), w.id.clone());
        for ev in [q, w] {
            let mut ev = ev.into_event();
            ev.ts = t0;
            s.apply(&ev);
        }
        let mut drop_ = by("agent:box/s/lead", unqueue_ev(Unqueued::Dropped))
            .re(&iq)
            .into_event();
        drop_.ts = t0 + chrono::Duration::hours(2);
        s.apply(&drop_);
        // A Waiting entry past MAX_WAIT is `due`'s to expire, not the pruner's.
        let mut tick = by(
            "host:box",
            Known::SpawnRetry(crate::event::SpawnRetry { attempt: 1 }),
        )
        .re(&iw)
        .into_event();
        tick.ts = t0 + chrono::Duration::hours(27);
        s.apply(&tick);
        assert!(
            !s.queued.contains_key(&iq),
            "Left pruned a day after closing"
        );
        assert!(
            matches!(
                queue_phase(&s, &iw),
                crate::queued::Phase::Trying { attempt: 1, .. }
            ),
            "an open entry is never pruned"
        );
    }

    fn update_result(host: &str, commit: &str) -> Known {
        Known::UpdateResult(UpdateResult {
            host: host.into(),
            ok: true,
            commit: Some(commit.into()),
            error: None,
        })
    }

    #[test]
    fn a_host_reports_when_its_process_started() {
        let mut s = State::default();
        let health = |uptime_s: Option<u64>| {
            ev(
                ActorKind::Host,
                Known::HostHealth(Box::new(HostHealth {
                    host: "h".into(),
                    disk_free: 1,
                    disk_total: 2,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    commit: None,
                    behind_since: None,
                    stats: uptime_s.map(|u| HostStats {
                        uptime_s: u,
                        ..HostStats::default()
                    }),
                })),
            )
            .into_event()
        };
        let e = health(Some(600));
        s.apply(&e);
        assert_eq!(
            s.hosts["h"].started,
            Some(e.ts - chrono::Duration::seconds(600))
        );
        s.apply(&health(None));
        assert_eq!(s.hosts["h"].started, None, "an old host says nothing");
    }

    #[test]
    fn an_update_request_remembers_the_one_host_it_asks() {
        let mut s = State::default();
        let ask = |host: Option<&str>| {
            ev(
                ActorKind::Host,
                Known::UpdateRequested(UpdateRequested {
                    host: host.map(String::from),
                    target: None,
                }),
            )
            .into_event()
        };
        let (all, one) = (ask(None), ask(Some("h")));
        s.apply(&all);
        s.apply(&one);
        assert_eq!(s.updates[&all.id].host, None);
        assert_eq!(s.updates[&one.id].host.as_deref(), Some("h"));
    }

    #[test]
    fn each_host_answers_its_own_update_once_and_the_request_is_pruned_after_a_day() {
        let req = by(
            "agent:h/s/a",
            Known::UpdateRequested(UpdateRequested::default()),
        );
        let id = req.id.clone();
        let mut s = State::default();
        s.apply(&req.into_event());
        assert_eq!(s.updates[&id].by, "agent:h/s/a");
        assert!(s.updates[&id].results.is_empty());
        // another host may not answer for h1
        let forged = by("host:h2", update_result("h1", "bad")).re(&id);
        s.apply(&forged.into_event());
        assert!(s.updates[&id].results.is_empty());
        for (actor, host, commit) in [("h1", "h1", "abc"), ("h1", "h1", "x"), ("h2", "h2", "def")] {
            let e = by(&format!("host:{actor}"), update_result(host, commit)).re(&id);
            s.apply(&e.into_event());
        }
        let got: Vec<_> = s.updates[&id]
            .results
            .iter()
            .map(|(h, r)| (h.as_str(), r.commit().unwrap()))
            .collect();
        assert_eq!(
            got,
            [("h1", "abc"), ("h2", "def")],
            "the first answer stands"
        );
        let mut late = by("host:h1", update_result("h1", "x")).re("other");
        late.ts += UPDATE_KEPT + chrono::Duration::seconds(1);
        s.apply(&late.into_event());
        assert!(s.updates.is_empty(), "pruned a day after the request");
    }

    #[test]
    fn an_old_shape_request_and_answer_parse_strictly_and_fold() {
        let req = by(
            "host:h",
            Known::UpdateRequested(UpdateRequested {
                host: Some("h".into()),
                target: None,
            }),
        );
        let id = req.id.clone();
        let mut wire =
            serde_json::to_value(by("host:h", update_result("h", "abc")).re(&id)).unwrap();
        // The literal old writer's data, and the combination its reader also took.
        for (data, want) in [
            (
                serde_json::json!({"host": "h", "ok": true, "commit": "abc"}),
                Some("abc"),
            ),
            (serde_json::json!({"host": "h", "ok": true}), None),
        ] {
            wire["data"] = data;
            let mut s = State::default();
            s.apply(&req.clone().into_event());
            s.apply(&crate::event::parse_strict(&wire).unwrap().into_event());
            let got = &s.updates[&id].results["h"];
            assert!(got.ok());
            assert_eq!(got.commit(), want);
        }
    }

    #[test]
    fn update_answers_in_state_keep_the_shape_old_binaries_read() {
        let u = Update {
            by: "host:h".into(),
            since: Utc::now(),
            host: None,
            results: [(
                "h".to_string(),
                HostUpdate::Failed {
                    commit: Some("aaa".into()),
                    error: Some("boom".into()),
                },
            )]
            .into(),
        };
        let wire = serde_json::to_value(&u).unwrap();
        assert_eq!(
            wire["results"]["h"],
            serde_json::json!({"host": "h", "ok": false, "commit": "aaa", "error": "boom"})
        );
        assert_eq!(serde_json::from_value::<Update>(wire).unwrap(), u);
    }

    #[test]
    fn an_update_request_for_one_host_refuses_another_hosts_answer() {
        let req = by(
            "host:h",
            Known::UpdateRequested(UpdateRequested {
                host: Some("h".into()),
                target: None,
            }),
        );
        let id = req.id.clone();
        let mut s = State::default();
        s.apply(&req.into_event());
        let answer = by("host:other", update_result("other", "abc")).re(&id);
        s.apply(&answer.into_event());
        assert!(
            s.updates[&id].results.is_empty(),
            "a request for h does not take other's answer"
        );
    }

    #[test]
    fn a_disk_sweep_ask_is_answered_once_by_the_host_it_names_and_pruned_after_a_day() {
        use crate::event::{SweepRequested, SweepResult};
        let answer = |h: &str, r: &str| {
            Known::SweepResult(SweepResult {
                host: h.into(),
                report: r.into(),
            })
        };
        let req = by(
            "agent:h/s/a",
            Known::SweepRequested(SweepRequested {
                host: Some("h1".into()),
            }),
        );
        let id = req.id.clone();
        let mut s = State::default();
        s.apply(&req.into_event());
        assert_eq!(s.disk_sweeps[&id].by, "agent:h/s/a");
        assert_eq!(s.disk_sweeps[&id].host.as_deref(), Some("h1"));
        let forged = by("host:h2", answer("h1", "bad")).re(&id);
        s.apply(&forged.into_event());
        assert!(
            s.disk_sweeps[&id].results.is_empty(),
            "another host may not answer for h1"
        );
        for r in ["freed 1.0 GB", "again"] {
            s.apply(&by("host:h1", answer("h1", r)).re(&id).into_event());
        }
        assert_eq!(
            s.disk_sweeps[&id].results["h1"].report, "freed 1.0 GB",
            "first answer stands"
        );
        let mut late = by("host:h1", answer("h1", "x")).re("other");
        late.ts += UPDATE_KEPT + chrono::Duration::seconds(1);
        s.apply(&late.into_event());
        assert!(s.disk_sweeps.is_empty(), "pruned a day after the request");
    }

    #[test]
    fn a_failed_update_outlives_the_day_while_its_host_runs_the_commit_it_failed_on() {
        let mut s = State::default();
        let health = |commit: &str, plus: i64| {
            let mut e = ev(
                ActorKind::Host,
                Known::HostHealth(Box::new(HostHealth {
                    host: "h".into(),
                    disk_free: 1,
                    disk_total: 2,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    commit: Some(commit.into()),
                    behind_since: None,
                    stats: None,
                })),
            );
            e.ts += chrono::Duration::seconds(plus);
            e.into_event()
        };
        let req = by("host:h", Known::UpdateRequested(UpdateRequested::default()));
        let id = req.id.clone();
        s.apply(&req.into_event());
        s.apply(&health("aaa", 1));
        let mut fail = ev(
            ActorKind::Host,
            Known::UpdateResult(UpdateResult {
                host: "h".into(),
                ok: false,
                commit: Some("aaa".into()),
                error: Some("boom".into()),
            }),
        )
        .re(&id);
        fail.ts += chrono::Duration::seconds(2);
        s.apply(&fail.into_event());
        // A day and a bit later the host still runs aaa: kept.
        s.apply(&health("aaa", UPDATE_KEPT.num_seconds() + 60));
        assert_eq!(s.updates.len(), 1, "kept while on aaa");
        // It moved on: pruned.
        s.apply(&health("bbb", UPDATE_KEPT.num_seconds() + 120));
        assert!(s.updates.is_empty(), "history once it runs another commit");
    }

    #[test]
    fn only_the_newest_failed_update_per_host_outlives_the_day() {
        let mut s = State::default();
        let health = |plus: i64| {
            let mut e = ev(
                ActorKind::Host,
                Known::HostHealth(Box::new(HostHealth {
                    host: "h".into(),
                    disk_free: 1,
                    disk_total: 2,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    commit: Some("aaa".into()),
                    behind_since: None,
                    stats: None,
                })),
            );
            e.ts += chrono::Duration::seconds(plus);
            e.into_event()
        };
        s.apply(&health(1));
        let mut ids = Vec::new();
        for hour in [0, 2] {
            let mut req = by("host:h", Known::UpdateRequested(UpdateRequested::default()));
            req.ts += chrono::Duration::hours(hour);
            ids.push(req.id.clone());
            s.apply(&req.into_event());
            let mut fail = ev(
                ActorKind::Host,
                Known::UpdateResult(UpdateResult {
                    host: "h".into(),
                    ok: false,
                    commit: Some("aaa".into()),
                    error: Some("no".into()),
                }),
            )
            .re(&ids[ids.len() - 1]);
            fail.ts += chrono::Duration::hours(hour) + chrono::Duration::seconds(1);
            s.apply(&fail.into_event());
        }
        // 23 h after the first: both fit the day.
        s.apply(&health(23 * 3600));
        assert_eq!(s.updates.len(), 2);
        // 25 h after the first: past the day and not the newest, so gone; the second stays.
        s.apply(&health(25 * 3600));
        assert_eq!(s.updates.keys().collect::<Vec<_>>(), [&ids[1]]);
        // 30 h after the first, 28 h after the second: kept as the newest failure on aaa.
        s.apply(&health(30 * 3600));
        assert_eq!(s.updates.keys().collect::<Vec<_>>(), [&ids[1]]);
    }

    #[test]
    fn the_newest_failure_is_kept_per_host_and_only_one_on_the_hosts_current_commit() {
        let trigger = ev(
            ActorKind::Host,
            Known::HostHealth(Box::new(HostHealth {
                host: "other".into(),
                disk_free: 1,
                disk_total: 2,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                stats: None,
            })),
        )
        .into_event();
        let now = trigger.ts;
        let host = |commit: &str| Host {
            disk_free: 50_000_000_000,
            disk_total: 100_000_000_000,
            agents: 0,
            machine: None,
            disk: None,
            repos: Vec::new(),
            claude_untrusted: None,
            commit: Some(commit.into()),
            behind_since: None,
            ts: now,
            started: None,
        };
        let res = |h: &str, ok: bool, commit: Option<&str>| {
            let r = if ok {
                HostUpdate::Updated {
                    commit: Some(commit.unwrap_or("abc1234").to_string()),
                }
            } else {
                HostUpdate::Failed {
                    commit: commit.map(String::from),
                    error: Some("no".to_string()),
                }
            };
            (h.to_string(), r)
        };
        let up = |hours: i64, results: Vec<(String, HostUpdate)>| Update {
            by: "host:x".into(),
            since: now - chrono::Duration::hours(hours),
            host: None,
            results: results.into_iter().collect(),
        };
        let mut s = State::default();
        s.hosts.insert("a".into(), host("aaa"));
        s.hosts.insert("b".into(), host("bbb"));
        // Each host's newest failure on its own commit survives; each older one goes.
        s.updates
            .insert("a-old".into(), up(60, vec![res("a", false, Some("aaa"))]));
        s.updates
            .insert("a-new".into(), up(40, vec![res("a", false, Some("aaa"))]));
        s.updates
            .insert("b-old".into(), up(70, vec![res("b", false, Some("bbb"))]));
        s.updates
            .insert("b-new".into(), up(50, vec![res("b", false, Some("bbb"))]));
        // One update failing on both hosts stays while either needs it.
        s.updates.insert(
            "both".into(),
            up(
                30,
                vec![res("a", false, Some("aaa")), res("b", false, Some("bbb"))],
            ),
        );
        // A newer one that failed on another commit, or succeeded, does not displace the
        // newest failure on the commit the host runs.
        s.updates.insert(
            "a-elsewhere".into(),
            up(26, vec![res("a", false, Some("zzz"))]),
        );
        s.updates
            .insert("a-ok".into(), up(25, vec![res("a", true, Some("aaa"))]));
        s.updates.insert("fresh".into(), up(1, vec![]));
        s.apply(&trigger);
        let mut left: Vec<&str> = s.updates.keys().map(String::as_str).collect();
        left.sort();
        assert_eq!(left, ["both", "fresh"], "{left:?}");
    }

    #[test]
    fn a_later_success_ends_the_retention_of_an_older_failure() {
        let trigger = ev(
            ActorKind::Host,
            Known::HostHealth(Box::new(HostHealth {
                host: "a".into(),
                disk_free: 1,
                disk_total: 2,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: Some("aaa".into()),
                behind_since: None,
                stats: None,
            })),
        )
        .into_event();
        let now = trigger.ts;
        let answer = |hours: i64, ok: bool| Update {
            by: "host:x".into(),
            since: now - chrono::Duration::hours(hours),
            host: None,
            results: [(
                "a".to_string(),
                if ok {
                    HostUpdate::Updated {
                        commit: Some("aaa".to_string()),
                    }
                } else {
                    HostUpdate::Failed {
                        commit: Some("aaa".to_string()),
                        error: Some("no".to_string()),
                    }
                },
            )]
            .into(),
        };
        let mut s = State::default();
        s.updates.insert("failed".into(), answer(40, false));
        s.updates.insert("current".into(), answer(30, true));
        s.apply(&trigger);
        assert!(
            s.updates.is_empty(),
            "cleared by the later success: {:?}",
            s.updates.keys()
        );
        // The other way round, the failure is the newest answer and stays.
        s.updates.insert("current".into(), answer(40, true));
        s.updates.insert("failed".into(), answer(30, false));
        s.apply(&trigger);
        assert_eq!(s.updates.keys().collect::<Vec<_>>(), ["failed"]);
    }

    #[test]
    fn host_health_carries_the_commit() {
        let health = Known::HostHealth(Box::new(HostHealth {
            host: "h1".into(),
            disk_free: 1,
            disk_total: 2,
            agents: 0,
            machine: Some(MachineStats {
                load1: 1.0,
                load5: 2.0,
                load15: 3.0,
                cores: 8,
                memory_used: 4_000_000_000,
                memory_total: 8_000_000_000,
                swap_used: 0,
                swap_total: 0,
            }),
            disk: Some(DiskReport {
                sampled_at: Utc::now(),
                breakdown_at: None,
                breakdown: vec![DiskEntry {
                    root: "home".into(),
                    path: "/u/big".into(),
                    bytes: 9,
                    agent: None,
                }],
            }),
            repos: vec!["o/r".into()],
            claude_untrusted: None,
            stats: None,
            commit: Some("abc".into()),
            behind_since: None,
        }));
        let mut s = State::default();
        s.apply(&by("host:h1", health).into_event());
        let h = &s.hosts["h1"];
        assert_eq!(h.commit.as_deref(), Some("abc"));
        assert_eq!(h.machine.as_ref().map(|m| m.cores), Some(8));
        assert_eq!(h.disk_breakdown(1), vec!["/u/big 0.0 GB".to_string()]);
        assert_eq!(h.repos, vec!["o/r".to_string()]);
    }

    #[test]
    fn a_status_report_older_than_six_hours_is_stale_and_any_tell_but_a_dead_letter_expires_at_a_day()
     {
        let now = Utc::now();
        let msg = |kind: &str, ago: i64| Msg {
            from: "agent:h/s/a".into(),
            to: "coordinator".into(),
            kind: kind.into(),
            reference: "x#1".into(),
            text: "t".into(),
            since: now - chrono::Duration::hours(ago),
        };
        for k in ["MERGED", "DONE", "RETIRE", "OPEN", "FIX"] {
            assert!(msg(k, 5).stale(now).is_none(), "{k} at 5h is still news");
            assert!(msg(k, 7).stale(now).unwrap().contains("7h ago"), "{k}");
        }
        assert!(
            !msg(DEADLETTER, 100).expired(now),
            "a dead letter waits for the coordinator"
        );
        for k in ["BLOCKED", "ASK", "FYI"] {
            assert!(msg(k, 30).stale(now).is_none(), "{k} is never stale");
            assert!(!msg(k, 23).expired(now), "{k} at 23h still rings");
            assert!(msg(k, 25).expired(now), "{k}");
        }
    }
    #[test]
    fn a_rename_moves_the_role_and_the_leads_that_name_it() {
        let role = |agent: &str, level, lead: Option<&str>| {
            ev(
                ActorKind::Agent,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: agent.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        s.apply(&role("agent:h/s/w1:p1", Level::RootCoordinator, None));
        s.apply(&role(
            "agent:h/s/lead",
            Level::DomainLead,
            Some("agent:h/s/w1:p1"),
        ));
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRenamed(AgentRenamed {
                    agent: "agent:h/s/coordinator".into(),
                    pane: "w1:p1".into(),
                    from: Some("agent:h/s/w1:p1".into()),
                    rule: "t".into(),
                }),
            )
            .into_event(),
        );
        assert!(!s.roles.contains_key("agent:h/s/w1:p1"));
        assert_eq!(
            s.roles["agent:h/s/coordinator"].level,
            Level::RootCoordinator
        );
        assert_eq!(
            s.roles["agent:h/s/lead"].lead.as_deref(),
            Some("agent:h/s/coordinator"),
            "#268"
        );
        // A newer role already on the new id is not overwritten by the moved one.
        let mut newer = role("agent:h/s/x", Level::DomainLead, None);
        newer.ts += chrono::Duration::hours(1);
        s.apply(&role("agent:h/s/p9", Level::Implementer, None));
        s.apply(&newer);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentRenamed(AgentRenamed {
                    agent: "agent:h/s/x".into(),
                    pane: "p9".into(),
                    from: Some("agent:h/s/p9".into()),
                    rule: "t".into(),
                }),
            )
            .into_event(),
        );
        assert_eq!(s.roles["agent:h/s/x"].level, Level::DomainLead);
    }

    /// A `READY` tell naming the PR, as an implementer reports it.
    fn ready_by(agent: &str, repo: &str, pr: u64, sha: &str) -> Event {
        let mut e = ev(
            ActorKind::Agent,
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: "READY".into(),
                reference: format!("{repo}#{pr}"),
                text: format!("gates green at {sha}"),
                closes: Vec::new(),
                group: None,
            }),
        );
        e.actor.id = agent.into();
        e.into_event()
    }

    fn verdict_by(agent: &str, verdict: crate::event::Verdict, sha: &str) -> Event {
        verdict_at(agent, "o/r", verdict, sha)
    }

    fn verdict_at(agent: &str, repo: &str, verdict: crate::event::Verdict, sha: &str) -> Event {
        let mut e = ev(
            ActorKind::Agent,
            Known::ReviewVerdict(ReviewVerdict {
                repo: repo.into(),
                pr: 7,
                sha: sha.into(),
                verdict,
                at_head: None,
            }),
        );
        e.actor.id = agent.into();
        e.into_event()
    }

    fn ready_verdict(sha: &str) -> ReviewVerdict {
        ReviewVerdict {
            repo: "o/r".into(),
            pr: 7,
            sha: sha.into(),
            verdict: crate::event::Verdict::Ready,
            at_head: None,
        }
    }

    #[test]
    fn a_verdict_events_at_head_reaches_the_fold() {
        let (old, new) = (
            "0123456789abcdef0123456789abcdef01234567",
            "ffffffffffffffffffffffffffffffffffffffff",
        );
        let lead = "agent:h/s/lead";
        let mut s = State::default();
        s.apply(&role(lead, Level::DomainLead));
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, old));
        s.apply(&verdict_by(lead, crate::event::Verdict::Ready, old));
        let mut e = verdict_by(lead, crate::event::Verdict::Ready, new);
        let crate::event::Body::Known(Known::ReviewVerdict(d)) = &mut e.body else {
            panic!("not a verdict")
        };
        d.at_head = Some(true);
        s.apply(&e);
        assert!(matches!(
            s.verdict_of("o/r", 7),
            Some(crate::pr_lifecycle::VerdictState::Ready { sha, .. }) if sha == new
        ));
    }

    /// The canonical verdict flattened for assertions that predate the lifecycle enum.
    #[derive(Debug)]
    struct KeptVerdict {
        verdict: crate::event::Verdict,
        by: String,
        refused: Option<String>,
    }

    fn kept_verdict(s: &State) -> KeptVerdict {
        use crate::pr_lifecycle::VerdictState;
        match s.verdict_of("o/r", 7).expect("a verdict") {
            VerdictState::Ready { by, .. } => KeptVerdict {
                verdict: crate::event::Verdict::Ready,
                by: by.clone(),
                refused: None,
            },
            VerdictState::Changes { by, .. } => KeptVerdict {
                verdict: crate::event::Verdict::Changes,
                by: by.clone(),
                refused: None,
            },
            VerdictState::Refused { by, why, .. } => KeptVerdict {
                verdict: crate::event::Verdict::Ready,
                by: by.clone(),
                refused: Some(why.clone()),
            },
            VerdictState::None => panic!("no verdict"),
        }
    }

    #[test]
    fn an_implementer_that_spawns_a_helper_still_may_not_approve_its_own_pr() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&role_led(
            "agent:h/s/x",
            Level::Implementer,
            Some("agent:h/s/root"),
        ));
        s.apply(&ready_by("agent:h/s/x", "o/r", 7, sha));
        // The host's role for x's helper names x as its lead.
        s.apply(&role_led(
            "agent:h/s/help",
            Level::Implementer,
            Some("agent:h/s/x"),
        ));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/x"));
        assert!(
            s.verdict_refused("agent:h/s/x", &ready_verdict(sha), Utc::now())
                .is_some()
        );
        // Nor does its helper's later READY move the binding off it (#516's review).
        s.apply(&ready_by("agent:h/s/help", "o/r", 7, sha));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/x"));
        assert!(
            s.verdict_refused("agent:h/s/x", &ready_verdict(sha), Utc::now())
                .is_some()
        );
    }

    #[test]
    fn a_reviewer_a_lead_or_root_spawns_for_the_pr_at_its_sha_counts() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        s.apply(&role_led(
            "agent:h/s/x",
            Level::Implementer,
            Some("agent:h/s/root"),
        ));
        s.apply(&ready_by("agent:h/s/x", "o/r", 7, sha));
        let spawn = |by: &str, profile: &str, name: &str| {
            let request: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": name, "agent": format!("agent:h/s/{name}"), "host": "h",
                "session": "s", "repo": "o/r", "branch": name, "profile": profile,
                "brief": "x", "why": "Review PR #7 at 01234567"
            }))
            .unwrap();
            let mut e = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(request)));
            e.actor.id = by.into();
            e.into_event()
        };
        // The implementer's own reviewer spawn, even once the host names x its lead, or a
        // root's spawn with another profile, makes no reviewer.
        s.apply(&spawn("agent:h/s/x", "reviewer", "v-x"));
        s.apply(&role_led(
            "agent:h/s/v-x",
            Level::Implementer,
            Some("agent:h/s/x"),
        ));
        s.apply(&spawn("agent:h/s/root", "opus", "v-o"));
        assert!(
            s.verdict_refused("agent:h/s/v-x", &ready_verdict(sha), Utc::now())
                .is_some()
        );
        assert!(
            s.verdict_refused("agent:h/s/v-o", &ready_verdict(sha), Utc::now())
                .is_some()
        );
        let req = spawn("agent:h/s/root", "reviewer", "v-7");
        let id = req.id.clone();
        s.apply(&req);
        // Not before the host answers it ok: a request it refused made no reviewer.
        assert!(
            s.verdict_refused("agent:h/s/v-7", &ready_verdict(sha), Utc::now())
                .is_some()
        );
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: "agent:h/s/v-7".into(),
                    ok: true,
                    pane: None,
                    worktree: None,
                    error: None,
                }),
            )
            .re(&id)
            .into_event(),
        );
        assert_eq!(
            s.verdict_refused("agent:h/s/v-7", &ready_verdict(sha), Utc::now()),
            None
        );
        let other = "fedcba9876543210fedcba9876543210fedcba98";
        assert!(
            s.verdict_refused("agent:h/s/v-7", &ready_verdict(other), Utc::now())
                .is_some()
        );
    }

    #[test]
    fn a_verdict_folds_only_from_a_reviewer_lead_or_root_never_the_implementer() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let t0 = Utc::now();
        let mut s = State::default();
        let up = |s: &mut State, id: &str| {
            s.agents.insert(
                id.into(),
                Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                    since: t0,
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        };
        for id in ["agent:h/s/dv-7", "agent:h/s/x", "agent:h/s/lead"] {
            up(&mut s, id);
        }
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        // The implementer's own verdict for the same sha is refused, naming the writer.
        s.apply(&verdict_by(
            "agent:h/s/dv-7",
            crate::event::Verdict::Ready,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!(v.by, "agent:h/s/dv-7");
        assert_eq!(
            v.refused.as_deref(),
            Some("agent:h/s/dv-7 is o/r#7's implementer")
        );
        // So is any other agent that is no reviewer, lead or root.
        s.apply(&verdict_by(
            "agent:h/s/x",
            crate::event::Verdict::Ready,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!(v.by, "agent:h/s/x");
        assert!(
            v.refused
                .as_deref()
                .is_some_and(|r| r.contains("no reviewer, lead or root")),
            "{v:?}"
        );
        // A lead's verdict for the same sha is kept.
        s.apply(&role("agent:h/s/lead", Level::DomainLead));
        s.apply(&verdict_by(
            "agent:h/s/lead",
            crate::event::Verdict::Ready,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!((&v.by, &v.refused), (&"agent:h/s/lead".to_string(), &None));
        // A refused verdict cannot displace the accepted one, even a newer try.
        s.apply(&verdict_by(
            "agent:h/s/dv-7",
            crate::event::Verdict::Ready,
            sha,
        ));
        assert_eq!(kept_verdict(&s).by, "agent:h/s/lead");
        // A repo slug is case-insensitive: a verdict written `O/R#7` is the one `o/r#7` reads.
        s.apply(&verdict_at(
            "agent:h/s/lead",
            "O/R",
            crate::event::Verdict::Ready,
            sha,
        ));
        assert!(!s.prs.contains_key("O/R#7"));
        assert_eq!(kept_verdict(&s).by, "agent:h/s/lead");
        // A lead's READY-shaped tell announces a verdict, it does not claim the PR's work:
        // the binding is first-worker-wins, so dv-7 stays the implementer.
        s.apply(&ready_by("agent:h/s/lead", "o/r", 7, sha));
        s.apply(&ready_by("agent:h/s/x", "o/r", 7, sha));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/dv-7"));
        // A CHANGES is a veto anyone may write — even the implementer's lands.
        s.apply(&verdict_by(
            "agent:h/s/dv-7",
            crate::event::Verdict::Changes,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!(
            (&v.by, &v.verdict, &v.refused),
            (
                &"agent:h/s/dv-7".to_string(),
                &crate::event::Verdict::Changes,
                &None
            )
        );
        // Even when a spawn names the implementer itself the reviewer — a degenerate
        // self-review — the implementer check decides first, so the verdict is refused.
        let mut s = State::default();
        up(&mut s, "agent:h/s/dv-7");
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        let name = format!("s-rv7x-{}", &sha[..8]);
        let mut sp = ev(
            ActorKind::Host,
            Known::SpawnRequested(Box::new(SpawnRequested {
                model_role: None,
                name: name.clone(),
                agent: "agent:h/s/dv-7".into(),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: None,
                branch: name,
                profile: "sonnet".into(),
                brief: String::new(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: format!(
                    "agent:h/s/dv-7 READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                    &sha[..8]
                ),
            })),
        );
        sp.actor.id = "host:h".into();
        s.apply(&sp.into_event());
        s.apply(&verdict_by(
            "agent:h/s/dv-7",
            crate::event::Verdict::Ready,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!(
            v.refused.as_deref(),
            Some("agent:h/s/dv-7 is o/r#7's implementer")
        );
        // The reviewer a host spawned for the PR at that sha counts too.
        let mut s = State::default();
        up(&mut s, "agent:h/s/dv-7");
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        let name = format!("s-rv7-{}", &sha[..8]);
        let mut sp = ev(
            ActorKind::Host,
            Known::SpawnRequested(Box::new(SpawnRequested {
                model_role: None,
                name: name.clone(),
                agent: format!("agent:h/s/{name}"),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: None,
                branch: name,
                profile: "sonnet".into(),
                brief: String::new(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: format!(
                    "agent:h/s/dv-7 READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                    &sha[..8]
                ),
            })),
        );
        sp.actor.id = "host:h".into();
        let sp = sp.into_event();
        let spawn_id = sp.id.clone();
        s.apply(&sp);
        let reviewer = format!("agent:h/s/s-rv7-{}", &sha[..8]);
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.clone(),
                    ok: true,
                    pane: None,
                    worktree: None,
                    error: None,
                }),
            )
            .re(&spawn_id)
            .into_event(),
        );
        s.apply(&verdict_by(&reviewer, crate::event::Verdict::Ready, sha));
        let v = kept_verdict(&s);
        assert_eq!((&v.by, &v.refused), (&reviewer, &None));
    }

    #[test]
    fn a_verdict_refused_before_its_reviewer_spawn_is_rejudged_when_the_spawn_lands() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        let name = format!("s-rv7-{}", &sha[..8]);
        let reviewer = format!("agent:h/s/{name}");
        // Replica order can put the verdict before the reviewer spawn evidence it followed.
        let verdict = verdict_by(&reviewer, crate::event::Verdict::Ready, sha);
        let written = verdict.ts;
        s.apply(&verdict);
        assert!(kept_verdict(&s).refused.is_some());
        let mut sp = ev(
            ActorKind::Host,
            Known::SpawnRequested(Box::new(SpawnRequested {
                model_role: None,
                name: name.clone(),
                agent: reviewer.clone(),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: None,
                branch: name,
                profile: "sonnet".into(),
                brief: String::new(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: format!(
                    "agent:h/s/dv-7 READY o/r#7 at {sha}; profile devin has review = \"sonnet\""
                ),
            })),
        );
        sp.actor.id = "host:h".into();
        let mut sp = sp.into_event();
        let spawn_id = sp.id.clone();
        sp.ts = written - chrono::Duration::milliseconds(2);
        s.apply(&sp);
        assert!(
            kept_verdict(&s).refused.is_some(),
            "the request alone has not spawned the reviewer"
        );
        let mut result = from(
            "host:h",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: reviewer.clone(),
                ok: true,
                pane: None,
                worktree: None,
                error: None,
            }),
        )
        .re(&spawn_id)
        .into_event();
        result.ts = written - chrono::Duration::milliseconds(1);
        s.apply(&result);
        let v = kept_verdict(&s);
        assert_eq!((&v.by, &v.refused), (&reviewer, &None));
    }

    #[test]
    fn a_failed_reviewer_spawns_name_does_not_authorize_a_verdict() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let (mut s, reviewer, _, spawn_id) = requested_review();
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.clone(),
                    ok: false,
                    pane: None,
                    worktree: None,
                    error: Some("no pane".into()),
                }),
            )
            .re(&spawn_id)
            .into_event(),
        );
        s.apply(&verdict_by(&reviewer, crate::event::Verdict::Ready, sha));
        assert!(
            kept_verdict(&s).refused.is_some(),
            "a reviewer whose spawn failed never became independent review evidence"
        );
    }

    #[test]
    fn a_verdict_refused_before_a_later_promotion_stays_refused() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        let verdict = verdict_by("agent:h/s/x", crate::event::Verdict::Ready, sha);
        let written = verdict.ts;
        s.apply(&verdict);
        assert!(kept_verdict(&s).refused.is_some());
        let mut promotion = role("agent:h/s/x", Level::DomainLead);
        promotion.ts = written + chrono::Duration::minutes(1);
        s.apply(&promotion);
        assert!(
            kept_verdict(&s).refused.is_some(),
            "a promotion after the verdict must not make the old verdict independent evidence"
        );
    }

    #[test]
    fn a_roots_ready_tell_binds_nothing_and_its_changes_still_lands() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let t0 = Utc::now();
        let mut s = State::default();
        for id in ["agent:h/s/dv-7", "agent:h/s/root"] {
            s.agents.insert(
                id.into(),
                Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                    since: t0,
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        }
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        s.apply(&role("agent:h/s/root", Level::RootCoordinator));
        // A root's READY-shaped tell — "VERDICT: READY .. posted" — is an announcement,
        // not a claim of work: it binds no implementer, so its CHANGES lands as a veto.
        s.apply(&ready_by("agent:h/s/root", "o/r", 7, sha));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/dv-7"));
        s.apply(&verdict_by(
            "agent:h/s/root",
            crate::event::Verdict::Changes,
            sha,
        ));
        let v = kept_verdict(&s);
        assert_eq!(
            (&v.by, &v.verdict, &v.refused),
            (
                &"agent:h/s/root".to_string(),
                &crate::event::Verdict::Changes,
                &None
            )
        );
    }

    #[test]
    fn a_verdict_at_a_new_sha_replaces_and_merge_done_spends_it() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&role("agent:h/s/lead", Level::DomainLead));
        s.apply(&verdict_by(
            "agent:h/s/lead",
            crate::event::Verdict::Ready,
            sha,
        ));
        let mut later = verdict_by(
            "agent:h/s/lead",
            crate::event::Verdict::Changes,
            "ffffffffffffffffffffffffffffffffffffffff",
        );
        later.ts += chrono::Duration::hours(1);
        s.apply(&later);
        let v = kept_verdict(&s);
        assert_eq!(v.verdict, crate::event::Verdict::Changes);
        // An older verdict arriving late does not move it back.
        let mut older = verdict_by("agent:h/s/lead", crate::event::Verdict::Ready, sha);
        older.ts -= chrono::Duration::hours(1);
        s.apply(&older);
        assert_eq!(kept_verdict(&s).verdict, crate::event::Verdict::Changes);
        // The implementer binding lasts until the merge spends it, unlike the READY tell's
        // own report, which the sender's next tell overwrites.
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/dv-7"));
        s.reports.clear();
        s.recent_tells.clear();
        s.mail.clear();
        s.mail
            .retain(|_, m| !matches!(m.state(), crate::tell::MailState::Delivered { .. }));
        assert_eq!(s.implementer_of("o/r", 7), Some("agent:h/s/dv-7"));
        let mut done = agent_ev(Known::MergeDone(MergeDone {
            repo: "o/r".into(),
            pr: 7,
            sha: sha.into(),
            commit: None,
            skip_review: None,
        }))
        .into_event();
        done.ts = later.ts + chrono::Duration::hours(1);
        s.apply(&done);
        assert!(matches!(
            s.prs["o/r#7"],
            crate::pr_lifecycle::PrLifecycle::Ended(_)
        ));
    }

    #[test]
    fn a_review_posted_without_its_attempt_is_not_counted() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(
            &agent_ev(Known::ReviewPosted(crate::event::ReviewPosted {
                repo: "o/r".into(),
                pr: 7,
                sha: sha.into(),
                findings: 0,
            }))
            .into_event(),
        );
        let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = s.prs.get("o/r#7") else {
            panic!("the unordered evidence was not kept")
        };
        assert!(
            matches!(open.review, crate::pr_lifecycle::ReviewState::NotRequired),
            "a post alone is no review evidence: {:?}",
            open.review
        );
        assert!(open.implementer.is_none() && open.ready.is_none());
    }

    #[test]
    fn a_ready_tells_casing_still_counts_as_review_evidence() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut e = ev(
            ActorKind::Agent,
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: "ready".into(),
                reference: "o/r#7".into(),
                text: format!("gates green at {sha}"),
                closes: Vec::new(),
                group: None,
            }),
        );
        e.actor.id = "agent:h/s/dv-7".into();
        let mut s = State::default();
        s.apply(&e.into_event());
        assert!(
            s.open_pr("o/r", 7).is_some_and(|open| open.ready.is_some()),
            "the pre-lifecycle review scan accepted READY case-insensitively"
        );
    }

    #[test]
    fn a_review_handoff_moves_to_the_replacement_only_once_it_is_up() {
        use crate::pr_lifecycle::ReviewState;
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let first = format!("agent:h/s/s-rv7-{}", &sha[..8]);
        let next = "agent:h/s/cx-rv7-01234567";
        let mut s = State::default();
        s.apply(&ready_by(worker, "o/r", 7, sha));
        let name = format!("s-rv7-{}", &sha[..8]);
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": name, "agent": first, "host": "h", "session": "s",
            "repo": "o/r", "branch": name, "profile": "sonnet", "brief": "",
            "why": format!(
                "{worker} READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                &sha[..8]
            )
        }))
        .unwrap();
        let req = ev(ActorKind::Host, Known::SpawnRequested(Box::new(request)));
        let spawn_id = req.id.clone();
        s.apply(&req.into_event());
        let task = format!("task:r/s-rv7-{}", &sha[..8]);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::TaskCreated(TaskCreated {
                    title: format!("review o/r#7 at {}", &sha[..8]),
                    url: None,
                }),
            )
            .task(&task)
            .into_event(),
        );
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: first.clone(),
                    ok: true,
                    pane: None,
                    worktree: None,
                    error: None,
                }),
            )
            .re(&spawn_id)
            .into_event(),
        );
        let replacement: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "cx-rv7-01234567", "agent": next, "host": "h", "session": "s",
            "repo": "o/r", "branch": "cx-rv7-01234567", "profile": "sonnet", "brief": "",
            "replaces": first, "why": "handoff"
        }))
        .unwrap();
        s.apply(
            &ev(
                ActorKind::Host,
                Known::SpawnRequested(Box::new(replacement)),
            )
            .into_event(),
        );
        // A handoff writes the task move before the replacement is up. The review must not
        // become accountable to a pane that does not exist yet (and perhaps never will).
        s.apply(
            &ev(
                ActorKind::Host,
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: next.into(),
                    lead: None,
                }),
            )
            .task(&task)
            .into_event(),
        );
        let reviewer = match &s.open_pr("o/r", 7).unwrap().review {
            ReviewState::Running { reviewer, .. } => reviewer.clone(),
            other => panic!("running: {other:?}"),
        };
        assert_eq!(reviewer, first);
        s.apply(
            &ev(
                ActorKind::Host,
                Known::AgentUp(AgentUp {
                    agent: next.into(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Working,
                }),
            )
            .into_event(),
        );
        let reviewer = match &s.open_pr("o/r", 7).unwrap().review {
            ReviewState::Running { reviewer, .. } => reviewer.clone(),
            other => panic!("running: {other:?}"),
        };
        assert_eq!(reviewer, next);
    }

    /// A reviewer spawn folded through `spawn.requested`; its result is still open.
    fn requested_review() -> (State, String, String, String) {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let reviewer = format!("agent:h/s/s-rv7-{}", &sha[..8]);
        let mut s = State::default();
        s.apply(&ready_by(worker, "o/r", 7, sha));
        let name = format!("s-rv7-{}", &sha[..8]);
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": name, "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": name, "profile": "sonnet", "brief": "",
            "why": format!(
                "{worker} READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                &sha[..8]
            )
        }))
        .unwrap();
        let req = ev(ActorKind::Host, Known::SpawnRequested(Box::new(request)));
        let spawn_id = req.id.clone();
        s.apply(&req.into_event());
        let task = format!("task:r/s-rv7-{}", &sha[..8]);
        (s, reviewer, task, spawn_id)
    }

    /// A reviewer spawn folded through `spawn.result` ok.
    fn running_review() -> (State, String, String) {
        let (mut s, reviewer, task, spawn_id) = requested_review();
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.clone(),
                    ok: true,
                    pane: None,
                    worktree: None,
                    error: None,
                }),
            )
            .re(&spawn_id)
            .into_event(),
        );
        (s, reviewer, task)
    }

    #[test]
    fn a_failed_reviewer_spawn_moves_the_review_to_gone_and_a_late_result_does_not_reopen_it() {
        use crate::pr_lifecycle::ReviewState;
        let (mut s, reviewer, _, spawn_id) = requested_review();
        let result = |ok: bool, error: Option<&str>| {
            from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.clone(),
                    ok,
                    pane: None,
                    worktree: None,
                    error: error.map(str::to_string),
                }),
            )
            .re(&spawn_id)
            .into_event()
        };
        s.apply(&result(false, Some("no pane")));
        let ReviewState::Gone { why, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("a failed reviewer spawn is gone: {:?}", s.open_pr("o/r", 7))
        };
        assert_eq!(why, "its spawn failed: no pane");
        s.apply(&result(true, None));
        assert!(
            matches!(
                s.open_pr("o/r", 7).unwrap().review,
                ReviewState::Gone { .. }
            ),
            "a late ok of the failed spawn reopened the review"
        );
    }

    #[test]
    fn only_the_accepted_retire_of_the_reviewer_moves_the_review_to_gone() {
        use crate::pr_lifecycle::ReviewState;
        let (s, reviewer, _) = running_review();
        let req = from(
            "agent:h/s/lead",
            Known::RetireRequested(RetireRequested {
                agent: reviewer.clone(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        );
        let retire_id = req.id.clone();
        let mut base = s;
        base.apply(&req.into_event());
        let result = |host: &str, ok: bool| {
            from(
                host,
                Known::RetireResult(RetireResult::new(
                    reviewer.clone(),
                    if ok {
                        crate::event::RetireOutcome::Retired
                    } else {
                        crate::event::RetireOutcome::Refused
                    },
                    "retired".into(),
                )),
            )
            .re(&retire_id)
            .into_event()
        };
        for (host, ok, what) in [
            ("host:other", true, "another host's answer"),
            ("host:h", false, "a failed retire"),
        ] {
            let mut s = base.clone();
            s.apply(&result(host, ok));
            assert!(
                matches!(
                    s.open_pr("o/r", 7).unwrap().review,
                    ReviewState::Running { .. }
                ),
                "{what} moved the review"
            );
        }
        // #507: a retire superseded by a newer life of the reviewer retires nobody.
        let mut s = base.clone();
        let respawn: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "x", "agent": reviewer, "host": "h", "session": "s", "repo": "o/r",
            "branch": "b", "profile": "p", "brief": "x", "why": "respawn"
        }))
        .unwrap();
        s.apply(&from("agent:h/s/lead", Known::SpawnRequested(Box::new(respawn))).into_event());
        s.apply(&result("host:h", true));
        assert!(
            matches!(
                s.open_pr("o/r", 7).unwrap().review,
                ReviewState::Running { .. }
            ),
            "a superseded retire moved the review"
        );
        // An expired request a removal answers after all (#507) does end it.
        let mut s = base.clone();
        s.apply(
            &from(
                "host:h",
                Known::RetireResult(RetireResult::new(
                    reviewer.clone(),
                    crate::event::RetireOutcome::Expired,
                    "expired".into(),
                )),
            )
            .re(&retire_id)
            .into_event(),
        );
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Running { .. }
        ));
        s.apply(&result("host:h", true));
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Gone { .. }
        ));
        let mut s = base;
        s.apply(&result("host:h", true));
        let ReviewState::Gone { why, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("the accepted retire did not end the review: {s:?}")
        };
        assert_eq!(why, "its agent is retired");
    }

    #[test]
    fn a_reviewer_back_up_clears_the_reviews_down_clock() {
        use crate::pr_lifecycle::ReviewState;
        let (mut s, reviewer, _) = running_review();
        let up = |state: AgentState| {
            from(
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: reviewer.clone(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state,
                }),
            )
            .into_event()
        };
        s.apply(&up(AgentState::Working));
        s.apply(
            &from(
                "host:h",
                Known::AgentDown(AgentDown {
                    agent: reviewer.clone(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert!(down_since.is_some(), "the down did not start the clock");
        s.apply(&up(AgentState::Working));
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert_eq!(*down_since, None, "the up did not clear the clock");
    }

    /// #533: a refused older `agent.up` is refused for the PR lifecycle too.
    #[test]
    fn a_stale_reviewer_up_does_not_clear_the_down_clock() {
        use crate::pr_lifecycle::ReviewState;
        let (mut s, reviewer, _) = running_review();
        let up = || {
            from(
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: reviewer.clone(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Working,
                }),
            )
            .into_event()
        };
        let mut late = up();
        late.id = ulid::Ulid::from_parts(1, 1).to_string();
        s.apply(&up());
        s.apply(
            &from(
                "host:h",
                Known::AgentDown(AgentDown {
                    agent: reviewer.clone(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        s.apply(&late);
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert!(
            down_since.is_some(),
            "a refused up stopped the review clock"
        );
    }

    /// An older host's sample names no session, a newer one does, and a later one may carry more:
    /// each parses and folds.
    #[test]
    fn old_and_new_shape_usage_samples_both_fold() {
        let a = "agent:h/s/a";
        let up = ev(
            ActorKind::Host,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            }),
        )
        .into_event();
        let mut s = State::fold([&up]);
        for (cwd, extra) in [
            ("/w/old", serde_json::json!({})),
            ("/w/new", serde_json::json!({ "session": up.id })),
            (
                "/w/next",
                serde_json::json!({ "session": up.id, "later": 1 }),
            ),
        ] {
            let mut data = extra;
            data["agent"] = a.into();
            data["cwd"] = cwd.into();
            let e = crate::event::parse_strict(&serde_json::json!({
                "id": ulid::Ulid::new().to_string(),
                "v": 1,
                "ts": "2026-01-01T00:00:00Z",
                "actor": { "kind": "host", "id": "host:h" },
                "project": "p",
                "type": "agent.usage",
                "data": data,
            }))
            .unwrap_or_else(|_| panic!("{cwd} is refused"));
            s.apply(&e.into_event());
            let got = s.agents[a].usage.as_ref().and_then(|u| u.cwd.as_deref());
            assert_eq!(got, Some(cwd));
        }
    }

    #[test]
    fn a_stale_reviewer_down_of_an_older_session_does_not_start_the_down_clock() {
        use crate::pr_lifecycle::ReviewState;
        let (mut s, reviewer, _) = running_review();
        let up = from(
            "host:h",
            Known::AgentUp(AgentUp {
                agent: reviewer.clone(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Working,
            }),
        )
        .into_event();
        let session = up.id.clone();
        s.apply(&up);
        s.apply(
            &from(
                "host:h",
                Known::AgentDown(AgentDown {
                    agent: reviewer.clone(),
                    reason: None,
                    session: Some("01OLDSESSION".into()),
                }),
            )
            .into_event(),
        );
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert_eq!(*down_since, None, "a stale down started the review clock");
        assert!(
            s.agents.contains_key(&reviewer),
            "the canonical reducer took the stale down"
        );
        s.apply(
            &from(
                "host:h",
                Known::AgentDown(AgentDown {
                    agent: reviewer.clone(),
                    reason: None,
                    session: Some(session),
                }),
            )
            .into_event(),
        );
        let ReviewState::Running { down_since, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert!(
            down_since.is_some(),
            "the current session's down did not count"
        );
    }

    #[test]
    fn reviewer_events_move_the_review_lifecycle_and_closing_without_one_ends_it_gone() {
        use crate::pr_lifecycle::ReviewState;
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let worker = "agent:h/s/dv-7";
        let reviewer = format!("agent:h/s/s-rv7-{}", &sha[..8]);
        let mut s = State::default();
        s.apply(&ready_by(worker, "o/r", 7, sha));
        let name = format!("s-rv7-{}", &sha[..8]);
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": name, "agent": reviewer, "host": "h", "session": "s",
            "repo": "o/r", "branch": name, "profile": "sonnet", "brief": "",
            "why": format!(
                "{worker} READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                &sha[..8]
            )
        }))
        .unwrap();
        let req = ev(ActorKind::Host, Known::SpawnRequested(Box::new(request)));
        let spawn_id = req.id.clone();
        s.apply(&req.into_event());
        let open = s.open_pr("o/r", 7).expect("an open PR lifecycle");
        let ReviewState::Requested {
            task,
            reviewer: named,
            ..
        } = &open.review
        else {
            panic!(
                "the reviewer spawn did not move the review to requested: {:?}",
                open.review
            )
        };
        assert_eq!(named, &reviewer);
        let task = task.clone();
        // The task writes land as serve writes them; its assignment keeps the same reviewer.
        s.apply(
            &ev(
                ActorKind::Host,
                Known::TaskCreated(TaskCreated {
                    title: format!("review o/r#7 at {}", &sha[..8]),
                    url: None,
                }),
            )
            .task(&task)
            .into_event(),
        );
        s.apply(
            &ev(
                ActorKind::Host,
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: reviewer.clone(),
                    lead: Some("agent:h/s/lead".into()),
                }),
            )
            .task(&task)
            .into_event(),
        );
        // Another agent's `review.posted` is not the independent reviewer's evidence.
        s.apply(
            &from(
                "agent:h/s/other",
                Known::ReviewPosted(crate::event::ReviewPosted {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: sha.into(),
                    findings: 0,
                }),
            )
            .into_event(),
        );
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Requested { .. }
        ));
        s.apply(
            &from(
                "host:h",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: reviewer.clone(),
                    ok: true,
                    pane: None,
                    worktree: None,
                    error: None,
                }),
            )
            .re(&spawn_id)
            .into_event(),
        );
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Running { .. }
        ));
        // Closing the task before the evidence lands is Gone; in the other ordering the
        // reviewer posts first and the same close changes nothing.
        let mut closed = s.clone();
        closed.apply(
            &from(
                &reviewer,
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
            )
            .task(&task)
            .into_event(),
        );
        assert!(matches!(
            closed.open_pr("o/r", 7).unwrap().review,
            ReviewState::Gone { .. }
        ));
        s.apply(
            &from(
                &reviewer,
                Known::ReviewPosted(crate::event::ReviewPosted {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: sha.into(),
                    findings: 2,
                }),
            )
            .into_event(),
        );
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Reviewed { findings: 2, .. }
        ));
        s.apply(
            &from(
                &reviewer,
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
            )
            .task(&task)
            .into_event(),
        );
        assert!(matches!(
            s.open_pr("o/r", 7).unwrap().review,
            ReviewState::Reviewed { findings: 2, .. }
        ));
    }

    #[test]
    fn a_review_spawn_must_be_the_review_marker_spawn_for_that_worker() {
        use crate::pr_lifecycle::ReviewState;
        let sha = "0123456789abcdef0123456789abcdef01234567";
        for (why, what) in [
            (
                format!("agent:h/s/dv-7 READY o/r#7 at {}; profile devin", &sha[..8]),
                "a spawn merely echoing the READY",
            ),
            (
                format!(
                    "agent:h/s/other READY o/r#7 at {}; profile devin has review = \"sonnet\"",
                    &sha[..8]
                ),
                "a review spawn of another worker",
            ),
        ] {
            let mut s = State::default();
            s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
            let request: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "s-rv7-x", "agent": "agent:h/s/s-rv7-x", "host": "h", "session": "s",
                "repo": "o/r", "branch": "s-rv7-x", "profile": "sonnet", "brief": "",
                "why": why
            }))
            .unwrap();
            s.apply(&ev(ActorKind::Host, Known::SpawnRequested(Box::new(request))).into_event());
            assert!(
                matches!(s.open_pr("o/r", 7).unwrap().review, ReviewState::Due { .. }),
                "{what} moved the review"
            );
        }
    }

    #[test]
    fn a_review_handoff_counts_only_the_replacing_spawn() {
        use crate::pr_lifecycle::ReviewState;
        let (mut s, first, task) = running_review();
        let next = "agent:h/s/cx-rv7-01234567";
        s.apply(
            &from(
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: next.into(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Working,
                }),
            )
            .into_event(),
        );
        let assign = || {
            ev(
                ActorKind::Host,
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: next.into(),
                    lead: None,
                }),
            )
            .task(&task)
            .into_event()
        };
        s.apply(&assign());
        let ReviewState::Running { reviewer, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert_eq!(
            reviewer, &first,
            "an up agent with no replacing spawn took the review"
        );
        let request: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "cx-rv7-01234567", "agent": next, "host": "h", "session": "s",
            "repo": "o/r", "branch": "cx-rv7-01234567", "profile": "sonnet", "brief": "",
            "replaces": first, "why": "handoff"
        }))
        .unwrap();
        s.apply(&ev(ActorKind::Host, Known::SpawnRequested(Box::new(request))).into_event());
        s.apply(&assign());
        let ReviewState::Running { reviewer, .. } = &s.open_pr("o/r", 7).unwrap().review else {
            panic!("not running")
        };
        assert_eq!(reviewer, next, "the replacing spawn did not take over");
    }

    #[test]
    fn merge_done_ends_the_pr_lifecycle_to_late_verdicts_and_readys() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        let mut s = State::default();
        s.apply(&role("agent:h/s/lead", Level::DomainLead));
        s.apply(&ready_by("agent:h/s/dv-7", "o/r", 7, sha));
        s.apply(&verdict_by(
            "agent:h/s/lead",
            crate::event::Verdict::Ready,
            sha,
        ));
        // These are written before the merge but applied only after it, as spooled events can be.
        let late_verdict = verdict_by("agent:h/s/lead", crate::event::Verdict::Changes, sha);
        let late_ready = ready_by("agent:h/s/other", "o/r", 7, sha);
        s.apply(
            &agent_ev(Known::MergeDone(MergeDone {
                repo: "o/r".into(),
                pr: 7,
                sha: sha.into(),
                commit: Some("m1".into()),
                skip_review: None,
            }))
            .into_event(),
        );
        assert!(matches!(
            s.prs["o/r#7"],
            crate::pr_lifecycle::PrLifecycle::Ended(_)
        ));
        // Spooled events written before the merge but folded after it must not reopen the
        // lifecycle: the verdict slot and implementer binding stay spent.
        s.apply(&late_verdict);
        s.apply(&late_ready);
        assert!(
            matches!(s.prs["o/r#7"], crate::pr_lifecycle::PrLifecycle::Ended(_)),
            "a late verdict resurrected the lifecycle"
        );
        assert_eq!(s.implementer_of("o/r", 7), None);
    }

    #[test]
    fn a_spawn_result_for_a_tree_a_retire_owns_is_refused_until_the_retire_ends() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/a"
        }))
        .unwrap();
        let request = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(req)));
        let id = request.id.clone();
        let result = || {
            ev(
                ActorKind::Host,
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: "agent:h/s/a".into(),
                    ok: true,
                    pane: Some("p".into()),
                    worktree: Some("/w/a".into()),
                    error: None,
                }),
            )
            .re(&id)
        };
        let failure = || {
            ev(
                ActorKind::Host,
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: "agent:h/s/a".into(),
                    ok: false,
                    pane: None,
                    worktree: None,
                    error: Some("stale".into()),
                }),
            )
            .re(&id)
        };
        let t0 = Utc::now();
        let retiring = |path: &str| {
            ev(
                ActorKind::Host,
                Known::WorktreeRetiring(crate::event::WorktreeRetiring {
                    host: "h".into(),
                    path: path.into(),
                    by: "h".into(),
                    at: t0,
                    agent: None,
                }),
            )
        };
        let ended = |done| {
            ev(
                ActorKind::Host,
                Known::WorktreeRetireEnded(crate::event::WorktreeRetireEnded {
                    host: "h".into(),
                    path: "/w/a".into(),
                    done,
                    at: t0,
                }),
            )
        };
        let answered = |evs: Vec<Envelope<Known>>| {
            let evs: Vec<Event> = evs.into_iter().map(Envelope::into_event).collect();
            State::fold(&evs).spawns[&id].result().is_some()
        };
        assert!(
            answered(vec![request.clone(), result()]),
            "control: it answers"
        );
        assert!(!answered(vec![request.clone(), retiring("/w/a"), result()]));
        assert!(
            answered(vec![request.clone(), retiring("/w/a"), failure()]),
            "a failure launches nothing: the claim can be resolved while the retire runs"
        );
        assert!(answered(vec![
            request.clone(),
            retiring("/w/other"),
            result()
        ]));
        for done in [true, false] {
            assert!(answered(vec![
                request.clone(),
                retiring("/w/a"),
                ended(done),
                result()
            ]));
        }
        // An ok that folds before its request is judged when the request lands: still refused
        // while a retire owns the tree, taken once that retire ended.
        assert!(!answered(vec![retiring("/w/a"), result(), request.clone()]));
        assert!(!answered(vec![result(), retiring("/w/a"), request.clone()]));
        assert!(answered(vec![
            retiring("/w/a"),
            ended(true),
            result(),
            request.clone()
        ]));
        assert!(
            answered(vec![retiring("/w/a"), failure(), request.clone()]),
            "an early failure is taken while the retire runs"
        );
    }
    /// #617 review: removing an outer tree removes a nested checkout with it, so a retire of
    /// the outer tree owns a spawn claiming the nested one. Containment is component-wise: a
    /// sibling whose path only starts with the same characters is not inside it.
    #[test]
    fn a_retire_owns_a_spawn_tree_inside_it_but_not_a_sibling_prefix() {
        let retiring = std::collections::BTreeMap::from([(
            worktree_key("h", "/w/a"),
            RetiringTree {
                by: "h".into(),
                at: Utc::now(),
                agent: None,
            },
        )]);
        let req = |path: &str| {
            serde_json::from_value::<SpawnRequested>(serde_json::json!({
                "name": "rv", "agent": "agent:h/s/rv", "host": "h", "session": "s", "repo": "r",
                "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": path
            }))
            .unwrap()
        };
        assert!(retire_owns(&retiring, &req("/w/a")));
        assert!(retire_owns(&retiring, &req("/w/a/src/platform")));
        assert!(!retire_owns(&retiring, &req("/w/a2/src/platform")));
    }

    #[test]
    fn a_success_is_the_tree_its_result_reports_not_the_requests_spelling() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-1", "agent": "agent:h/s/dv-1", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/linked/wt"
        }))
        .unwrap();
        let request = ev(ActorKind::Agent, Known::SpawnRequested(Box::new(req))).into_event();
        let id = request.id.clone();
        let retiring = ev(
            ActorKind::Host,
            Known::WorktreeRetiring(crate::event::WorktreeRetiring {
                host: "h".into(),
                path: "/real/wt".into(),
                by: "h".into(),
                at: Utc::now(),
                agent: None,
            }),
        )
        .into_event();
        let result = spawn_answer(
            "h",
            &id,
            SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-1".into(),
                ok: true,
                pane: Some("p".into()),
                worktree: Some("/real/wt".into()),
                error: None,
            },
        );
        let folded = State::fold(&[request, retiring, result]);
        assert!(
            folded.spawns[&id].result().is_none(),
            "the retire owns the tree the success reports"
        );
    }

    #[test]
    fn a_success_for_a_tree_a_retire_owns_is_refused_whether_the_request_named_it() {
        let ask = spawn_ask(None);
        let id = ask.id.clone();
        let folded = fold_all(vec![
            ask,
            retire_ev("h", "h", "/w/new", None, Utc::now()),
            ok_answer(&id),
        ]);
        assert!(
            folded.spawns[&id].result().is_none(),
            "the answer itself says which tree the spawn landed in"
        );
    }

    fn retire_ev(
        host: &str,
        by: &str,
        path: &str,
        agent: Option<&str>,
        at: DateTime<Utc>,
    ) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: format!("host:{host}"),
            },
            "p",
            Known::WorktreeRetiring(crate::event::WorktreeRetiring {
                host: host.into(),
                path: path.into(),
                by: by.into(),
                at,
                agent: agent.map(Into::into),
            }),
        )
    }

    #[test]
    fn the_first_retire_to_start_keeps_the_tree() {
        let t0 = Utc::now();
        let s = fold_all(vec![
            retire_ev("h", "h", "/w/a", None, t0),
            retire_ev("h", "h", "/w/a", None, t0 + chrono::Duration::minutes(1)),
        ]);
        assert_eq!(s.retiring[&worktree_key("h", "/w/a")].at, t0);
    }

    #[test]
    fn a_retire_started_by_another_than_the_host_is_refused() {
        let s = fold_all(vec![retire_ev("h", "other", "/w/a", None, Utc::now())]);
        assert!(s.retiring.is_empty());
    }

    fn spawn_ask(worktree: Option<&str>) -> Envelope<Known> {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": worktree
        }))
        .unwrap();
        ev(ActorKind::Agent, Known::SpawnRequested(Box::new(req)))
    }

    fn ok_answer(id: &str) -> Envelope<Known> {
        ev(
            ActorKind::Host,
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: "agent:h/s/a".into(),
                ok: true,
                pane: Some("p".into()),
                worktree: Some("/w/new".into()),
                error: None,
            }),
        )
        .re(id)
    }

    fn answered_after(retire: Envelope<Known>, worktree: Option<&str>) -> bool {
        let ask = spawn_ask(worktree);
        let id = ask.id.clone();
        fold_all(vec![ask, retire, ok_answer(&id)]).spawns[&id]
            .result()
            .is_some()
    }

    #[test]
    fn a_retire_marked_with_the_agent_owns_the_spawn_that_names_no_path() {
        let marked = |path| retire_ev("h", "h", path, Some("agent:h/s/a"), Utc::now());
        assert!(!answered_after(marked("/w/other"), None));
        // A request that names its own path is judged by that path alone.
        assert!(answered_after(marked("/w/other"), Some("/w/a")));
        assert!(!answered_after(marked("/w/a"), Some("/w/a")));
        // Another agent's marker owns nothing of this one's.
        let other = retire_ev("h", "h", "/w/x", Some("agent:h/s/b"), Utc::now());
        assert!(answered_after(other, None));
    }

    type Mk = fn(&str, &str, DateTime<Utc>) -> Envelope<Known>;
    fn retire_fixture() -> (Mk, Mk) {
        let start = |actor: &str, host: &str, at: DateTime<Utc>| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{actor}"),
                },
                "p",
                Known::WorktreeRetiring(crate::event::WorktreeRetiring {
                    host: host.into(),
                    path: "/w/a".into(),
                    by: host.into(),
                    at,
                    agent: None,
                }),
            )
        };
        let end = |actor: &str, host: &str, at: DateTime<Utc>| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{actor}"),
                },
                "p",
                Known::WorktreeRetireEnded(crate::event::WorktreeRetireEnded {
                    host: host.into(),
                    path: "/w/a".into(),
                    done: false,
                    at,
                }),
            )
        };
        (start, end)
    }

    fn fold_all(evs: Vec<Envelope<Known>>) -> State {
        let evs: Vec<Event> = evs.into_iter().map(Envelope::into_event).collect();
        State::fold(&evs)
    }

    #[test]
    fn a_retire_event_from_another_host_is_refused() {
        let (start, end) = retire_fixture();
        let t0 = Utc::now();
        let key = worktree_key("a", "/w/a");
        assert!(
            fold_all(vec![start("a", "a", t0)])
                .retiring
                .contains_key(&key),
            "control: the owning host starts it"
        );
        assert!(
            fold_all(vec![start("b", "a", t0)]).retiring.is_empty(),
            "host b cannot start host a's retire"
        );
        assert!(
            fold_all(vec![start("a", "a", t0), end("b", "a", t0)])
                .retiring
                .contains_key(&key),
            "host b cannot end host a's retire"
        );
        assert!(
            fold_all(vec![start("a", "a", t0), end("a", "a", t0)])
                .retiring
                .is_empty()
        );
    }

    #[test]
    fn an_end_of_an_older_attempt_does_not_clear_the_newer_one() {
        let (start, end) = retire_fixture();
        let (t0, t1) = (Utc::now(), Utc::now() + chrono::Duration::minutes(5));
        let key = worktree_key("a", "/w/a");
        // Attempt 0 ends, attempt 1 starts, then attempt 0's end arrives again, late.
        let s = fold_all(vec![
            start("a", "a", t0),
            end("a", "a", t0),
            start("a", "a", t1),
            end("a", "a", t0),
        ]);
        assert_eq!(
            s.retiring[&key].at, t1,
            "the late end of attempt 0 is refused"
        );
        let s = fold_all(vec![start("a", "a", t1), end("a", "a", t1)]);
        assert!(s.retiring.is_empty(), "control: its own end clears it");
    }

    #[test]
    fn a_worktree_state_observed_before_gone_does_not_bring_the_tree_back() {
        let state = |ts: DateTime<Utc>| {
            let mut e = ev(
                ActorKind::Host,
                Known::WorktreeState(WorktreeState {
                    host: "h".into(),
                    path: "/w/a".into(),
                    repo: "/r".into(),
                    branch: None,
                    head: "abc".into(),
                    unpushed: 0,
                    dirty: 0,
                    dirty_submodules: 0,
                    files: vec![],
                    last_commit: ts,
                    in_main: false,
                    fleet_managed: false,
                }),
            );
            e.ts = ts;
            e
        };
        let mut gone = ev(
            ActorKind::Host,
            Known::WorktreeGone(crate::event::WorktreeGone {
                host: "h".into(),
                path: "/w/a".into(),
            }),
        );
        let t = Utc::now();
        gone.ts = t;
        let key = worktree_key("h", "/w/a");
        let before = state(t - chrono::Duration::minutes(1));
        let after = state(t + chrono::Duration::minutes(1));
        assert!(
            fold_all(vec![before.clone()]).worktrees.contains_key(&key),
            "control"
        );
        assert!(
            !fold_all(vec![gone.clone(), before])
                .worktrees
                .contains_key(&key),
            "a delayed observation is refused"
        );
        assert!(
            fold_all(vec![gone, after]).worktrees.contains_key(&key),
            "a newer one is a new tree"
        );
    }

    /// #640 wire rule: a `spawn.requested` as the previous release writes it (`replaces` is the
    /// agent id, no `handoff`) still parses strictly and moves the same state machine.
    #[test]
    fn an_old_shape_handoff_still_parses_and_folds() {
        use crate::handoff::Handoff;
        let ev = |id: &str,
                  actor: &str,
                  kind: &str,
                  ty: &str,
                  re: Option<&str>,
                  data: serde_json::Value| {
            let mut v = serde_json::json!({
                "v": 1, "id": id, "ts": "2026-01-01T00:00:00Z", "actor": {"kind": kind, "id": actor},
                "project": "p", "type": ty, "data": data,
            });
            if let Some(re) = re {
                v["re"] = re.into();
            }
            crate::event::parse_strict(&v).unwrap();
            serde_json::from_value::<Event>(v).unwrap()
        };
        let asked = |name: &str, replaces: Option<&str>| {
            let mut v = serde_json::json!({
                "name": name, "agent": format!("agent:h/s/{name}"), "host": "h", "session": "s",
                "repo": "o/r", "branch": "b", "profile": "p", "brief": "x", "why": "t",
            });
            if let Some(r) = replaces {
                v["replaces"] = r.into();
            }
            v
        };
        let first = "01ARZ3NDEKTSV4RRFFQ69G5FA1";
        let second = "01ARZ3NDEKTSV4RRFFQ69G5FA2";
        let lead = "agent:h/s/lead";
        let mut s = State::default();
        s.apply(&ev(
            first,
            lead,
            "agent",
            "spawn.requested",
            None,
            asked("a", None),
        ));
        s.apply(&ev(
            second,
            lead,
            "agent",
            "spawn.requested",
            None,
            asked("a-2", Some("agent:h/s/a")),
        ));
        assert!(
            matches!(&s.spawns[first].handoff, Handoff::Requested { spawn, .. } if spawn == second)
        );
        s.apply(&ev(
            "01ARZ3NDEKTSV4RRFFQ69G5FA3",
            "host:h",
            "host",
            "spawn.result",
            Some(second),
            serde_json::json!({"agent": "agent:h/s/a-2", "ok": true}),
        ));
        assert!(
            matches!(&s.spawns[first].handoff, Handoff::Replaced { by, .. } if by == "agent:h/s/a-2")
        );
    }

    #[test]
    fn stall_ladder_folds_classified_pushed_delivered_escalated_and_resets() {
        use crate::stall::Ladder;

        let t0: DateTime<Utc> = "2026-12-01T10:00:00Z".parse().unwrap();
        let at = |m: i64| t0 + chrono::Duration::minutes(m);
        let host_ev = |host: &str, m: i64, re: Option<&str>, body: Known| {
            let mut env = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{host}"),
                },
                "p",
                body,
            );
            if let Some(r) = re {
                env = env.re(r);
            }
            let mut e = env.into_event();
            e.ts = at(m);
            e
        };
        let a = "agent:h/s/a";
        let l1 = "agent:h/s/l1";
        let l2 = "agent:h/s/l2";
        let root = "agent:h/s/root";

        let mut s = State::default();
        let up1 = host_ev(
            "h",
            0,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        let s1 = up1.id.clone();
        s.apply(&up1);
        for id in [l1, l2, root] {
            s.apply(&host_ev(
                "h",
                0,
                None,
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    pane: Some(format!("w:{id}")),
                    state: AgentState::Idle,
                }),
            ));
        }
        assert!(s.stalls.is_empty());

        // Classify -> Classified
        s.apply(&host_ev(
            "h",
            10,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Waiting),
                detail: "idle".into(),
                until: None,
                session: Some(s1.clone()),
            }),
        ));
        assert!(matches!(
            s.stalls.get(a),
            Some(Ladder::Classified {
                session,
                cause: StuckCause::Waiting,
                ..
            }) if session == &s1
        ));

        // Push -> Pushed
        let push1 = host_ev(
            "h",
            20,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: l1.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "idle for 20m".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&push1);
        assert!(matches!(
            s.stalls.get(a),
            Some(Ladder::Pushed {
                to,
                msg_id,
                delivered: None,
                ..
            }) if to == l1 && msg_id == &push1.id
        ));

        // Duplicate push is refused.
        let push_dup = host_ev(
            "h",
            21,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: l1.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "dup".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&push_dup);
        assert_eq!(
            s.stalls[a].current_msg_id(),
            Some(push1.id.as_str()),
            "second push in one episode is refused"
        );

        // Delivery records first delivered timestamp; second delivery (re-ring) keeps the first.
        s.apply(&host_ev(
            "h",
            22,
            Some(&push1.id),
            Known::MsgDelivered(MsgDelivered {
                to: l1.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            }),
        ));
        assert_eq!(s.stalls[a].current_delivery(), Some((l1, at(22))));
        s.apply(&host_ev(
            "h",
            25,
            Some(&push1.id),
            Known::MsgDelivered(MsgDelivered {
                to: l1.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(2),
                ack: true,
                session: None,
            }),
        ));
        assert_eq!(s.stalls[a].current_delivery(), Some((l1, at(22))));

        // Escalating back to l1 (already told) is refused.
        s.apply(&host_ev(
            "h",
            37,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: l1.into(),
                kind: "ESCALATED".into(),
                reference: a.into(),
                text: "esc".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(s.stalls.get(a), Some(Ladder::Pushed { .. })));

        // Escalate to l2 -> Escalated
        let esc1 = host_ev(
            "h",
            38,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: l2.into(),
                kind: "ESCALATED".into(),
                reference: a.into(),
                text: "esc to l2".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&esc1);
        assert!(matches!(
            s.stalls.get(a),
            Some(Ladder::Escalated {
                to,
                msg_id,
                delivered: None,
                ..
            }) if to == l2 && msg_id == &esc1.id
        ));
        assert!(s.stalls[a].already_told(l1));
        assert!(s.stalls[a].already_told(l2));

        // Late delivery for push1 does NOT mark esc1 delivered.
        s.apply(&host_ev(
            "h",
            39,
            Some(&push1.id),
            Known::MsgDelivered(MsgDelivered {
                to: l1.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(3),
                ack: true,
                session: None,
            }),
        ));
        assert_eq!(s.stalls[a].current_delivery(), None);

        // Delivery for esc1 succeeds.
        s.apply(&host_ev(
            "h",
            40,
            Some(&esc1.id),
            Known::MsgDelivered(MsgDelivered {
                to: l2.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            }),
        ));
        assert_eq!(s.stalls[a].current_delivery(), Some((l2, at(40))));

        // Escalate to root -> Escalated; escalating back to l1 or l2 is refused.
        let esc2 = host_ev(
            "h",
            56,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: root.into(),
                kind: "ESCALATED".into(),
                reference: a.into(),
                text: "esc to root".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&esc2);
        assert_eq!(s.stalls[a].current_msg_id(), Some(esc2.id.as_str()));
        for prev in [l1, l2, root] {
            s.apply(&host_ev(
                "h",
                57,
                Some(&s1),
                Known::MsgSent(MsgSent {
                    to: prev.into(),
                    kind: "ESCALATED".into(),
                    reference: a.into(),
                    text: "dup".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            ));
        }
        assert_eq!(s.stalls[a].current_msg_id(), Some(esc2.id.as_str()));

        // Re-up (host restart, same pane/program/state): keeps Escalated and updates session.
        let reup = host_ev(
            "h",
            58,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        let s2 = reup.id.clone();
        s.apply(&reup);
        assert!(matches!(
            s.stalls.get(a),
            Some(Ladder::Escalated { session, to, .. }) if session == &s2 && to == root
        ));

        // Agent works -> resets ladder to floored None (not active).
        s.apply(&host_ev(
            "h",
            60,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: Some(s2.clone()),
            }),
        ));
        assert!(matches!(
            s.stalls.get(a),
            Some(Ladder::None { floor: Some(_), .. })
        ));
        assert!(!s.stalls[a].is_active());

        // New episode in s2: a late push from s1 is refused, and a stale-ts push in s2 is refused.
        s.apply(&host_ev(
            "h",
            65,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Idle,
                session: Some(s2.clone()),
            }),
        ));
        s.apply(&host_ev(
            "h",
            70,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Waiting),
                detail: "idle".into(),
                until: None,
                session: Some(s2.clone()),
            }),
        ));
        s.apply(&host_ev(
            "h",
            75,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: l1.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "late".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(s.stalls.get(a), Some(Ladder::Classified { .. })));
        s.apply(&host_ev(
            "h",
            68,
            Some(&s2),
            Known::MsgSent(MsgSent {
                to: l1.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "stale same-session push".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(s.stalls.get(a), Some(Ladder::Classified { .. })));

        // agent.stuck clear -> None (floored at 80); a late AgentStuck at 78 cannot resurrect it.
        s.apply(&host_ev(
            "h",
            80,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: None,
                detail: "back".into(),
                until: None,
                session: Some(s2.clone()),
            }),
        ));
        assert!(!s.stalls.get(a).is_some_and(Ladder::is_active));
        s.apply(&host_ev(
            "h",
            78,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Waiting),
                detail: "late".into(),
                until: None,
                session: Some(s2.clone()),
            }),
        ));
        assert!(
            !s.stalls.get(a).is_some_and(Ladder::is_active),
            "late AgentStuck cannot resurrect a cleared episode"
        );
        // TELL-DIGEST delivery marks a batched STALLED push delivered too.
        s.apply(&host_ev(
            "h",
            85,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Waiting),
                detail: "idle again".into(),
                until: None,
                session: Some(s2.clone()),
            }),
        ));
        let push_dig = host_ev(
            "h",
            90,
            Some(&s2),
            Known::MsgSent(MsgSent {
                to: root.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "idle".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&push_dig);
        let digest = host_ev(
            "h",
            91,
            None,
            Known::MsgSent(MsgSent {
                to: root.into(),
                kind: TELL_DIGEST.into(),
                reference: "digest".into(),
                text: "batched".into(),
                closes: vec![push_dig.id.clone()],
                group: None,
            }),
        );
        s.apply(&digest);
        s.apply(&host_ev(
            "h",
            92,
            Some(&digest.id),
            Known::MsgDelivered(MsgDelivered {
                to: root.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            }),
        ));
        assert_eq!(s.stalls[a].current_delivery(), Some((root, at(92))));
        // Down drops the ladder row completely.
        s.apply(&host_ev(
            "h",
            95,
            None,
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: Some("closed".into()),
                session: Some(s2),
            }),
        ));
        assert!(!s.stalls.contains_key(a));
    }

    #[test]
    fn stall_ladder_does_not_collide_across_hosts_with_same_short_name() {
        use crate::stall::Ladder;

        let t0: DateTime<Utc> = "2026-12-01T10:00:00Z".parse().unwrap();
        let at = |m: i64| t0 + chrono::Duration::minutes(m);
        let host_ev = |host: &str, m: i64, re: Option<&str>, body: Known| {
            let mut env = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{host}"),
                },
                "p",
                body,
            );
            if let Some(r) = re {
                env = env.re(r);
            }
            let mut e = env.into_event();
            e.ts = at(m);
            e
        };
        let a1 = "agent:h1/s/a";
        let a2 = "agent:h2/s/a";
        let lead = "agent:h1/s/lead";

        let mut s = State::default();
        let up1 = host_ev(
            "h1",
            0,
            None,
            Known::AgentUp(AgentUp {
                agent: a1.into(),
                host: "h1".into(),
                kind: Some("claude".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        let up2 = host_ev(
            "h2",
            0,
            None,
            Known::AgentUp(AgentUp {
                agent: a2.into(),
                host: "h2".into(),
                kind: Some("claude".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        s.apply(&up1);
        s.apply(&up2);
        for (h, a, ses) in [("h1", a1, &up1.id), ("h2", a2, &up2.id)] {
            s.apply(&host_ev(
                h,
                10,
                None,
                Known::AgentStuck(AgentStuck {
                    agent: a.into(),
                    cause: Some(StuckCause::Waiting),
                    detail: "idle".into(),
                    until: None,
                    session: Some(ses.clone()),
                }),
            ));
        }

        // h1 pushes STALLED for its `a` -> only h1's agent moves to Pushed; h2's stays Classified.
        s.apply(&host_ev(
            "h1",
            20,
            Some(&up1.id),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "STALLED".into(),
                reference: a1.into(),
                text: "idle".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(s.stalls.get(a1), Some(Ladder::Pushed { .. })));
        assert!(matches!(s.stalls.get(a2), Some(Ladder::Classified { .. })));

        // Even a legacy short-name push from h1 never touches h2's agent.
        s.apply(&host_ev(
            "h1",
            21,
            None,
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "STALLED".into(),
                reference: "a".into(),
                text: "legacy".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(s.stalls.get(a2), Some(Ladder::Classified { .. })));
    }

    #[test]
    fn stall_ladder_survives_hung_heartbeat_and_deaf_flip() {
        use crate::stall::Ladder;

        let t0: DateTime<Utc> = "2026-12-01T10:00:00Z".parse().unwrap();
        let at = |m: i64| t0 + chrono::Duration::minutes(m);
        let host_ev = |m: i64, re: Option<&str>, body: Known| {
            let mut env = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            );
            if let Some(r) = re {
                env = env.re(r);
            }
            let mut e = env.into_event();
            e.ts = at(m);
            e
        };
        let a = "agent:h/s/a";
        let lead = "agent:h/s/lead";

        let mut s = State::default();
        let up = host_ev(
            0,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("codex".into()),
                pane: Some("w:1".into()),
                state: AgentState::Working,
            }),
        );
        let ses = up.id.clone();
        s.apply(&up);

        // HUNG while Working: agent.seen Working heartbeat must NOT reset Pushed.
        s.apply(&host_ev(
            30,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Unknown),
                detail: "hung".into(),
                until: None,
                session: Some(ses.clone()),
            }),
        ));
        s.apply(&host_ev(
            31,
            Some(&ses),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "HUNG".into(),
                reference: a.into(),
                text: "hung".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        s.apply(&host_ev(
            32,
            None,
            Known::AgentSeen(AgentSeen {
                agent: a.into(),
                session: ses.clone(),
                state: AgentState::Working,
            }),
        ));
        assert!(
            matches!(s.stalls.get(a), Some(Ladder::Pushed { .. })),
            "Working heartbeat keeps HUNG ladder intact"
        );

        // Leaving Working (turning Done) resets the HUNG ladder to inactive None.
        s.apply(&host_ev(
            35,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Done,
                session: Some(ses.clone()),
            }),
        ));
        assert!(!s.stalls.get(a).is_some_and(Ladder::is_active));

        // Deaf codex flip (#348): unread tell rung >= 2 times survives Done -> Working -> Done.
        let mut ask = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: lead.into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: a.into(),
                kind: "ASK".into(),
                reference: "1".into(),
                text: "status?".into(),
                closes: Vec::new(),
                group: None,
            }),
        )
        .into_event();
        ask.ts = at(40);
        s.apply(&ask);
        for (m, n) in [(41, 1), (45, 2)] {
            s.apply(&host_ev(
                m,
                Some(&ask.id),
                Known::MsgDelivered(MsgDelivered {
                    to: a.into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(n),
                    ack: true,
                    session: Some(ses.clone()),
                }),
            ));
        }
        s.apply(&host_ev(
            55,
            None,
            Known::AgentStuck(AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::Waiting),
                detail: "deaf".into(),
                until: None,
                session: Some(ses.clone()),
            }),
        ));
        s.apply(&host_ev(
            56,
            Some(&ses),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "STALLED".into(),
                reference: a.into(),
                text: "deaf".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        // Ring flips codex Done -> Working -> Done.
        s.apply(&host_ev(
            57,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: Some(ses.clone()),
            }),
        ));
        assert!(
            matches!(s.stalls.get(a), Some(Ladder::Pushed { .. })),
            "deaf Working blip preserves Pushed"
        );
        s.apply(&host_ev(
            58,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Done,
                session: Some(ses.clone()),
            }),
        ));
        assert!(
            matches!(s.stalls.get(a), Some(Ladder::Pushed { .. })),
            "deaf Working->Done preserves Pushed"
        );

        // Agent finally reads the tell and works -> ladder resets.
        let mut read = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: a.into(),
            },
            "p",
            Known::MsgRead(MsgRead {}),
        )
        .re(&ask.id)
        .into_event();
        read.ts = at(59);
        s.apply(&read);
        s.apply(&host_ev(
            60,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: Some(ses),
            }),
        ));
        assert!(!s.stalls.get(a).is_some_and(Ladder::is_active));
    }

    #[test]
    fn never_started_folds_notices_and_started_and_refuses_late_events() {
        use crate::stall::NeverStarted;

        let t0: DateTime<Utc> = "2026-12-01T10:00:00Z".parse().unwrap();
        let at = |m: i64| t0 + chrono::Duration::minutes(m);
        let host_ev = |m: i64, re: Option<&str>, body: Known| {
            let mut env = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            );
            if let Some(r) = re {
                env = env.re(r);
            }
            let mut e = env.into_event();
            e.ts = at(m);
            e
        };
        let a = "agent:h/s/a";
        let req = "agent:h/s/req";
        let lead = "agent:h/s/lead";

        let mut s = State::default();
        let up1 = host_ev(
            0,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("devin".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        let s1 = up1.id.clone();
        s.apply(&up1);
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Waiting { session }) if session == &s1
        ));

        // A spawn-reject SPAWN-FAILED (short name, error text) must NOT mark an up agent told.
        s.apply(&host_ev(
            1,
            None,
            Known::MsgSent(MsgSent {
                to: req.into(),
                kind: "SPAWN-FAILED".into(),
                reference: "a".into(),
                text: "agent already up".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Waiting { .. })
        ));

        // QUOTA -> QuotaTold; duplicate refused (first msg_id stands).
        let q1 = host_ev(
            5,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "QUOTA".into(),
                reference: a.into(),
                text: "a is out of quota".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&q1);
        let q2 = host_ev(
            6,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "QUOTA".into(),
                reference: a.into(),
                text: "dup".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        s.apply(&q2);
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::QuotaTold { notice, .. }) if notice.msg_id == q1.id
        ));

        // SPAWN-FAILED (full id) -> RequesterTold; NEVER_STARTED -> Reported.
        s.apply(&host_ev(
            10,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: req.into(),
                kind: "SPAWN-FAILED".into(),
                reference: a.into(),
                text: "a never reached working".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::RequesterTold { .. })
        ));
        s.apply(&host_ev(
            11,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "NEVER_STARTED".into(),
                reference: a.into(),
                text: "a never reached working".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Reported { .. })
        ));

        // Re-up (host restart, same pane/program, Idle): preserves Reported with new session.
        let reup = host_ev(
            12,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("devin".into()),
                pane: Some("w:1".into()),
                state: AgentState::Idle,
            }),
        );
        let s2 = reup.id.clone();
        s.apply(&reup);
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Reported { session, .. }) if session == &s2
        ));

        // Reaching Working moves to terminal Started; notices after Started are refused.
        s.apply(&host_ev(
            15,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: Some(s2.clone()),
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Started { session }) if session == &s2
        ));
        s.apply(&host_ev(
            16,
            Some(&s2),
            Known::MsgSent(MsgSent {
                to: lead.into(),
                kind: "NEVER_STARTED".into(),
                reference: a.into(),
                text: "late".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Started { .. })
        ));

        // Down drops the row; new incarnation starts Waiting and refuses notices of old session s1.
        s.apply(&host_ev(
            20,
            None,
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: Some("closed".into()),
                session: Some(s2),
            }),
        ));
        assert!(!s.never_started.contains_key(a));
        let up3 = host_ev(
            25,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("devin".into()),
                pane: Some("w:2".into()),
                state: AgentState::Idle,
            }),
        );
        let s3 = up3.id.clone();
        s.apply(&up3);
        s.apply(&host_ev(
            26,
            Some(&s1),
            Known::MsgSent(MsgSent {
                to: req.into(),
                kind: "SPAWN-FAILED".into(),
                reference: a.into(),
                text: "late".into(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Waiting { session }) if session == &s3
        ));
        // Replacing pane without an intervening agent.down still starts fresh Waiting.
        let up4 = host_ev(
            30,
            None,
            Known::AgentUp(AgentUp {
                agent: a.into(),
                host: "h".into(),
                kind: Some("devin".into()),
                pane: Some("w:3".into()),
                state: AgentState::Idle,
            }),
        );
        let s4 = up4.id.clone();
        s.apply(&up4);
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Waiting { session }) if session == &s4
        ));
        // Pre-upgrade `/state` snapshot (agent up, `never_started` empty) receiving `Working`
        // persists `NeverStarted::Started`.
        s.never_started.clear();
        s.apply(&host_ev(
            35,
            None,
            Known::AgentState(AgentStateChanged {
                agent: a.into(),
                state: AgentState::Working,
                session: Some(s4.clone()),
            }),
        ));
        assert!(matches!(
            s.never_started.get(a),
            Some(NeverStarted::Started { session }) if session == &s4
        ));
    }
}
