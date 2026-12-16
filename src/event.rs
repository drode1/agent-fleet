//! The event envelope and the v1 core types. Strict on write, tolerant on read.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};

use crate::state::State;

/// Wire protocol. Bumped on a breaking change to the envelope or a core type.
pub const PROTOCOL: u32 = 1;
/// Version of the `agent-fleet api schema` document layout.
pub const SCHEMA_VERSION: u32 = 1;
/// Per-type schema version every v1 core type carries in `v`.
pub const TYPE_VERSION: u32 = 1;
/// Largest serialized event the hub accepts. Big content belongs in a file the event links to.
pub const MAX_EVENT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ActorKind {
    Agent,
    Human,
    Host,
    Hub,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Actor {
    pub kind: ActorKind,
    /// `agent:<host>/<session>/<name>`, `host:<name>`, `human:<handle>`.
    pub id: String,
}

/// An agent's lifecycle state, as the terminal multiplexer reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AgentState {
    Idle,
    Working,
    Blocked,
    Done,
    Unknown,
}

/// Why an agent is stuck, as its host reads it off the screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StuckCause {
    /// The program's account is out of quota.
    Quota,
    /// A short rate-limit wait: `until` is when to retry.
    RateLimit,
    /// A prompt sits in the input box, never sent.
    Unsent,
    /// The program's context is nearly full.
    ContextFull,
    /// An error on screen waits on a nudge or a human.
    Error,
    /// A pending permission or trust prompt.
    Permission,
    /// The program is asking the operator something.
    Question,
    /// The program reports an account problem (billing, hold, auth).
    Account,
    /// Its worktree holds or waits on a resource; a legitimate wait, not a hang.
    Resource,
    /// Its task is deliberately held: an open blocker or an unfinished dep.
    Held,
    /// Idle after working, nothing blocking on screen.
    Waiting,
    /// None of the above matched.
    Unknown,
}

impl StuckCause {
    pub fn name(self) -> &'static str {
        match self {
            Self::Quota => "quota",
            Self::RateLimit => "rate_limit",
            Self::Unsent => "unsent",
            Self::ContextFull => "context_full",
            Self::Error => "error",
            Self::Permission => "permission",
            Self::Question => "question",
            Self::Account => "account",
            Self::Resource => "resource",
            Self::Held => "held",
            Self::Waiting => "waiting",
            Self::Unknown => "unknown",
        }
    }
}

/// Task lifecycle, aligned with the A2A task states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    Submitted,
    Working,
    InputRequired,
    Completed,
    Failed,
    Canceled,
}

impl TaskState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }
}

/// An agent's declared level of responsibility, low to high.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum Level {
    Implementer,
    ImplementationLead,
    DomainLead,
    RootCoordinator,
}

impl Level {
    /// The short label views show, e.g. `impl-lead`.
    pub fn short(self) -> &'static str {
        match self {
            Self::Implementer => "impl",
            Self::ImplementationLead => "impl-lead",
            Self::DomainLead => "domain",
            Self::RootCoordinator => "root",
        }
    }
}

impl std::fmt::Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Implementer => "implementer",
            Self::ImplementationLead => "implementation-lead",
            Self::DomainLead => "domain-lead",
            Self::RootCoordinator => "root-coordinator",
        })
    }
}

/// A new event id. Ids of one process sort in the order they were issued, also within one
/// millisecond: an `agent.up` is refused when it is older than the session it would replace.
pub fn new_id() -> String {
    static IDS: std::sync::Mutex<Option<ulid::Generator>> = std::sync::Mutex::new(None);
    let mut ids = IDS.lock().unwrap_or_else(|p| p.into_inner());
    ids.get_or_insert_with(ulid::Generator::new)
        .generate()
        // 2^80 ids in one millisecond.
        .unwrap_or_else(|_| ulid::Ulid::new())
        .to_string()
}

/// Every event: the envelope fields plus a `type` tag and its `data`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(rename = "Event")]
pub struct Envelope<B> {
    /// ULID chosen by the writer. Appending the same id twice is a no-op.
    pub id: String,
    /// Schema version of this event's type.
    pub v: u32,
    pub ts: DateTime<Utc>,
    pub actor: Actor,
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// The event this one answers or follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub re: Option<String>,
    #[serde(flatten)]
    pub body: B,
}

/// An event as read from a log: a core type, or anything else kept verbatim.
pub type Event = Envelope<Body>;

#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Known(Known),
    /// `{"type": …, "data": …}` that does not parse as a core type: an unknown type, or a known
    /// type whose `data` this binary cannot read. A newer `v` with readable `data` stays `Known`;
    /// `State::apply` skips it.
    Unknown(Value),
}

impl Serialize for Body {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Body::Known(k) => k.serialize(s),
            Body::Unknown(v) => v.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for Body {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = Value::deserialize(d)?;
        Ok(match Known::deserialize(&v) {
            Ok(k) => Body::Known(k),
            Err(_) => Body::Unknown(v),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "data", deny_unknown_fields)]
pub enum Known {
    #[serde(rename = "agent.up")]
    AgentUp(AgentUp),
    #[serde(rename = "agent.state")]
    AgentState(AgentStateChanged),
    #[serde(rename = "agent.seen")]
    AgentSeen(AgentSeen),
    #[serde(rename = "agent.down")]
    AgentDown(AgentDown),
    #[serde(rename = "agent.cleared")]
    AgentCleared(AgentCleared),
    #[serde(rename = "host.health")]
    HostHealth(Box<HostHealth>),
    #[serde(rename = "agent.usage")]
    AgentUsage(AgentUsage),
    #[serde(rename = "agent.role")]
    AgentRole(AgentRole),
    #[serde(rename = "agent.renamed")]
    AgentRenamed(AgentRenamed),
    #[serde(rename = "agent.quota")]
    AgentQuota(AgentQuota),
    #[serde(rename = "worktree.state")]
    WorktreeState(WorktreeState),
    #[serde(rename = "worktree.gone")]
    WorktreeGone(WorktreeGone),
    #[serde(rename = "worktree.retiring")]
    WorktreeRetiring(WorktreeRetiring),
    #[serde(rename = "worktree.retire_ended")]
    WorktreeRetireEnded(WorktreeRetireEnded),
    #[serde(rename = "worktree.path_retire_requested")]
    WorktreePathRetireRequested(WorktreePathRetireRequested),
    #[serde(rename = "worktree.path_retire_result")]
    WorktreePathRetireResult(WorktreePathRetireResult),
    #[serde(rename = "worktree.procs")]
    WorktreeProcs(WorktreeProcs),
    #[serde(rename = "resource.taken")]
    ResourceTaken(ResourceHold),
    #[serde(rename = "resource.waiting")]
    ResourceWaiting(ResourceHold),
    #[serde(rename = "resource.released")]
    ResourceReleased(ResourceReleased),
    #[serde(rename = "resource.limit")]
    ResourceLimit(ResourceLimit),
    #[serde(rename = "kill.refused")]
    KillRefused(KillRefused),
    #[serde(rename = "pane.refused")]
    PaneRefused(PaneRefused),
    #[serde(rename = "task.created")]
    TaskCreated(TaskCreated),
    #[serde(rename = "task.assigned")]
    TaskAssigned(TaskAssigned),
    #[serde(rename = "task.unassigned")]
    TaskUnassigned(TaskUnassigned),
    #[serde(rename = "task.state")]
    TaskState(TaskStateChanged),
    #[serde(rename = "task.dep.added")]
    DepAdded(Dep),
    #[serde(rename = "task.dep.removed")]
    DepRemoved(Dep),
    #[serde(rename = "blocker.raised")]
    BlockerRaised(BlockerRaised),
    #[serde(rename = "blocker.resolved")]
    BlockerResolved(BlockerResolved),
    #[serde(rename = "ask.raised")]
    AskRaised(AskRaised),
    #[serde(rename = "ask.answered")]
    AskAnswered(AskAnswered),
    #[serde(rename = "ask.withdrawn")]
    AskWithdrawn(AskWithdrawn),
    #[serde(rename = "msg.sent")]
    MsgSent(MsgSent),
    #[serde(rename = "msg.delivered")]
    MsgDelivered(MsgDelivered),
    #[serde(rename = "msg.read")]
    MsgRead(MsgRead),
    #[serde(rename = "handoff")]
    Handoff(Handoff),
    #[serde(rename = "spawn.requested")]
    SpawnRequested(Box<SpawnRequested>),
    #[serde(rename = "spawn.started")]
    SpawnStarted(SpawnStarted),
    #[serde(rename = "spawn.result")]
    SpawnResult(SpawnResult),
    #[serde(rename = "spawn.followup")]
    SpawnFollowup(SpawnFollowup),
    #[serde(rename = "spawn.queued")]
    SpawnQueued(SpawnQueued),
    #[serde(rename = "spawn.unqueued")]
    SpawnUnqueued(SpawnUnqueued),
    #[serde(rename = "spawn.retry")]
    SpawnRetry(SpawnRetry),
    #[serde(rename = "retire.requested")]
    RetireRequested(RetireRequested),
    #[serde(rename = "retire.result")]
    RetireResult(RetireResult),
    #[serde(rename = "trees.requested")]
    TreesRequested(TreesRequested),
    #[serde(rename = "trees.result")]
    TreesResult(TreesResult),
    #[serde(rename = "merge.requested")]
    MergeRequested(MergeRequested),
    #[serde(rename = "merge.result")]
    MergeResult(MergeResult),
    #[serde(rename = "merge.done")]
    MergeDone(MergeDone),
    #[serde(rename = "review.verdict")]
    ReviewVerdict(ReviewVerdict),
    #[serde(rename = "review.posted")]
    ReviewPosted(ReviewPosted),
    #[serde(rename = "agent.unmanaged")]
    AgentUnmanaged(AgentUnmanaged),
    #[serde(rename = "proc.orphaned")]
    ProcessOrphaned(ProcessOrphaned),
    #[serde(rename = "proc.service")]
    ProcessService(ProcessService),
    #[serde(rename = "proc.kept")]
    ProcessKept(ProcessKept),
    #[serde(rename = "proc.unkept")]
    ProcessUnkept(ProcessUnkept),
    #[serde(rename = "proc.detached")]
    ProcessDetached(ProcessDetached),
    #[serde(rename = "proc.hog")]
    ProcessHog(ProcessHog),
    #[serde(rename = "proc.hung")]
    ProcessHung(ProcessHung),
    #[serde(rename = "agent.stuck")]
    AgentStuck(AgentStuck),
    #[serde(rename = "agent.signal")]
    AgentSignal(AgentSignal),
    #[serde(rename = "update.requested")]
    UpdateRequested(UpdateRequested),
    #[serde(rename = "update.result")]
    UpdateResult(UpdateResult),
    #[serde(rename = "sweep.requested")]
    SweepRequested(SweepRequested),
    #[serde(rename = "sweep.result")]
    SweepResult(SweepResult),
    #[serde(rename = "rotate.nudged")]
    RotateNudged(RotateNudged),
    #[serde(rename = "rotate.started")]
    RotateStarted(RotateStarted),
    #[serde(rename = "rotate.failed")]
    RotateFailed(RotateFailed),
}

/// The host asked the root coordinator `agent` to rotate its `session` (an `agent.up` id), for
/// `why`. The tell carries the instructions; this event carries the session-scoped fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RotateNudged {
    pub agent: String,
    pub session: String,
    pub why: String,
}

/// `agent` started rotation `attempt` of its `session`. Attempts increase monotonically for an
/// agent id; events of an older one or another session are refused.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RotateStarted {
    pub agent: String,
    pub session: String,
    pub attempt: u32,
}

/// #458: `agent-fleet coordinator rotate` failed to hand the root coordinator `agent` to a fresh
/// session, for `reason`. The rotating coordinator writes its own; its host writes the one
/// failure the session cannot, a detached finish process already gone. `session` and `attempt`
/// name the rotation they belong to; older writers omit them and the fold treats their reports
/// as legacy, never as facts about a newer session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RotateFailed {
    pub agent: String,
    pub reason: String,
    /// The session (`agent.up` id) whose rotation failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    /// Whether the old session had already left the pane, so no coordinator is necessarily up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_shell: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentUp {
    pub agent: String,
    pub host: String,
    /// Agent program, e.g. `claude`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub state: AgentState,
    /// Multiplexer pane currently hosting the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pane: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentStateChanged {
    pub agent: String,
    pub state: AgentState,
    /// The session (`agent.up` event id) this state belongs to; the fold refuses another
    /// session's (#455). Absent from older writers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// An agent already up seen again in the same session after reconnecting: the
/// heartbeat of the session its `agent.up` opened. Only `agent.up` opens a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentSeen {
    pub agent: String,
    /// The id of the `agent.up` that opened the session.
    pub session: String,
    pub state: AgentState,
}

/// Historical name restoration or adoption record, preceding the matching `agent.up`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentRenamed {
    /// The agent's full id after the rename.
    pub agent: String,
    pub pane: String,
    /// The id it had until now (a pane-id name, `agent:<host>/<session>/<pane>`), when it had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// The rule that did it, e.g. `pane-name-memory`.
    pub rule: String,
}

/// The conversation that was rung is over: the program changed session in place (`/clear`) or
/// its pane is back at a shell. Those tells have had no ring.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentCleared {
    pub agent: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentDown {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The session (`agent.up` event id) this down ends; the fold refuses another session's
    /// (#455). Absent from older writers: then it ends whichever session is up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HostHealth {
    pub host: String,
    /// Bytes available to unprivileged users on the worktree volume, from the last disk sample.
    pub disk_free: u64,
    pub disk_total: u64,
    pub agents: u32,
    /// The machine's load, core count and memory. Absent in reports from before host-load
    /// heartbeats, or when the platform cannot read them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineStats>,
    /// When the disk numbers were sampled, and the cached `dust` breakdown of what uses them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskReport>,
    /// Repositories this host serves (`[repos]` merged with its `--repo` flags), so routing can
    /// tell whether another host can take a spawn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    /// Of those, the ones whose checkout Claude Code would ask to trust ("Is this a project you
    /// trust?") for one of the repository's claude profiles: the fleet never answers it, so no
    /// claude reviewer of that repository is placed on this host (#487). Sent by every host that
    /// can read its config, empty or not: absent (an older host) proves nothing, so no reviewer
    /// is moved there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_untrusted: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<HostStats>,
    /// The commit the host's binary was built from; absent when built outside a git checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// Since when the host's fetch has found `origin/main` ahead of `commit`; absent when it is
    /// not behind, or cannot tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behind_since: Option<DateTime<Utc>>,
}

/// One machine's load and memory at a `host.health` report. Load is the system load average;
/// memory is bytes. `cores` is the online CPU count the load is compared against.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MachineStats {
    pub load1: f64,
    pub load5: f64,
    pub load15: f64,
    pub cores: u32,
    pub memory_used: u64,
    pub memory_total: u64,
    /// Swap in use and provisioned, bytes; zero when the platform cannot read them.
    #[serde(default)]
    pub swap_used: u64,
    #[serde(default)]
    pub swap_total: u64,
}

/// One large directory in a host's cached disk-use breakdown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiskEntry {
    /// What it measures: `worktrees` (one worktree), `cache`, `swap`, or `other` (used minus
    /// everything measured, never walked).
    pub root: String,
    pub path: String,
    pub bytes: u64,
    /// The fleet-spawned agent a cache path is attributed to through its spawn record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// The disk sample `disk_free`/`disk_total` came from. Free space is statvfs, never a traversal;
/// `breakdown` is the separate, cached `dust` answer to what uses the space.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiskReport {
    pub sampled_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakdown_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub breakdown: Vec<DiskEntry>,
}

/// The host agent's own vitals. Counters run from the host's start, so a drop in `uptime_s`
/// between two reports is a restart.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HostStats {
    pub uptime_s: u64,
    /// Peak resident memory of the host process.
    pub max_rss_kb: u64,
    /// User + system CPU time of the host process.
    pub cpu_ms: u64,
    /// Doorbells typed into an agent.
    pub rings: u64,
    /// Rings that failed or were not followed by `working`.
    pub ring_failures: u64,
    /// Failed OpenCode calls and dropped subscriptions. Keep the journal wire key
    /// readable by earlier hubs, whose decoder rejects unknown fields.
    #[serde(rename = "herdr_errors", alias = "opencode_errors")]
    pub opencode_errors: u64,
    /// Events this host could neither send nor spool.
    pub write_failures: u64,
    /// Events this host sent to the spool instead of the hub.
    pub spooled: u64,
}

/// What an agent's processes cost: the pane's whole process tree, sampled by its host.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentUsage {
    pub agent: String,
    /// Memory, CPU and process count are measured on Linux only; elsewhere just `cwd` is sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_kb: Option<u64>,
    /// CPU since the previous sample, in percent of one core.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_pct: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub procs: Option<u32>,
    /// Where the agent works.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The session (`agent.up` id) the sample is of; the fold refuses another one's (#502).
    /// Absent from older writers: then whichever session is up takes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// An agent's declared level and the lead it reports to. Without `level` the agent's role is
/// removed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentRole {
    pub agent: String,
    /// Roles plugin model role, independent of Fleet responsibility level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<Level>,
    /// Whom the agent reports to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<String>,
    /// What a domain lead owns, e.g. `payments`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
}

/// The usage quota one agent program account reports on a host, e.g. claude's `5h` and `week`
/// windows. Each machine is logged in to its own accounts, so the quota is per host. Sent when anything
/// but `read_at` changes, and once at host start; agy's probe is the exception, republished so
/// its `read_at` keeps proving freshness.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentQuota {
    pub host: String,
    /// The quota account key: usually the agent program (`claude`); a claude profile with its own
    /// `CLAUDE_CONFIG_DIR` reports as `claude@<configured value, with non-path characters percent-encoded>`. A plain string, so a new program needs no schema change.
    pub kind: String,
    pub windows: Vec<QuotaWindow>,
    /// The account's plan, when the program reports it, e.g. `plus`, `Pro`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// The program reports it is out of quota.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub exhausted: bool,
    /// When the numbers were read at the source: their staleness, not the scan's.
    pub read_at: DateTime<Utc>,
}

/// One quota window: `used_pct` of the limit spent, resetting at `resets_at`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QuotaWindow {
    /// The window's name, e.g. `5h`, `day`, `week`.
    pub name: String,
    /// 0–100.
    pub used_pct: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<DateTime<Utc>>,
}

/// A git worktree on a host, as its last scan found it. Sent when it changes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreeState {
    pub host: String,
    pub path: String,
    /// The main checkout the worktree belongs to.
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub head: String,
    /// Commits on HEAD that no remote has.
    pub unpushed: u32,
    /// Modified and untracked files.
    pub dirty: u32,
    /// Of `dirty`, submodule pointers that moved.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dirty_submodules: u32,
    /// Files changed against the default branch, plus dirty ones; at most `MAX_FILES`.
    pub files: Vec<String>,
    pub last_commit: DateTime<Utc>,
    /// Everything this branch changed is already in the default branch (merged, squashed or
    /// never started): it holds no work of its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_main: bool,
    /// Legacy tree classification. Never sufficient proof of ownership for removal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[serde(rename = "herdr")]
    pub fleet_managed: bool,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Most files a `worktree.state` lists.
pub const MAX_FILES: usize = 200;

/// Processes running in a worktree that no agent's process tree holds: dev servers, databases,
/// test runs, shells. Sent each scan while there are any, then once with `procs: 0`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreeProcs {
    pub host: String,
    pub path: String,
    pub procs: u32,
    pub rss_kb: u64,
    pub cpu_pct: u32,
    /// Distinct process names, at most 8.
    pub names: Vec<String>,
    /// At most 20.
    pub pids: Vec<u32>,
    /// The directory is gone: nothing that could stop these processes knows they are there.
    pub orphaned: bool,
    /// When the scan's process table read began. The pid list is legacy evidence with no
    /// per-pid start times; this conservative read time is its reuse bound. Absent only in
    /// records written before the field existed, which fail closed as kill proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_at: Option<DateTime<Utc>>,
}

/// A process holds (`resource.taken`) or queues for (`resource.waiting`) a resource on its host:
/// a lock the host reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceHold {
    pub host: String,
    /// The host's name for it, e.g. `sim` or `build.1`.
    pub resource: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// What the process says it is doing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// When it took the resource or joined the queue.
    pub since: DateTime<Utc>,
}

/// `pid` let go of the resource or left its queue. Without `pid`: nobody holds or waits for it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceReleased {
    pub host: String,
    pub resource: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
}

/// A capacity rule: at most `max` worktrees hold any of `resources` on `host` at once, until
/// `until`. Replaces the rule of the same `name`; an empty `resources` removes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceLimit {
    pub host: String,
    pub name: String,
    pub resources: Vec<String>,
    pub max: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
}

/// `agent-fleet kill` refused to signal `pid` on `host`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KillRefused {
    pub host: String,
    pub pid: u32,
    pub name: String,
    pub reason: String,
}

/// `agent-fleet hook bash` refused `command`: it types into
/// `pane` on `host`, which `agent` holds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PaneRefused {
    pub host: String,
    pub pane: String,
    pub agent: String,
    pub command: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreeGone {
    pub host: String,
    pub path: String,
}

/// A retire owns the tree (`tree::Tree::Retiring`): until `worktree.retire_ended`, no
/// `spawn.result` for a spawn that claims it is taken (#505).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreeRetiring {
    pub host: String,
    pub path: String,
    /// The host that runs the retire.
    pub by: String,
    pub at: DateTime<Utc>,
    /// The agent whose spawn claims the tree, when the tree is marked with one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// The retire of the tree ended: done or refused, the tree is no longer owned by it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreeRetireEnded {
    pub host: String,
    pub path: String,
    /// True: removed (`RetireDone`). False: kept (`RetireRefused`).
    pub done: bool,
    /// The `at` of the `worktree.retiring` this ends: the attempt. An end of any other attempt
    /// is refused (#505).
    pub at: DateTime<Utc>,
}

/// An operator asks one host to retire exactly one absolute worktree path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreePathRetireRequested {
    pub host: String,
    pub server: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide: Option<String>,
}

/// A host's terminal answer; this never retires an agent or releases its tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorktreePathRetireResult {
    pub host: String,
    pub path: String,
    pub ok: bool,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskCreated {
    pub title: String,
    /// Where the spec lives (an issue, a doc).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskAssigned {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<String>,
    /// The expected open time this assignment carries, copied from the spawn that caused it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expect>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskUnassigned {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskStateChanged {
    pub state: TaskState,
}

/// `task` is blocked by `on`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Dep {
    pub on: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BlockerRaised {
    pub what: String,
    /// Who or what has to act: an agent, a resource, an ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unblocks_when: Option<String>,
    /// A process on the raiser's host the block waits on (a lock holder). That host resolves
    /// the blocker once the pid is gone or no longer started at `started`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// When `pid` started, read when the blocker was raised: a reused pid started later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
}

/// Resolves the `blocker.raised` named by the envelope's `re`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BlockerResolved {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskRaised {
    pub question: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    /// A link to the context needed to answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Set on a host's escalation (#567): the stall only a person can clear, `<cause>@<host>`.
    /// One open ask per cause; the host withdraws it when the cause clears.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
}

/// An operator's answer to the `ask.raised` named by `re`, given on the board. The answer reaches
/// the asker as the `msg.sent` named by `msg`, written in the same step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskAnswered {
    /// A chosen option or free text.
    pub answer: String,
    /// An approval, not just an answer. Never implied by choosing an option.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub approve: bool,
    /// For an approval: the exact question text the approval applies to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approves: Option<String>,
    /// The `msg.sent` that carries the answer to the asker.
    pub msg: String,
}

/// The `ask.raised` named by `re` is dropped unanswered: a withdrawal decides nothing, so
/// unlike `ask.answered` it is agent-written — by the asker, an agent on the asker's lead
/// chain, or the root coordinator — or, for a host's escalation, host-written. The hub refuses
/// anyone else, and an ask already answered or withdrawn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskWithdrawn {
    /// Why the ask no longer needs an answer.
    pub reason: String,
}

/// A doorbell: a short prompt pointing at an event or a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MsgSent {
    /// A full agent id, or `coordinator`: whichever up agent holds the root-coordinator role
    /// when the message is delivered.
    pub to: String,
    /// What the recipient should do, e.g. `REVIEW`, `FYI`, `UNBLOCKED`.
    pub kind: String,
    /// The event or task the message is about.
    #[serde(rename = "ref")]
    pub reference: String,
    pub text: String,
    /// A host's `DEADLETTER` digest: the tells it hands over, each taken off its recipient's
    /// queue by this one event. A host's `UNREAD` letter: the further tells it hands back (marked,
    /// still queued).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub closes: Vec<String>,
    /// A broadcast: every recipient's `msg.sent` shares this id (`agent-fleet broadcast`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
}

/// The `msg.sent` named by `re` reached the agent, which then turned `observed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MsgDelivered {
    pub to: String,
    pub observed: AgentState,
    /// When the ring that worked was typed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rung: Option<DateTime<Utc>>,
    /// Rings it took, this one included.
    // `Some(0)`: closed unrung, a stale status report (host.rs delivery_loop).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    /// The ring asked for an ack (`(ack: agent-fleet read)`): the tell stays unread, and is rung
    /// again, until its recipient's `msg.read`. Absent on rings older than the ack.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ack: bool,
    /// The id of the `agent.up` of the recipient the ring was made to: a report naming an older
    /// one is refused. A rollback must land on a binary that reads it (the fold half of #504 or
    /// later): an older one refuses the whole log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// The recipient read the `msg.sent` named by `re` itself (`agent-fleet read`): its ack. Only
/// the agent the message reached counts; anyone else's `msg.read` is ignored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MsgRead {}

/// An unmanaged agent program on `host`, reported by the host's
/// process scan. `procs: 0`-style clearing: the next scan without it sends the same event minus
/// `program`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentUnmanaged {
    pub host: String,
    pub pid: u32,
    /// The program (`claude`, `devin`, `codex`); absent clears the report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// When it was first seen unmanaged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
}

/// A process an agent started that the watch tick found hung: at most 1% CPU, no change to a
/// stdout/stderr file, and no new or working child for two ticks in a row. `pid` is the
/// topmost hung process, `pids` it and every hung process under it. `evidence` absent clears
/// it (see `watch::to_clear`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessHung {
    pub host: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pids: Vec<u32>,
    /// The agent that started it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
    /// CPU, the last output, the deepest descendant's command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    /// When it was first found hung.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// When the host last confirmed it hung; it re-reports every tick it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked: Option<DateTime<Utc>>,
    /// Who has been told about this hang. Absent on a report from a binary that does not write
    /// it: the fold then keeps the notice it already holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<HangNotice>,
}

/// How far the notice of one hung process has gone. It only moves forward: `Untold`, then
/// `OwnerTold`, then `Escalated` (`hang_next` in `state.rs` is the table).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HangNotice {
    Untold,
    OwnerTold { at: DateTime<Utc> },
    Escalated { at: DateTime<Utc> },
}

/// A process on the writer's host doctor proved an orphan: reparented to init with its
/// device gone, a lock's recorded owner dead, or a reparented leftover of a retired,
/// deleted or unheld worktree. `why` absent clears it — the process is gone or somebody's
/// parent chain claimed it. A positive proof without `started` folds nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessOrphaned {
    pub host: String,
    pub pid: u32,
    /// Where it runs, when the platform reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The proof: `"group leader dead"`, `"device gone"`, `"<resource> lock owner dead"`,
    /// `"worktree retired"`, `"worktree gone"`, `"stray in an unheld worktree"`, or
    /// `"stray in a live worktree"` (reported, but the fleet never proves it killable —
    /// the tree's own agent can still `kill` it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// When the proof first held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// The proved process's start time: the process-attempt id. A positive proof without it
    /// folds nothing, and a kill matches the live process against it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
}

/// A process on the writer's host a service manager runs: a member of a systemd
/// `*.service` cgroup on Linux (a `*.scope` — a login session, a pane — is never one),
/// or a job `launchctl list` names on macOS. Reported only for pids an orphan proof
/// would otherwise hold. Service-managed is intentional: the watch never proves it an
/// orphan and `proc`/`ps`/`doctor` show it kept. `unit` absent clears it — the process
/// is gone or its cgroup moved. A positive report without `started` folds nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessService {
    pub host: String,
    pub pid: u32,
    /// The unit or label that owns it, e.g. `"nginx.service"`; absent clears the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// The process's start time: the record dies with the process it named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
}

/// An agent's declaration that a process on `host` it runs on purpose is not an orphan:
/// the watch skips it and `proc`/`ps`/`doctor` show it kept, until `until` passes, the
/// process exits (`proc.unkept`), the owning `agent` retires, or — with no `until`
/// set — the owning agent stays down past a restart's length. A descendant inside the
/// declared `cwd` tree, started at or after the kept process, shares the cover. Written by the owning agent or its lead — or,
/// for a process no worktree owns, by the agent named in `--for` itself, a domain-lead or
/// the root-coordinator (`agent` is then `--for` or the caller). A second keep for the same
/// `<host>:<pid>` replaces the first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessKept {
    pub host: String,
    pub pid: u32,
    /// The agent the process belongs to; its retire ends the keep.
    pub agent: String,
    /// Why it runs on purpose, e.g. `"serving the review build"`.
    pub why: String,
    /// When the keep lapses on its own; absent means until retire or the process exits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    /// The process's start time: the keep dies with the process it named.
    pub started: DateTime<Utc>,
    /// Where the process ran when declared: a descendant inside this tree, started at or
    /// after the kept process, is covered by the same keep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

/// The host's scan ends a keep because the process attempt it names is gone or a zombie;
/// another start on the pid is no end (a stepped clock moves a Linux start). Only the keep's own host writes it; a start that does not name the
/// standing keep's attempt folds nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessUnkept {
    pub host: String,
    pub pid: u32,
    /// The process start time of the attempt whose keep ends.
    pub started: DateTime<Utc>,
}

/// A job `agent` started on `host` with `agent-fleet run --detach`: `pid` is the leader,
/// which `run` made its own process group, so `pid` is also the group id. While the
/// leader lives the group is `agent`'s however it reparents — never an orphan, the watch
/// covers it like the agent's own. Retire reports remaining jobs without stopping them.
/// `started` pins the leader against pid reuse; `started` absent clears the record — the
/// host's scan found the leader gone — and only that host may clear it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessDetached {
    pub host: String,
    /// The leader's pid — also its process-group id.
    pub pid: u32,
    /// The agent the job belongs to. Retire leaves the group running.
    pub agent: String,
    /// The command line it started, for `ps` to show.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<String>,
    /// The leader's start time; absent clears the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
    /// The session the job started in (Linux `/proc/<pid>/stat`): its processes stay its
    /// agent's once the leader exits or they leave the group, even when their environment is
    /// unreadable (#470).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<u32>,
}

/// A process group on the writer's host that stayed at or over 50% CPU for three scans and at
/// least 15 minutes while no agent pane or held lock owned it. `cpu_pct` and `stopped` both
/// absent clears the report; `stopped` records what the host's kill path did to a group every
/// member of which was a proved orphan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessHog {
    pub host: String,
    /// The process-group id.
    pub pgid: u32,
    /// Live members when the sample was taken.
    pub procs: u32,
    /// The first members, at most `hog::MAX_PIDS`; shorter than `procs` when truncated.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pids: Vec<u32>,
    /// Summed CPU in percent of one core; absent with `stopped` absent clears the report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_pct: Option<u32>,
    /// Root-first parent chain of the hottest member, `name(pid)` entries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chain: Vec<String>,
    /// The oldest member start: group identity against pgid reuse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
    /// When the first hot sample in this run was taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// How the stop ended, as the stop path reports it (for example `stopped 100 TERM, 101 TERM`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<DateTime<Utc>>,
}

/// Why an agent on the writer's host is stopped, read off its screen. Sent when the cause
/// appears or changes; `cause` absent clears the record once the agent works again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentStuck {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<StuckCause>,
    /// What the screen showed, or what was done about it.
    pub detail: String,
    /// When the condition lifts: a quota window's reset, a rate-limit's retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    /// The session (`agent.up` id) the record is about; the fold refuses another one's (#477).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// A structured signal from the agent's own program — a harness hook (`agent-fleet hook
/// signal` / the statusline wrapper) writes it, or the host does for a program whose log is
/// the structured stream (agy). `prompt` and `turn_end` open a new episode:
/// the fold drops the agent's stored signal on them. `detail` carries the program's own
/// text (an error message, a question) when there is one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentSignal {
    pub agent: String,
    /// The agent program, e.g. `claude`; a plain string, so a new program needs no schema change.
    pub program: String,
    /// What the program said: `rate_limit`, `error`, `account`, `permission`, `idle`,
    /// `question`, `quota`, `resumed`, `compacting`, `context_full`, `prompt`, `turn_end`.
    pub signal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// `agent-fleet spawn` (or `handoff`) asks the host agent on `host` to create a worktree (or a
/// workspace in an existing one), start the agent and give it the brief. The requester and the
/// host may be on different machines.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnRequested {
    /// The agent's name in its session.
    pub name: String,
    /// The full id it will have: `agent:<host>/<session>/<name>`.
    pub agent: String,
    pub host: String,
    /// Logical server label used in the Fleet agent address.
    pub session: String,
    /// `owner/repo`; the host maps it to a checkout (`agent-fleet repo add`, `host --repo`).
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<u64>,
    pub branch: String,
    /// The routing profile that was picked. The host resolves its `kind`, `args`, `unset_env`,
    /// `env` and the `ready` script from its checkout's `.agent-fleet/fleet.toml`, else the machine's
    /// — a request never carries executable configuration.
    pub profile: String,
    /// Explicit Roles plugin selection, overriding profile and level defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_role: Option<String>,
    /// The rendered brief.
    pub brief: String,
    /// The `agent.role` level declared once the agent is up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<Level>,
    /// Whom the agent reports to; absent means the requester.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<String>,
    /// An existing checkout: open a workspace there instead of creating a worktree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Run in the host's own checkout of `repo`: no worktree, no branch, and retire only closes
    /// the pane. Mutually exclusive with `worktree`, except that a handoff carrying an in-place
    /// checkout forward sets both: `worktree` pins the checkout the replaced agent used.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_place: bool,
    /// The spawn request id of the agent incarnation to close once the new one has taken its
    /// brief (a handoff). Events written before #640 name the agent id instead; the fold reads
    /// both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
    /// Which initiator asked for the handoff, when `replaces` is set. Absent on events written
    /// before #640.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<crate::handoff::Why>,
    /// How long the task is expected to stay open; fixed here so a later config or profile
    /// change does not rewrite history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expect>,
    /// Every step of the routing decision, for the views.
    pub why: String,
}

/// Where an expected task duration came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum ExpectSource {
    /// `agent-fleet spawn --expect`.
    Flag,
    /// The routing profile's p90 minutes-to-done over the last 14 days at spawn time.
    ProfileP90,
    /// `[slow] default_expect`: no flag and no profile history.
    Default,
}

/// How long a task is expected to stay open, fixed when it is spawned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    pub seconds: u64,
    pub source: ExpectSource,
}

/// The `spawn.requested` named by `re`, answered by the host that ran it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnResult {
    pub agent: String,
    pub ok: bool,
    /// The pane the agent runs in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pane: Option<String>,
    /// The worktree or checkout the agent works in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Non-fatal launch warning, such as use of a fallback model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// A conditional request materialized as an ordinary event by the hub sequencer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnFollowup {
    pub generation: String,
    pub effect: SpawnFollowupEffect,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_role: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SpawnFollowupEffect {
    Role,
    Task,
}

/// The host began the `spawn.requested` named by `re` and will run it. Written before the host
/// touches a worktree, pane or agent, so a restarted host can tell a spawn its old run began
/// from one nobody started (#503). `run` names the host process that began it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnStarted {
    pub agent: String,
    pub run: String,
}

/// A spawn refused because its host is over its load, disk, memory or swap limit, kept for the
/// host it was asked on to start once the limits allow (`queued::serve`). The actor is the
/// requester: the start is written as it, and its lead hears of one that cannot start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnQueued {
    /// `owner/repo#N`, or `owner/repo` for work with no issue.
    pub target: String,
    /// The `agent-fleet spawn` arguments that start it, the target first.
    pub args: Vec<String>,
    /// The host that retries it: the one `spawn` ran on.
    pub host: String,
    /// The directory `spawn` ran in, where the retry runs too.
    pub dir: String,
    /// Why it was refused.
    pub reason: String,
}

/// How a queued spawn left the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Unqueued {
    /// `spawn.requested` was written.
    Started,
    /// The requester took it out (`agent-fleet unqueue`).
    Dropped,
    /// It could not start within `queued::MAX_WAIT`; its lead was told.
    Expired,
    /// The retry failed for a reason other than the limits; its lead was told.
    Failed,
}

/// The `spawn.queued` named by `re` leaves the queue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnUnqueued {
    pub outcome: Unqueued,
    /// What the retry printed, or why it was dropped.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

/// The entry's host begins attempt `attempt` of the retry on the `spawn.queued` named by `re`:
/// written before the retry's child runs, so a host that stops mid-attempt can tell it from a
/// retry nobody ran. Only the entry's host may write one, and only a newer attempt than the
/// entry's moves it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnRetry {
    /// The 1-based attempt the host is starting.
    pub attempt: u32,
}

/// `agent-fleet retire` run on a host that is not the agent's asks the agent's host to run the
/// retire itself: the pane, the locks and the repository's hook are all that host's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetireRequested {
    /// The agent's full id: `agent:<host>/<session>/<name>`.
    pub agent: String,
    /// The host that runs it: the agent's.
    pub host: String,
    /// `delete`, `keep` or `stash`: what to do with real uncommitted changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide: Option<String>,
    /// The rule that asked, when a rule and not a person did: `idle.auto_retire`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// `--replace-lead <reason>`: why a standing lead may be retired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_lead: Option<String>,
}

/// How a retire ended. Only `retired`, `stashed` and `gone` mean the agent is retired: they
/// alone release its tasks, drop its process keeps and ask other hosts for its trees (#507).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetireOutcome {
    Retired,
    /// Retired after the uncommitted changes were saved as a patch.
    Stashed,
    /// `--decide keep`: nothing removed, the agent stays.
    Kept,
    /// The tree was already gone.
    Gone,
    Refused,
    /// No host ran it within the request's age limit.
    Expired,
}

impl RetireOutcome {
    pub fn removed(self) -> bool {
        matches!(self, Self::Retired | Self::Stashed | Self::Gone)
    }

    /// Whether the asker got what it asked for.
    pub fn ok(self) -> bool {
        !matches!(self, Self::Refused | Self::Expired)
    }
}

impl RetireResult {
    pub fn new(agent: String, outcome: RetireOutcome, text: String) -> Self {
        Self {
            agent,
            ok: outcome.ok(),
            outcome: Some(outcome),
            text,
        }
    }

    pub fn outcome(&self) -> RetireOutcome {
        self.outcome.unwrap_or(if self.ok {
            RetireOutcome::Retired
        } else {
            RetireOutcome::Refused
        })
    }
}

/// The `retire.requested` named by `re`, answered by the host that ran it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetireResult {
    pub agent: String,
    /// False when nothing was retired: refused over uncommitted changes, or an error.
    pub ok: bool,
    /// What became of it. Absent from an older host: `ok` then reads as retired or refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<RetireOutcome>,
    /// What `agent-fleet retire` prints on that host.
    pub text: String,
}

/// A retire asks each other up host to take the trees the retired agent left there (its gates
/// run on another host over ssh): linked worktrees of any clone of `repo` that host knows, whose
/// directory name is the agent's (`cache::tree_owner`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TreesRequested {
    /// The retired agent's full id.
    pub agent: String,
    /// The host that takes them.
    pub host: String,
    /// `owner/repo`: the agent's repository.
    pub repo: String,
}

/// The `trees.requested` named by `re`, answered by the host it names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TreesResult {
    pub agent: String,
    /// False when the host could not look: no clone of the repository, or an error.
    pub ok: bool,
    /// What was taken and what stayed, with why (pids for a tree in use).
    pub text: String,
}

/// `agent-fleet merge` for a repository whose fleet.toml `[merge] host` names another host asks
/// that host to run the whole merge: the verdict, pin and head checks, its gate, `gh pr merge`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeRequested {
    /// `owner/repo`.
    pub repo: String,
    pub pr: u64,
    /// The approved head sha, or a prefix of it (7 to 40 hex digits).
    pub sha: String,
    /// The host that runs it.
    pub host: String,
    /// `--allow-pin-rewind`: the reason a submodule pin may move backwards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_pin_rewind: Option<String>,
    /// `--skip-review`: why a due independent review may be missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_review: Option<String>,
}

/// The `merge.requested` named by `re`, answered by the host that ran it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeResult {
    /// False when nothing was merged: a refusal, a failed gate, an expired request, or an error.
    pub ok: bool,
    /// What `agent-fleet merge` prints on that host: its last 4 KiB.
    pub text: String,
}

/// A PR's merge lifecycle ended — `agent-fleet merge` merged it or found it no longer open.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeDone {
    /// `owner/repo`.
    pub repo: String,
    pub pr: u64,
    /// The approved head that was merged.
    pub sha: String,
    /// The merge commit on the base branch, when `gh` reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// `--skip-review`: why a due independent review was missing, when it was overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_review: Option<String>,
}

/// What a `review.verdict` says of the sha it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Ready,
    Changes,
}

/// A verdict on a PR at a sha, written by `agent-fleet verdict` (which also posts the
/// `VERDICT:` comment, the human-readable trail). `merge` reads this event's fold, not the
/// comment's text: every fleet agent posts under one GitHub account, so a comment's author
/// cannot say whose verdict it is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReviewVerdict {
    /// `owner/repo`.
    pub repo: String,
    pub pr: u64,
    /// The head sha the verdict names (7 to 40 hex digits).
    pub sha: String,
    pub verdict: Verdict,
    /// Whether `sha` was the PR's live head on GitHub when the hub took the verdict (#627);
    /// absent when the hub could not look. The hub's own word: a client's value is overwritten.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_head: Option<bool>,
}

/// The independent reviewer's report on a PR at a sha. The PR comment is the human-readable
/// trail; this event is the durable evidence the merge gate reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReviewPosted {
    /// `owner/repo`.
    pub repo: String,
    pub pr: u64,
    /// The reviewed head sha (7 to 40 hex digits).
    pub sha: String,
    /// The findings count the review comment's last line carries.
    pub findings: u64,
}

/// `agent-fleet self-update` asks every host to pull its clone's `main`, then rebuild and
/// restart when the pulled commits change the binary; a host's own timer asks only itself, with
/// `host`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateRequested {
    /// Only this host runs it. Absent: every host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// The `origin/main` commit the requester saw. Read only: no release writes it yet, as an
    /// older hub refuses the unknown field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// `agent-fleet sweep` asks a host (or every host) to run its disk sweep now (#226): the same
/// proofs as its own, with no pressure threshold. Only a host acts on it, for itself.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SweepRequested {
    /// Only this host runs it. Absent: every host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

/// One host's answer to the `sweep.requested` named by `re`: its sweep's report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SweepResult {
    pub host: String,
    /// What it freed on each filesystem, what it removed and what it kept, and why.
    pub report: String,
}

/// One host's answer to the `update.requested` named by `re`.
///
/// Written in the shape every running binary reads (`deny_unknown_fields`, required `ok`). Also
/// read in the `{host, outcome}` shape a later release will write (two-phase wire change).
/// A legacy answer with no commit or no error still folds.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateResult {
    pub host: String,
    pub ok: bool,
    /// The commit the host runs once restarted (the one it runs now when nothing changed); on
    /// failure, the one it still runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The shape the next release writes; read only.
#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum UpdateOutcome {
    Current {
        commit: String,
    },
    Skipped {
        running: String,
        #[allow(dead_code)]
        target: String,
    },
    Replaced {
        commit: String,
    },
    Failed {
        running: Option<String>,
        error: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateResultNext {
    host: String,
    outcome: UpdateOutcome,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateResultNow {
    host: String,
    ok: bool,
    #[serde(default)]
    commit: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum UpdateResultWire {
    Now(UpdateResultNow),
    Next(UpdateResultNext),
}

impl<'de> Deserialize<'de> for UpdateResult {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match UpdateResultWire::deserialize(d)? {
            UpdateResultWire::Now(r) => Self {
                host: r.host,
                ok: r.ok,
                commit: r.commit,
                error: r.error,
            },
            UpdateResultWire::Next(r) => {
                let (ok, commit, error) = match r.outcome {
                    UpdateOutcome::Current { commit } | UpdateOutcome::Replaced { commit } => {
                        (true, Some(commit), None)
                    }
                    UpdateOutcome::Skipped { running, .. } => (true, Some(running), None),
                    UpdateOutcome::Failed { running, error } => (false, running, Some(error)),
                };
                Self {
                    host: r.host,
                    ok,
                    commit,
                    error,
                }
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Handoff {
    pub to: String,
    /// The exact next step.
    pub next: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done: Option<String>,
    /// Persistent paths or links.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learned: Option<String>,
}

impl Known {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::AgentUp(_) => "agent.up",
            Self::AgentState(_) => "agent.state",
            Self::AgentSeen(_) => "agent.seen",
            Self::AgentDown(_) => "agent.down",
            Self::AgentCleared(_) => "agent.cleared",
            Self::HostHealth(_) => "host.health",
            Self::AgentUsage(_) => "agent.usage",
            Self::AgentRole(_) => "agent.role",
            Self::AgentRenamed(_) => "agent.renamed",
            Self::AgentQuota(_) => "agent.quota",
            Self::WorktreeState(_) => "worktree.state",
            Self::WorktreeGone(_) => "worktree.gone",
            Self::WorktreeRetiring(_) => "worktree.retiring",
            Self::WorktreeRetireEnded(_) => "worktree.retire_ended",
            Self::WorktreePathRetireRequested(_) => "worktree.path_retire_requested",
            Self::WorktreePathRetireResult(_) => "worktree.path_retire_result",
            Self::WorktreeProcs(_) => "worktree.procs",
            Self::ResourceTaken(_) => "resource.taken",
            Self::ResourceWaiting(_) => "resource.waiting",
            Self::ResourceReleased(_) => "resource.released",
            Self::ResourceLimit(_) => "resource.limit",
            Self::KillRefused(_) => "kill.refused",
            Self::PaneRefused(_) => "pane.refused",
            Self::TaskCreated(_) => "task.created",
            Self::TaskAssigned(_) => "task.assigned",
            Self::TaskUnassigned(_) => "task.unassigned",
            Self::TaskState(_) => "task.state",
            Self::DepAdded(_) => "task.dep.added",
            Self::DepRemoved(_) => "task.dep.removed",
            Self::BlockerRaised(_) => "blocker.raised",
            Self::BlockerResolved(_) => "blocker.resolved",
            Self::AskRaised(_) => "ask.raised",
            Self::AskAnswered(_) => "ask.answered",
            Self::AskWithdrawn(_) => "ask.withdrawn",
            Self::MsgSent(_) => "msg.sent",
            Self::MsgDelivered(_) => "msg.delivered",
            Self::MsgRead(_) => "msg.read",
            Self::Handoff(_) => "handoff",
            Self::SpawnRequested(_) => "spawn.requested",
            Self::SpawnStarted(_) => "spawn.started",
            Self::SpawnResult(_) => "spawn.result",
            Self::SpawnFollowup(_) => "spawn.followup",
            Self::SpawnQueued(_) => "spawn.queued",
            Self::SpawnUnqueued(_) => "spawn.unqueued",
            Self::SpawnRetry(_) => "spawn.retry",
            Self::RetireRequested(_) => "retire.requested",
            Self::RetireResult(_) => "retire.result",
            Self::TreesRequested(_) => "trees.requested",
            Self::TreesResult(_) => "trees.result",
            Self::MergeRequested(_) => "merge.requested",
            Self::MergeResult(_) => "merge.result",
            Self::MergeDone(_) => "merge.done",
            Self::ReviewVerdict(_) => "review.verdict",
            Self::ReviewPosted(_) => "review.posted",
            Self::AgentUnmanaged(_) => "agent.unmanaged",
            Self::ProcessOrphaned(_) => "proc.orphaned",
            Self::ProcessService(_) => "proc.service",
            Self::ProcessKept(_) => "proc.kept",
            Self::ProcessUnkept(_) => "proc.unkept",
            Self::ProcessDetached(_) => "proc.detached",
            Self::ProcessHog(_) => "proc.hog",
            Self::ProcessHung(_) => "proc.hung",
            Self::AgentStuck(_) => "agent.stuck",
            Self::AgentSignal(_) => "agent.signal",
            Self::UpdateRequested(_) => "update.requested",
            Self::UpdateResult(_) => "update.result",
            Self::SweepRequested(_) => "sweep.requested",
            Self::SweepResult(_) => "sweep.result",
            Self::RotateNudged(_) => "rotate.nudged",
            Self::RotateStarted(_) => "rotate.started",
            Self::RotateFailed(_) => "rotate.failed",
        }
    }

    /// Actor kinds allowed to write this type. Apart from the board's answer channel,
    /// `human:operator` may issue only the path-scoped request with the shared token.
    pub fn writers(&self) -> &'static [ActorKind] {
        use ActorKind::*;
        match self {
            Self::AgentUp(_)
            | Self::AgentState(_)
            | Self::AgentSeen(_)
            | Self::AgentDown(_)
            | Self::AgentCleared(_)
            | Self::HostHealth(_)
            | Self::AgentUsage(_)
            | Self::WorktreeState(_)
            | Self::WorktreeGone(_)
            | Self::WorktreeRetiring(_)
            | Self::WorktreeRetireEnded(_)
            | Self::WorktreeProcs(_)
            | Self::ResourceTaken(_)
            | Self::ResourceWaiting(_)
            | Self::ResourceReleased(_)
            | Self::AgentQuota(_)
            | Self::AgentUnmanaged(_)
            | Self::ProcessOrphaned(_)
            | Self::ProcessService(_)
            | Self::ProcessUnkept(_)
            | Self::ProcessHog(_)
            | Self::ProcessHung(_)
            | Self::AgentStuck(_) => &[Host],
            Self::MsgDelivered(_)
            | Self::SpawnStarted(_)
            | Self::SpawnResult(_)
            | Self::SpawnFollowup(_)
            | Self::SpawnRetry(_)
            | Self::RetireResult(_)
            | Self::TreesResult(_)
            | Self::MergeResult(_)
            | Self::UpdateRequested(_)
            | Self::UpdateResult(_)
            | Self::SweepResult(_) => &[Host],
            Self::WorktreePathRetireResult(_) => &[Host],
            Self::WorktreePathRetireRequested(_) => &[Human],
            Self::SweepRequested(_) => &[Agent, Host, Human],
            Self::Handoff(_)
            | Self::MsgRead(_)
            | Self::ProcessKept(_)
            | Self::ReviewVerdict(_)
            | Self::ReviewPosted(_)
            | Self::RotateStarted(_) => &[Agent],
            Self::RotateNudged(_) => &[Host],
            // The rotating session reports its own failures; its host may report the one
            // failure the session cannot — the detached finish process is already gone.
            Self::RotateFailed(_) => &[Agent, Host],
            // A host raises and withdraws the escalation of a stall only a person can clear (#567).
            Self::AgentSignal(_) | Self::AskRaised(_) | Self::AskWithdrawn(_) => &[Agent, Host],
            Self::AskAnswered(_) => &[Human],
            Self::MsgSent(_) | Self::AgentRenamed(_) => &[Agent, Host, Human],
            _ => &[Agent, Host],
        }
    }

    fn needs_task(&self) -> bool {
        matches!(
            self,
            Self::TaskCreated(_)
                | Self::TaskAssigned(_)
                | Self::TaskUnassigned(_)
                | Self::TaskState(_)
                | Self::DepAdded(_)
                | Self::DepRemoved(_)
                | Self::BlockerRaised(_)
                | Self::AskRaised(_)
                | Self::Handoff(_)
        )
    }

    fn needs_re(&self) -> bool {
        matches!(
            self,
            Self::BlockerResolved(_)
                | Self::AskAnswered(_)
                | Self::AskWithdrawn(_)
                | Self::MsgDelivered(_)
                | Self::MsgRead(_)
                | Self::SpawnStarted(_)
                | Self::SpawnResult(_)
                | Self::SpawnFollowup(_)
                | Self::SpawnUnqueued(_)
                | Self::SpawnRetry(_)
                | Self::RetireResult(_)
                | Self::TreesResult(_)
                | Self::MergeResult(_)
                | Self::UpdateResult(_)
                | Self::SweepResult(_)
                | Self::WorktreePathRetireResult(_)
        )
    }
}

impl Envelope<Known> {
    pub fn new(actor: Actor, project: impl Into<String>, body: Known) -> Self {
        Self {
            id: new_id(),
            v: TYPE_VERSION,
            ts: Utc::now(),
            actor,
            project: project.into(),
            task: None,
            re: None,
            body,
        }
    }

    pub fn task(mut self, task: impl Into<String>) -> Self {
        self.task = Some(task.into());
        self
    }

    pub fn re(mut self, re: impl Into<String>) -> Self {
        self.re = Some(re.into());
        self
    }

    pub fn into_event(self) -> Event {
        Envelope {
            id: self.id,
            v: self.v,
            ts: self.ts,
            actor: self.actor,
            project: self.project,
            task: self.task,
            re: self.re,
            body: Body::Known(self.body),
        }
    }
}

/// The role name a `msg.sent` may address instead of an agent id: the root coordinator.
pub const COORDINATOR: &str = "coordinator";

/// `agent:<host>/<session>/<name>`, each part non-empty.
pub fn is_agent_id(id: &str) -> bool {
    id.strip_prefix("agent:")
        .map(|rest| rest.splitn(3, '/').collect::<Vec<_>>())
        .is_some_and(|p| p.len() == 3 && p.iter().all(|x| !x.is_empty()))
}

/// Why the hub refuses an event. Maps 1:1 onto an HTTP status.
#[derive(Debug, Clone, PartialEq)]
pub enum Reject {
    BadRequest(String),
    Forbidden(String),
    Conflict(String),
    Internal(String),
}

/// Strict validation for writes: a known type at a known version, no unknown fields, an allowed
/// actor, and the envelope fields the type needs.
pub fn parse_strict(raw: &Value) -> Result<Envelope<Known>, Reject> {
    parse(raw, false)
}

/// `parse_strict` for the board's human channel: a `human` actor is allowed where `writers` lists it.
pub fn parse_human(raw: &Value) -> Result<Envelope<Known>, Reject> {
    parse(raw, true)
}

fn parse(raw: &Value, human_channel: bool) -> Result<Envelope<Known>, Reject> {
    // Human writes remain board-only except this operator-only, hub-authorized request.
    if !human_channel
        && raw.pointer("/actor/kind").and_then(Value::as_str) == Some("human")
        && raw.get("type").and_then(Value::as_str) != Some("worktree.path_retire_requested")
    {
        return Err(Reject::Forbidden(
            "actor.kind=human: v1 has no human channel".into(),
        ));
    }
    // serde cannot deny unknown fields through `flatten`, so the envelope keys are checked here.
    const KEYS: [&str; 9] = [
        "id", "v", "ts", "type", "actor", "project", "task", "re", "data",
    ];
    if let Some(k) = raw
        .as_object()
        .and_then(|o| o.keys().find(|k| !KEYS.contains(&k.as_str())))
    {
        return Err(Reject::BadRequest(format!("unknown envelope field `{k}`")));
    }
    let size = raw.to_string().len();
    if size > MAX_EVENT_BYTES {
        return Err(Reject::BadRequest(format!(
            "event is {size} bytes; the limit is {MAX_EVENT_BYTES} (put large content in a file and link it)"
        )));
    }
    let e: Envelope<Known> =
        serde_json::from_value(raw.clone()).map_err(|err| Reject::BadRequest(err.to_string()))?;
    if ulid::Ulid::from_string(&e.id).is_err() {
        return Err(Reject::BadRequest(format!("id {:?} is not a ULID", e.id)));
    }
    if e.v != TYPE_VERSION {
        return Err(Reject::BadRequest(format!(
            "{} v{} is not supported (this hub speaks v{TYPE_VERSION})",
            e.body.type_name(),
            e.v
        )));
    }
    if !e.body.writers().contains(&e.actor.kind) {
        return Err(Reject::Forbidden(format!(
            "actor.kind={:?} may not write {}",
            e.actor.kind,
            e.body.type_name()
        )));
    }
    let kind = serde_json::to_value(e.actor.kind).unwrap_or_default();
    if !e
        .actor
        .id
        .starts_with(&format!("{}:", kind.as_str().unwrap_or("?")))
    {
        return Err(Reject::BadRequest(format!(
            "actor.id {:?} does not match actor.kind {kind}",
            e.actor.id
        )));
    }
    if e.project.is_empty() || e.actor.id.is_empty() {
        return Err(Reject::BadRequest(
            "project and actor.id must be set".into(),
        ));
    }
    let evidence_sha = match &e.body {
        Known::ReviewVerdict(v) => Some((e.body.type_name(), v.sha.as_str())),
        Known::ReviewPosted(r) => Some((e.body.type_name(), r.sha.as_str())),
        _ => None,
    };
    if let Some((kind, sha)) = evidence_sha
        && !(7..=40).contains(&sha.len())
    {
        return Err(Reject::BadRequest(format!(
            "{kind} sha {sha:?} is not 7 to 40 hex digits"
        )));
    }
    if let Some((kind, sha)) = evidence_sha
        && !sha.chars().all(|c| c.is_ascii_hexdigit())
    {
        return Err(Reject::BadRequest(format!(
            "{kind} sha {sha:?} is not 7 to 40 hex digits"
        )));
    }
    let recipients: Vec<&String> = match &e.body {
        Known::MsgSent(m) if m.to == COORDINATOR => vec![],
        Known::MsgSent(m) => vec![&m.to],
        Known::Handoff(h) => vec![&h.to],
        Known::TaskAssigned(a) => vec![&a.agent],
        Known::AgentRole(r) => r.lead.iter().chain([&r.agent]).collect(),
        Known::SpawnRequested(s) => s.lead.iter().chain([&s.agent]).collect(),
        Known::SpawnStarted(s) => vec![&s.agent],
        Known::SpawnResult(r) => vec![&r.agent],
        Known::AgentStuck(s) => vec![&s.agent],
        Known::ProcessHung(h) => h.agent.iter().collect(),
        Known::ProcessKept(k) => vec![&k.agent],
        Known::ProcessDetached(d) => vec![&d.agent],
        Known::AgentSignal(s) => vec![&s.agent],
        _ => vec![],
    };
    if let Some(to) = recipients.into_iter().find(|to| !is_agent_id(to)) {
        return Err(Reject::BadRequest(format!(
            "{to:?} is not an agent id (agent:<host>/<session>/<name>)"
        )));
    }
    // A spawn request id since #640; an agent id on events written before it.
    if let Known::SpawnRequested(s) = &e.body
        && let Some(r) = &s.replaces
        && !is_agent_id(r)
        && ulid::Ulid::from_string(r).is_err()
    {
        return Err(Reject::BadRequest(format!(
            "replaces {r:?} is neither a spawn id nor an agent id"
        )));
    }
    // A host's escalation is about a cause, not one task (#567), and only a host writes one.
    let escalation = matches!(&e.body, Known::AskRaised(a) if a.cause.is_some());
    if escalation && e.actor.kind != ActorKind::Host {
        return Err(Reject::BadRequest(
            "ask.raised `cause` is a host's escalation: only a host sets it".into(),
        ));
    }
    if e.body.needs_task() && e.task.is_none() && !escalation {
        return Err(Reject::BadRequest(format!(
            "{} needs `task`",
            e.body.type_name()
        )));
    }
    if e.body.needs_re() && e.re.is_none() {
        return Err(Reject::BadRequest(format!(
            "{} needs `re`",
            e.body.type_name()
        )));
    }
    Ok(e)
}

/// The `agent-fleet api schema` document.
pub fn api_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "agent-fleet api schema",
        "protocol": PROTOCOL,
        "schema_version": SCHEMA_VERSION,
        "schemas": {
            "event": schemars::schema_for!(Envelope<Known>),
            "state": schemars::schema_for!(State),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_shapes_of_an_update_answer_and_ask_parse_strictly_and_the_old_one_is_written() {
        let answer = |data: serde_json::Value| {
            let mut v = serde_json::to_value(Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::UpdateRequested(UpdateRequested::default()),
            ))
            .unwrap();
            v["type"] = "update.result".into();
            v["re"] = v["id"].clone();
            v["data"] = data;
            match parse_strict(&v).map(|e| e.body) {
                Ok(Known::UpdateResult(r)) => r,
                other => panic!("{v}: {other:?}"),
            }
        };
        let old = serde_json::json!({"host": "h", "ok": true, "commit": "abc"});
        let next =
            serde_json::json!({"host": "h", "outcome": {"status": "replaced", "commit": "abc"}});
        for data in [old.clone(), next] {
            assert_eq!(serde_json::to_value(answer(data)).unwrap(), old);
        }
        // Combinations no writer made, which the old reader took: still read.
        assert!(answer(serde_json::json!({"host": "h", "ok": true})).ok);
        assert!(!answer(serde_json::json!({"host": "h", "ok": false})).ok);
        for data in [
            serde_json::json!({"host": "h"}),
            serde_json::json!({"host": "h", "target": "abc"}),
        ] {
            let ask: UpdateRequested = serde_json::from_value(data).unwrap();
            assert_eq!(ask.host.as_deref(), Some("h"));
        }
    }

    #[test]
    fn in_place_defaults_to_false_and_is_only_written_when_true() {
        let mut r: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        assert!(!r.in_place);
        assert!(!serde_json::to_string(&r).unwrap().contains("in_place"));
        r.in_place = true;
        assert!(
            serde_json::to_string(&r)
                .unwrap()
                .contains("\"in_place\":true")
        );
    }

    fn agent() -> Actor {
        Actor {
            kind: ActorKind::Agent,
            id: "agent:h/s/a".into(),
        }
    }

    fn created() -> Value {
        let e = Envelope::new(
            agent(),
            "p",
            Known::TaskCreated(TaskCreated {
                title: "t".into(),
                url: None,
            }),
        )
        .task("task:p/1");
        serde_json::to_value(e).unwrap()
    }

    #[test]
    fn a_doorbell_to_a_pane_id_is_refused() {
        let tell = |to: &str| {
            let e = Envelope::new(
                agent(),
                "p",
                Known::MsgSent(MsgSent {
                    to: to.into(),
                    kind: "ANSWER".into(),
                    reference: "x".into(),
                    text: "t".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            );
            parse_strict(&serde_json::to_value(e).unwrap())
        };
        assert!(
            matches!(tell("wDN:p1"), Err(Reject::BadRequest(ref m)) if m.contains("not an agent id"))
        );
        assert!(tell("agent:h/s").is_err());
        assert!(tell("agent:h/s/b").is_ok());
        assert!(
            tell("agent:h/s/w1:p2").is_ok(),
            "an unnamed agent is named by its pane"
        );
        assert!(
            tell(COORDINATOR).is_ok(),
            "the root coordinator's role name"
        );
    }

    #[test]
    fn wire_shape_is_envelope_plus_type_and_data() {
        let v = created();
        assert_eq!(v["type"], "task.created");
        assert_eq!(v["data"]["title"], "t");
        assert_eq!(v["v"], 1);
        assert!(parse_strict(&v).is_ok());
    }

    #[test]
    fn event_ids_are_issued_in_the_order_they_are_made() {
        let ids: Vec<String> = (0..50)
            .map(|_| {
                Envelope::new(
                    agent(),
                    "p",
                    Known::TaskCreated(TaskCreated {
                        title: "t".into(),
                        url: None,
                    }),
                )
                .id
            })
            .collect();
        assert!(ids.is_sorted(), "ids issued in one process sort in order");
        assert!(
            ids.iter().collect::<std::collections::BTreeSet<_>>().len() == ids.len(),
            "no id repeats"
        );
    }

    #[test]
    fn unknown_type_is_kept_on_read_and_refused_on_write() {
        let mut v = created();
        v["type"] = "decision.recorded".into();
        v["data"] = json!({"scope": "x"});
        let e: Event = serde_json::from_value(v.clone()).unwrap();
        assert!(matches!(e.body, Body::Unknown(_)));
        assert_eq!(serde_json::to_value(&e).unwrap(), v, "round-trips verbatim");
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
    }

    #[test]
    fn unknown_fields_are_refused_on_write() {
        let mut v = created();
        v["data"]["extra"] = 1.into();
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
        let mut v = created();
        v["extra"] = 1.into();
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
    }

    #[test]
    fn the_human_channel_is_only_for_answers() {
        let human = Actor {
            kind: ActorKind::Human,
            id: "human:board".into(),
        };
        let answered = Envelope::new(
            human.clone(),
            "p",
            Known::AskAnswered(AskAnswered {
                answer: "a".into(),
                approve: false,
                approves: None,
                msg: ulid::Ulid::new().to_string(),
            }),
        )
        .re(ulid::Ulid::new().to_string());
        let v = serde_json::to_value(answered).unwrap();
        assert!(
            matches!(parse_strict(&v), Err(Reject::Forbidden(_))),
            "not on POST /events"
        );
        assert!(parse_human(&v).is_ok());
        // An agent cannot speak as the operator, and a human writes nothing else.
        let mut v2 = v.clone();
        v2["actor"] = json!({"kind": "agent", "id": "agent:h/s/a"});
        assert!(matches!(parse_human(&v2), Err(Reject::Forbidden(_))));
        let down = Envelope::new(
            human,
            "p",
            Known::AgentDown(AgentDown {
                agent: "agent:h/s/a".into(),
                reason: None,
                session: None,
            }),
        );
        let v3 = serde_json::to_value(down).unwrap();
        assert!(matches!(parse_human(&v3), Err(Reject::Forbidden(_))));
    }

    #[test]
    fn actor_rules() {
        let mut v = created();
        v["actor"]["kind"] = "human".into();
        assert!(matches!(parse_strict(&v), Err(Reject::Forbidden(_))));
        let e = Envelope::new(
            agent(),
            "p",
            Known::AgentDown(AgentDown {
                agent: "agent:h/s/a".into(),
                reason: None,
                session: None,
            }),
        );
        let v = serde_json::to_value(e).unwrap();
        assert!(
            matches!(parse_strict(&v), Err(Reject::Forbidden(_))),
            "presence is host-only"
        );
    }

    #[test]
    fn a_keep_is_an_agents_write_for_an_agent_id() {
        let e = |actor: Actor| {
            Envelope::new(
                actor,
                "p",
                Known::ProcessKept(ProcessKept {
                    host: "h".into(),
                    pid: 42,
                    agent: "agent:h/s/a".into(),
                    why: "review server".into(),
                    until: None,
                    started: Utc::now(),
                    cwd: None,
                }),
            )
        };
        assert!(parse_strict(&serde_json::to_value(e(agent())).unwrap()).is_ok());
        // a host may not write it: the declaration is the agent's
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        assert!(matches!(
            parse_strict(&serde_json::to_value(e(host)).unwrap()),
            Err(Reject::Forbidden(_))
        ));
        // the owner it names must be an agent id
        let mut v = serde_json::to_value(e(agent())).unwrap();
        v["data"]["agent"] = "w1:p2".into();
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
    }

    #[test]
    fn an_update_request_names_its_host_on_the_wire_and_omits_it_for_all() {
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let wire = |host_field: Option<&str>| {
            serde_json::to_value(Envelope::new(
                host.clone(),
                "p",
                Known::UpdateRequested(UpdateRequested {
                    host: host_field.map(String::from),
                    target: None,
                }),
            ))
            .unwrap()
        };
        let one = wire(Some("h"));
        assert_eq!(one["data"]["host"], "h");
        assert!(matches!(
            parse_strict(&one),
            Ok(Envelope { body: Known::UpdateRequested(UpdateRequested { host: Some(h), .. }), .. }) if h == "h"
        ));
        assert!(
            wire(None)["data"].get("host").is_none(),
            "absent asks every host"
        );
    }

    #[test]
    fn only_a_host_may_ask_every_host_to_update() {
        let ask = |actor: Actor| {
            let v = serde_json::to_value(Envelope::new(
                actor,
                "p",
                Known::UpdateRequested(UpdateRequested::default()),
            ))
            .unwrap();
            parse_strict(&v)
        };
        assert!(matches!(ask(agent()), Err(Reject::Forbidden(_))));
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        assert!(ask(host).is_ok());
    }

    #[test]
    fn required_envelope_fields() {
        let mut v = created();
        v.as_object_mut().unwrap().remove("task");
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
        let mut v = created();
        v["id"] = "not-a-ulid".into();
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
        let mut v = created();
        v["v"] = 2.into();
        assert!(matches!(parse_strict(&v), Err(Reject::BadRequest(_))));
        let mut v = created();
        v["actor"]["id"] = "host:h".into();
        assert!(
            matches!(parse_strict(&v), Err(Reject::BadRequest(_))),
            "id must match kind"
        );
        let mut v = created();
        v["data"]["title"] = "x".repeat(MAX_EVENT_BYTES).into();
        assert!(
            matches!(parse_strict(&v), Err(Reject::BadRequest(_))),
            "oversized"
        );
    }

    #[test]
    fn review_evidence_shas_are_seven_to_forty_hex_digits_on_the_wire() {
        let posted = |sha: &str| {
            serde_json::to_value(Envelope::new(
                agent(),
                "p",
                Known::ReviewPosted(ReviewPosted {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: sha.into(),
                    findings: 0,
                }),
            ))
            .unwrap()
        };
        for sha in ["", "abc123", "zzzzzzz"] {
            assert!(
                matches!(parse_strict(&posted(sha)), Err(Reject::BadRequest(_))),
                "review.posted sha {sha:?} was accepted"
            );
        }
        assert!(parse_strict(&posted("abcdef1")).is_ok());
        let verdict = |sha: &str| {
            serde_json::to_value(Envelope::new(
                agent(),
                "p",
                Known::ReviewVerdict(ReviewVerdict {
                    repo: "o/r".into(),
                    pr: 7,
                    sha: sha.into(),
                    verdict: Verdict::Ready,
                    at_head: None,
                }),
            ))
            .unwrap()
        };
        assert!(matches!(
            parse_strict(&verdict("")),
            Err(Reject::BadRequest(_))
        ));
        assert!(parse_strict(&verdict("abcdef1")).is_ok());
    }

    #[test]
    fn committed_schema_is_current() {
        let committed = include_str!("../schema/agent-fleet.schema.json");
        let current = serde_json::to_string_pretty(&api_schema()).unwrap() + "\n";
        assert!(
            committed == current,
            "schema/agent-fleet.schema.json is stale: run `agent-fleet api schema > schema/agent-fleet.schema.json`"
        );
    }
}
