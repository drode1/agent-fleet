//! Spawns refused for machine pressure (#374): `agent-fleet spawn` writes `spawn.queued` instead
//! of failing, and the host it ran on retries it here, oldest first, until the limits let it
//! start, its requester drops it (`agent-fleet unqueue`), or `MAX_WAIT` passes and the requester
//! is told. The decision is pure (`due`); `serve` runs it.
//!
//! One entry is one explicit state (#641): `Waiting` in the queue, `Trying` while the host's
//! retry runs — the `spawn.retry` claim is written before the child, so a restart can tell the
//! attempt from one nobody ran — and `Left` with the outcome, kept for `SPAWN_KEPT` like an
//! answered spawn. A `spawn.requested` naming the entry in `re` closes it `started`; one
//! naming an entry already `Left` is refused outright, so a drop that folded before the
//! request wins and no start is ever written twice. `Left` also tracks `told`: the requester's
//! `SPAWN-FAILED` (`msg.sent` `re` = the entry) is owed until it folds.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration as Wait;

use chrono::{DateTime, Duration, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::event::{Known, MsgSent, SpawnQueued, SpawnRetry, SpawnUnqueued, Unqueued};
use crate::host::Host;
use crate::state::State;

/// A `spawn.queued` and what became of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Queued {
    pub request: SpawnQueued,
    /// Who asked (the request's actor id): the retry is written as it, and only it may drop.
    pub by: String,
    pub project: String,
    /// The `spawn.queued`'s `ts`.
    pub since: DateTime<Utc>,
    /// Where it is; absent from an older hub's state, it waited with no tries yet.
    #[serde(default)]
    pub phase: Phase,
    /// The host's `SPAWN-FAILED` naming this target but no entry (tells had no `re` before):
    /// a close that owes a tell has then had it.
    #[serde(default)]
    pub tell_sent: bool,
}

/// The one state a queued spawn moves through; every writer goes through `next`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    /// In the queue. `tries` counts the retries the host already began, so an attempt's
    /// `spawn.retry` that lands twice is refused.
    Waiting { tries: u32 },
    /// Attempt `attempt` is running (`spawn.retry` folded `at`): a `spawn.requested` naming
    /// the entry ends it `started`, and a stale one retries as a newer attempt.
    Trying { attempt: u32, at: DateTime<Utc> },
    /// The outcome. `spawn` is the `spawn.requested` a start wrote; `told` is whether the
    /// requester's tell folded — `started` and `dropped` are owed none.
    Left {
        outcome: Unqueued,
        /// The `spawn.requested` a `started` wrote.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spawn: Option<String>,
        /// What the retry printed, or why it was dropped.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        detail: String,
        #[serde(default)]
        told: bool,
        /// The ending event's `ts`; `Left` entries prune `SPAWN_KEPT` after it.
        at: DateTime<Utc>,
    },
}

impl Default for Phase {
    fn default() -> Self {
        Phase::Waiting { tries: 0 }
    }
}

impl Phase {
    /// Out of the queue: the entry stays as proof of the outcome, but nothing may move it.
    pub fn left(&self) -> bool {
        matches!(self, Phase::Left { .. })
    }

    /// `Waiting` or `Trying`: still the queue's business.
    pub fn open(&self) -> bool {
        !self.left()
    }
}

/// One input to the queue's transition table (`next`).
#[derive(Debug, Clone, Copy)]
pub enum Move<'a> {
    /// `spawn.retry` from the entry's host: attempt `attempt` began `at`.
    Try { attempt: u32, at: DateTime<Utc> },
    /// A `spawn.requested` naming the entry in `re`; `spawn` is the request's id (`None` for
    /// a `spawn.unqueued` `started` from before the request carried the link).
    Started {
        spawn: Option<&'a str>,
        at: DateTime<Utc>,
    },
    /// `spawn.unqueued` `dropped` — the fold already checked that only the requester wrote it.
    Dropped { detail: &'a str, at: DateTime<Utc> },
    /// `spawn.unqueued` `expired`.
    Expired { detail: &'a str, at: DateTime<Utc> },
    /// `spawn.unqueued` `failed`.
    Failed { detail: &'a str, at: DateTime<Utc> },
    /// The requester's `SPAWN-FAILED` tell folded (`msg.sent` `re` = the entry).
    Told,
}

/// The one transition table: the phase `(phase, mv)` moves to, or `None` — a refused move
/// changes nothing. No side effects: the writer acts only after this returns `Some`.
pub fn next(phase: &Phase, mv: &Move) -> Option<Phase> {
    use Move::*;
    let left =
        |outcome, spawn: Option<&str>, detail: &str, told: bool, at: DateTime<Utc>| Phase::Left {
            outcome,
            spawn: spawn.map(str::to_string),
            detail: detail.to_string(),
            told,
            at,
        };
    match (phase, mv) {
        // A retry is a newer attempt than anything begun so far: `Waiting` keeps the last
        // attempt in `tries`, `Trying` in `attempt`; only a bigger number moves either.
        (Phase::Waiting { tries }, Try { attempt, at }) if attempt > tries => Some(Phase::Trying {
            attempt: *attempt,
            at: *at,
        }),
        (
            Phase::Trying {
                attempt: current, ..
            },
            Try { attempt, at },
        ) if attempt > current => Some(Phase::Trying {
            attempt: *attempt,
            at: *at,
        }),
        // `started` naming a request is that request folding. Without one it is a host's
        // `spawn.unqueued`: it closes only an entry nothing claimed (a host older than
        // `spawn.retry`); after a claim the request alone says it started, as the retry's
        // child can exit 0 with its request still spooled.
        (
            Phase::Waiting { .. } | Phase::Trying { .. },
            Started {
                spawn: Some(id),
                at,
            },
        ) => Some(left(Unqueued::Started, Some(id), "", true, *at)),
        (Phase::Waiting { tries: 0 }, Started { spawn: None, at }) => {
            Some(left(Unqueued::Started, None, "", true, *at))
        }
        // A drop lands while a retry runs: it wins unless the request folded first — refusing
        // the request below is what keeps a dropped spawn from starting.
        (Phase::Waiting { .. } | Phase::Trying { .. }, Dropped { detail, at }) => {
            Some(left(Unqueued::Dropped, None, detail, true, *at))
        }
        (Phase::Waiting { .. } | Phase::Trying { .. }, Expired { detail, at }) => {
            Some(left(Unqueued::Expired, None, detail, false, *at))
        }
        (Phase::Waiting { .. } | Phase::Trying { .. }, Failed { detail, at }) => {
            Some(left(Unqueued::Failed, None, detail, false, *at))
        }
        (
            Phase::Left {
                outcome,
                spawn,
                detail,
                told: false,
                at,
            },
            Told,
        ) => Some(Phase::Left {
            outcome: *outcome,
            spawn: spawn.clone(),
            detail: detail.clone(),
            told: true,
            at: *at,
        }),
        _ => None,
    }
}

/// A queued spawn that still cannot start after this is reported to its requester and leaves
/// the queue.
pub const MAX_WAIT: Duration = Duration::hours(2);

/// How often the host retries its queue.
const EVERY: Duration = Duration::minutes(2);

/// A `Trying` this old has lost its child (the 60 s limit kills its group, and any
/// `spawn.requested` it wrote would have folded): the pass retries it as a newer attempt.
const TRY_STALE: Duration = Duration::seconds(90);

/// `agent-fleet spawn --no-queue`'s exit status for a refusal over the limits (EX_TEMPFAIL):
/// the retry keeps the entry queued.
pub const EXIT_OVER_LIMITS: i32 = 75;

#[derive(Debug, PartialEq)]
pub enum Step {
    /// `Left` with the requester untold: the `SPAWN-FAILED` tell is owed.
    Tell(String),
    /// Waited past `MAX_WAIT`: `spawn.unqueued` `expired`, then the tell.
    Expire(String),
    /// Run the retry as attempt `attempt` (`spawn.retry` first, then the child).
    Try { id: String, attempt: u32 },
}

/// What `host` does with its queue now, oldest first.
pub fn due(s: &State, host: &str, now: DateTime<Utc>) -> Vec<Step> {
    let mut q: Vec<(&String, &Queued)> = s
        .queued
        .iter()
        .filter(|(_, q)| q.request.host == host)
        .collect();
    q.sort_by_key(|(id, q)| (q.since, id.as_str()));
    let mut out = Vec::new();
    for (id, q) in q {
        match &q.phase {
            Phase::Left { told: false, .. } => out.push(Step::Tell(id.clone())),
            Phase::Left { .. } => {}
            _ if now - q.since > MAX_WAIT => out.push(Step::Expire(id.clone())),
            Phase::Waiting { tries } => out.push(Step::Try {
                id: id.clone(),
                attempt: tries + 1,
            }),
            Phase::Trying { attempt, at } if now - *at > TRY_STALE => out.push(Step::Try {
                id: id.clone(),
                attempt: attempt + 1,
            }),
            Phase::Trying { .. } => {}
        }
    }
    out
}

/// The 1-based place of the queued spawn `id` in its host's queue.
pub fn place(s: &State, id: &str) -> Option<usize> {
    let host = &s.queued.get(id)?.request.host;
    let mut q: Vec<(&String, &Queued)> = s
        .queued
        .iter()
        .filter(|(_, q)| &q.request.host == host && q.phase.open())
        .collect();
    q.sort_by_key(|(id, q)| (q.since, id.as_str()));
    q.iter().position(|(i, _)| *i == id).map(|p| p + 1)
}

/// The command line a queued spawn keeps, from the arguments after the program: without what
/// the retry sets itself (`--as`, `--no-wait`, `--no-queue`, `--queued`), and with `--instance`
/// and `--project` pinned when they came from the environment, which the host does not share.
pub fn kept_args(
    raw: impl IntoIterator<Item = String>,
    instance: &str,
    project: &str,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut raw = raw.into_iter();
    while let Some(a) = raw.next() {
        match a.as_str() {
            "--no-wait" | "--no-queue" => {}
            "--as" | "--queued" => {
                raw.next();
            }
            _ if a.starts_with("--as=") || a.starts_with("--queued=") => {}
            _ => out.push(a),
        }
    }
    let given = |flag: &str| {
        out.iter()
            .any(|a| a == flag || a.starts_with(&format!("{flag}=")))
    };
    let mut pin = Vec::new();
    if !given("--instance") {
        pin.extend(["--instance".to_string(), instance.to_string()]);
    }
    if !given("--project") {
        pin.extend(["--project".to_string(), project.to_string()]);
    }
    pin.extend(out);
    pin
}

/// Why a spawn refused for the limits is not queued (`Err`), or the queued spawn it repeats
/// (`Ok(Some(id))`), or `Ok(None)`: queue it. Only a host that is up retries its queue. Work with
/// no issue is not queued; that it needed a waiting `spawn` to assign its task no longer holds
/// since the host assigns it (#376), and #423 asks whether to queue it. An entry that `Left`
/// blocks nothing: its outcome is history.
pub fn admit(
    s: &State,
    host: &str,
    target: &str,
    has_issue: bool,
    now: DateTime<Utc>,
) -> Result<Option<String>, String> {
    if !has_issue {
        return Err("work with no issue is not queued".into());
    }
    if !s
        .hosts
        .get(host)
        .is_some_and(|h| now - h.ts <= Duration::minutes(3))
    {
        return Err(format!("no `agent-fleet host` up on {host} to retry it"));
    }
    Ok(s.queued
        .iter()
        .find(|(_, q)| q.request.host == host && q.request.target == target && q.phase.open())
        .map(|(id, _)| id.clone()))
}

/// Whether a queued entry is the shape `kept_args` writes: only `--instance`/`--project` with
/// values before the subcommand, the subcommand `spawn`, its target the entry's, no `--as` after.
/// The entry comes from the hub, and the host runs it as itself: anything else is never run.
pub fn shape(q: &Queued) -> Result<(), String> {
    let bad = |why: &str| Err(format!("not a queued spawn ({why}): {:?}", q.request.args));
    let mut a = q.request.args.iter();
    let sub = loop {
        let Some(w) = a.next() else {
            return bad("no subcommand");
        };
        match w.as_str() {
            "--instance" | "--project" => match a.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') && v != "spawn" => {}
                _ => return bad("flag without a value"),
            },
            _ if (w.starts_with("--instance=") || w.starts_with("--project="))
                && !w.ends_with('=') => {}
            _ => break w,
        }
    };
    if sub != "spawn" {
        return bad("subcommand is not spawn");
    }
    if a.next() != Some(&q.request.target) {
        return bad("target is not the entry's");
    }
    if a.any(|w| {
        w == "--as" || w.starts_with("--as=") || w == "--queued" || w.starts_with("--queued=")
    }) {
        return bad("--as/--queued");
    }
    Ok(())
}

/// The arguments of the retry: the same spawn, written as its requester, never queued again;
/// `--queued` is what links its `spawn.requested` back to the entry (`re`).
fn retry_args(id: &str, q: &Queued) -> Vec<String> {
    let mut a = vec!["--as".into(), q.by.clone()];
    a.extend(q.request.args.iter().cloned());
    a.extend([
        "--no-queue".into(),
        "--no-wait".into(),
        "--queued".into(),
        id.to_string(),
    ]);
    a
}

/// What the host's queue pass has seen: when it last ran.
#[derive(Default)]
pub struct Seen {
    last: Option<DateTime<Utc>>,
}

/// A `spawn.unqueued` closing the entry. Whether it did is the fold's call.
async fn unqueue(host: &Host, id: &str, outcome: Unqueued, detail: String) {
    let e = host
        .presence(Known::SpawnUnqueued(SpawnUnqueued { outcome, detail }))
        .re(id);
    if !host.publish(e).await {
        eprintln!("agent-fleet host: queued spawn {id}: {outcome:?} was not written");
    }
}

/// The requester's `SPAWN-FAILED`, `re` = the entry: its own fold is what marks `Left` `told`,
/// so one the log dropped is re-sent by a later pass.
async fn tell(host: &Host, s: &State, id: &str, q: &Queued, text: String) -> bool {
    let to = s.outcome_recipient(&q.by);
    let e = host
        .presence(Known::MsgSent(MsgSent {
            to,
            kind: "SPAWN-FAILED".into(),
            reference: q.request.target.clone(),
            text,
            closes: Vec::new(),
            group: None,
        }))
        .re(id);
    host.publish(e).await
}

/// One pass: tells owed first, then expire what waited too long, then retry the rest oldest
/// first. It stops trying at the first start, so the next sees the load that one adds, and at
/// the first refusal for the limits, so nothing younger jumps the queue.
pub async fn serve(host: &Arc<Host>, s: &State, seen: &mut Seen) {
    match std::env::current_exe() {
        Ok(exe) => serve_with(host, s, seen, &exe).await,
        Err(e) => eprintln!("agent-fleet host: queued spawn: no own binary: {e}"),
    }
}

pub(crate) async fn serve_with(host: &Arc<Host>, s: &State, seen: &mut Seen, exe: &Path) {
    let now = Utc::now();
    if seen.last.is_some_and(|t| now - t < EVERY) {
        return;
    }
    seen.last = Some(now);
    let mut done = false;
    for step in due(s, &host.cfg.host, now) {
        match step {
            Step::Tell(id) => {
                if let Some(Queued {
                    phase: Phase::Left { detail, .. },
                    ..
                }) = s.queued.get(&id)
                {
                    tell(host, s, &id, &s.queued[&id], detail.clone()).await;
                }
            }
            Step::Expire(id) => {
                let q = &s.queued[&id];
                let text = format!(
                    "spawn of {} queued {} min ago still cannot start: {}; dropped from the queue — spawn it again when the host has room",
                    q.request.target,
                    (now - q.since).num_minutes(),
                    q.request.reason
                );
                // Only the close: the tell is owed by the folded `Left`, so a close the fold
                // refused (a drop or a start got there first) tells nobody anything.
                unqueue(host, &id, Unqueued::Expired, text).await;
            }
            Step::Try { .. } if done => {}
            Step::Try { id, attempt } => {
                let q = &s.queued[&id];
                // The claim folds ahead of the child it covers: a host that stops here leaves
                // the attempt `Trying`, never a retry nobody wrote down.
                let claim = host
                    .presence(Known::SpawnRetry(SpawnRetry { attempt }))
                    .re(&id);
                if !host.publish(claim).await {
                    eprintln!(
                        "agent-fleet host: queued spawn {id}: attempt {attempt} was not written"
                    );
                    continue;
                }
                let checked = shape(q).and_then(|()| {
                    if Path::new(&q.request.dir).is_dir() {
                        Ok(())
                    } else {
                        Err(format!("no directory {:?} to run it in", q.request.dir))
                    }
                });
                if let Err(why) = checked {
                    let text = format!("queued spawn of {} not run: {why}", q.request.target);
                    unqueue(host, &id, Unqueued::Failed, text).await;
                    continue;
                }
                let mut c = tokio::process::Command::new(exe);
                c.args(retry_args(&id, q)).current_dir(&q.request.dir);
                match crate::kill::limited(c, Wait::from_secs(60)).await {
                    Ok(o) if o.status.success() => {
                        done = true;
                        eprintln!(
                            "agent-fleet host: queued spawn {} requested",
                            q.request.target
                        );
                        // For a hub or CLI that drops an entry only on `spawn.unqueued`: this
                        // fold ignores it, the child's `spawn.requested` (`re`) closes it.
                        unqueue(host, &id, Unqueued::Started, String::new()).await;
                    }
                    Ok(o) if o.status.code() == Some(EXIT_OVER_LIMITS) => done = true,
                    // Not run, or cut off at the timeout (it may have written its request):
                    // `Trying` goes stale and the next pass retries it as a newer attempt;
                    // `MAX_WAIT` still bounds it.
                    Err(e) => {
                        done = true;
                        eprintln!(
                            "agent-fleet host: queued spawn {}: {e:#}; retry next pass",
                            q.request.target
                        );
                    }
                    Ok(o) => {
                        let why = String::from_utf8_lossy(&o.stderr).trim().to_string();
                        let text = format!("queued spawn of {} failed: {why}", q.request.target);
                        unqueue(host, &id, Unqueued::Failed, text).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::SpawnQueued;

    fn queued(host: &str, by: &str, mins_ago: i64, now: DateTime<Utc>) -> Queued {
        Queued {
            request: SpawnQueued {
                target: "o/r#1".into(),
                args: ["spawn", "o/r#1", "--scope", "docs only"]
                    .map(String::from)
                    .into(),
                host: host.into(),
                dir: "/w".into(),
                reason: "load".into(),
            },
            by: by.into(),
            project: "r".into(),
            since: now - Duration::minutes(mins_ago),
            phase: Phase::Waiting { tries: 0 },
            tell_sent: false,
        }
    }

    /// Every (phase, move) pair next to the moves it makes: a move added to `next` by
    /// accident fails here, and so does a legal move removed.
    #[test]
    fn a_queued_spawn_is_one_explicit_state_machine() {
        let t0 = "2026-12-14T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let t1 = t0 + Duration::minutes(1);
        let waiting = |tries| Phase::Waiting { tries };
        // An input phase's `at` never decides the move; an expected one carries the move's.
        let trying = |attempt| Phase::Trying { attempt, at: t0 };
        let tried = |attempt| Phase::Trying { attempt, at: t1 };
        let left = |outcome, spawn: Option<&str>, detail: &str, told| Phase::Left {
            outcome,
            spawn: spawn.map(str::to_string),
            detail: detail.into(),
            told,
            at: t1,
        };
        let try_ = |attempt| Move::Try { attempt, at: t1 };
        let started = Move::Started {
            spawn: Some("01REQ"),
            at: t1,
        };
        let cases: Vec<(Phase, Move, Option<Phase>)> = vec![
            // Waiting accepts only a newer attempt.
            (waiting(0), try_(1), Some(tried(1))),
            (waiting(0), try_(0), None),
            (waiting(2), try_(2), None),
            (waiting(2), try_(1), None),
            (waiting(2), try_(3), Some(tried(3))),
            // A stale attempt retries as a newer one; an equal or older claim is refused.
            (trying(1), try_(2), Some(tried(2))),
            (trying(2), try_(2), None),
            (trying(2), try_(1), None),
            // Left retries never: the outcome is the proof.
            (left(Unqueued::Started, None, "", true), try_(3), None),
            (left(Unqueued::Dropped, None, "", true), try_(3), None),
            (left(Unqueued::Expired, None, "", true), try_(3), None),
            (left(Unqueued::Failed, None, "", false), try_(3), None),
            // A request naming the entry starts it, from Waiting or Trying; the fold's
            // `re` link is what makes the second write un-losable.
            (
                waiting(0),
                Move::Started {
                    spawn: Some("01REQ"),
                    at: t1,
                },
                Some(left(Unqueued::Started, Some("01REQ"), "", true)),
            ),
            (
                trying(1),
                started,
                Some(left(Unqueued::Started, Some("01REQ"), "", true)),
            ),
            (
                left(Unqueued::Started, None, "", true),
                started,
                None,
                // a second start is refused
            ),
            (left(Unqueued::Dropped, None, "", true), started, None),
            (left(Unqueued::Expired, None, "", false), started, None),
            // `spawn.unqueued` alone never closes a claimed entry.
            (
                waiting(0),
                Move::Started {
                    spawn: None,
                    at: t1,
                },
                Some(left(Unqueued::Started, None, "", true)),
            ),
            (
                trying(1),
                Move::Started {
                    spawn: None,
                    at: t1,
                },
                None,
            ),
            (
                waiting(1),
                Move::Started {
                    spawn: None,
                    at: t1,
                },
                None,
            ),
            // A drop wins while Waiting or Trying — unless the request folded first.
            (
                waiting(0),
                Move::Dropped {
                    detail: "by me",
                    at: t1,
                },
                Some(left(Unqueued::Dropped, None, "by me", true)),
            ),
            (
                trying(1),
                Move::Dropped {
                    detail: "by me",
                    at: t1,
                },
                Some(left(Unqueued::Dropped, None, "by me", true)),
            ),
            (
                left(Unqueued::Started, Some("01REQ"), "", true),
                Move::Dropped {
                    detail: "late",
                    at: t1,
                },
                None,
            ),
            // Expired and failed leave the entry owed a tell.
            (
                waiting(0),
                Move::Expired {
                    detail: "2h",
                    at: t1,
                },
                Some(left(Unqueued::Expired, None, "2h", false)),
            ),
            (
                trying(1),
                Move::Failed {
                    detail: "nope",
                    at: t1,
                },
                Some(left(Unqueued::Failed, None, "nope", false)),
            ),
            (
                left(Unqueued::Started, None, "", true),
                Move::Expired {
                    detail: "late",
                    at: t1,
                },
                None,
            ),
            // The tell marks `told`, once.
            (
                left(Unqueued::Expired, None, "2h", false),
                Move::Told,
                Some(left(Unqueued::Expired, None, "2h", true)),
            ),
            (left(Unqueued::Expired, None, "2h", true), Move::Told, None),
            (waiting(0), Move::Told, None),
            (trying(1), Move::Told, None),
        ];
        for (phase, mv, want) in cases {
            assert_eq!(next(&phase, &mv), want, "{phase:?} + {mv:?}");
        }
    }

    #[test]
    fn a_queued_spawn_outcome_never_rings_an_unmanaged_pane() {
        let mut s = State::default();
        let q = queued("box", "agent:box/s/me", 1, Utc::now());
        // Not up at all: the tell still waits for it, as before.
        assert_eq!(s.outcome_recipient(&q.by), "agent:box/s/me");
        // Up but outside the fleet tree (no spawn record, no role): the coordinator hears.
        s.agents.insert(
            "agent:box/s/me".into(),
            crate::state::Agent {
                life: String::new(),
                host: "box".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Idle,
                since: Utc::now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        assert_eq!(s.outcome_recipient(&q.by), crate::event::COORDINATOR);
        // A role alone does not save it: the chain must reach the root.
        s.roles.insert(
            "agent:box/s/me".into(),
            crate::state::Role {
                model_role: None,
                level: crate::event::Level::Implementer,
                lead: None,
                domain: None,
                by: "x".into(),
                since: Utc::now(),
            },
        );
        assert_eq!(s.outcome_recipient(&q.by), crate::event::COORDINATOR);
        s.roles.insert(
            "agent:box/s/root".into(),
            crate::state::Role {
                model_role: None,
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "x".into(),
                since: Utc::now(),
            },
        );
        s.roles.get_mut("agent:box/s/me").unwrap().lead = Some("agent:box/s/root".into());
        assert_eq!(s.outcome_recipient(&q.by), "agent:box/s/me");
    }

    #[test]
    fn a_host_retries_its_own_queue_oldest_first_and_expires_what_waited_too_long() {
        let now = Utc::now();
        let mut s = State::default();
        s.queued
            .insert("b".into(), queued("box", "agent:box/s/l", 10, now));
        s.queued
            .insert("a".into(), queued("box", "agent:box/s/l", 5, now));
        s.queued
            .insert("c".into(), queued("box", "agent:box/s/l", 121, now));
        s.queued
            .insert("x".into(), queued("other", "agent:box/s/l", 200, now));
        assert_eq!(
            due(&s, "box", now),
            [
                Step::Expire("c".into()),
                Step::Try {
                    id: "b".into(),
                    attempt: 1
                },
                Step::Try {
                    id: "a".into(),
                    attempt: 1
                }
            ]
        );
        assert_eq!(place(&s, "a"), Some(3));
        assert_eq!(place(&s, "x"), Some(1));
        assert_eq!(place(&s, "gone"), None);
    }

    #[test]
    fn a_pass_owes_an_untold_close_and_retries_only_a_stale_attempt() {
        let now = Utc::now();
        let mut s = State::default();
        let mut failed = queued("box", "agent:box/s/l", 30, now);
        failed.phase = Phase::Left {
            outcome: Unqueued::Failed,
            spawn: None,
            detail: "queued spawn of o/r#1 failed: nope".into(),
            told: false,
            at: now - Duration::minutes(5),
        };
        s.queued.insert("f".into(), failed);
        let mut told = queued("box", "agent:box/s/l", 40, now);
        told.phase = Phase::Left {
            outcome: Unqueued::Expired,
            spawn: None,
            detail: "queued 40 min".into(),
            told: true,
            at: now - Duration::minutes(10),
        };
        s.queued.insert("done".into(), told);
        let mut running = queued("box", "agent:box/s/l", 20, now);
        running.phase = Phase::Trying {
            attempt: 1,
            at: now - Duration::seconds(10),
        };
        s.queued.insert("r".into(), running);
        let mut stale = queued("box", "agent:box/s/l", 15, now);
        stale.phase = Phase::Trying {
            attempt: 2,
            at: now - Duration::seconds(95),
        };
        s.queued.insert("t".into(), stale);
        let mut retried = queued("box", "agent:box/s/l", 3, now);
        retried.phase = Phase::Waiting { tries: 2 };
        s.queued.insert("w".into(), retried);
        assert_eq!(
            due(&s, "box", now),
            [
                Step::Tell("f".into()),
                Step::Try {
                    id: "t".into(),
                    attempt: 3
                },
                Step::Try {
                    id: "w".into(),
                    attempt: 3
                },
            ]
        );
        // A `Left` entry no longer takes a queue place.
        assert_eq!(place(&s, "f"), None);
        assert_eq!(place(&s, "w"), Some(3));
    }

    #[test]
    fn an_entry_that_left_no_longer_blocks_the_same_target_queueing() {
        let now = Utc::now();
        let mut s = State::default();
        s.hosts.insert(
            "box".into(),
            crate::state::Host {
                disk_free: 1,
                disk_total: 2,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                ts: now,
                started: None,
            },
        );
        let mut failed = queued("box", "agent:box/s/l", 1, now);
        failed.phase = Phase::Left {
            outcome: Unqueued::Failed,
            spawn: None,
            detail: String::new(),
            told: true,
            at: now,
        };
        s.queued.insert("q1".into(), failed);
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(None));
        s.queued
            .insert("q2".into(), queued("box", "agent:box/s/l", 1, now));
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(Some("q2".into())));
    }

    #[test]
    fn a_queued_spawn_keeps_its_arguments_but_not_the_ones_the_retry_sets() {
        let raw = [
            "spawn",
            "o/r#1",
            "--as",
            "agent:h/s/l",
            "--no-wait",
            "--scope",
            "docs",
            "--as=x",
            "--no-queue",
            "--queued",
            "01Q",
            "--queued=01Q",
        ];
        assert_eq!(
            kept_args(raw.map(String::from), "side", "p"),
            [
                "--instance",
                "side",
                "--project",
                "p",
                "spawn",
                "o/r#1",
                "--scope",
                "docs"
            ]
        );
        // Flags given on the command line stay where they were, once.
        let raw = ["--instance=x", "--project", "q", "spawn", "o/r#1"];
        assert_eq!(kept_args(raw.map(String::from), "x", "q"), raw);
    }

    #[test]
    fn only_an_up_host_queues_and_a_repeat_names_the_spawn_already_queued() {
        let now = Utc::now();
        let mut s = State::default();
        let e = admit(&s, "box", "o/r#1", true, now).unwrap_err();
        assert!(e.contains("no `agent-fleet host` up on box"), "{e}");
        s.hosts.insert(
            "box".into(),
            crate::state::Host {
                disk_free: 1,
                disk_total: 2,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                ts: now - Duration::minutes(5),
                started: None,
            },
        );
        assert!(admit(&s, "box", "o/r#1", true, now).is_err(), "stale host");
        s.hosts.get_mut("box").unwrap().ts = now;
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(None));
        assert!(admit(&s, "box", "o/r", false, now).is_err(), "no issue");
        s.queued
            .insert("q1".into(), queued("box", "agent:box/s/l", 1, now));
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(Some("q1".into())));
        assert_eq!(admit(&s, "box", "o/r#2", true, now), Ok(None));
    }

    #[test]
    fn a_queued_entry_that_is_not_the_kept_spawn_shape_is_never_run() {
        let now = Utc::now();
        let with = |args: &[&str]| {
            let mut q = queued("box", "agent:box/s/l", 1, now);
            q.request.args = args.iter().map(|a| a.to_string()).collect();
            q
        };
        assert_eq!(shape(&with(&["spawn", "o/r#1", "--scope", "docs"])), Ok(()));
        assert_eq!(
            shape(&with(&["--instance", "x", "--project=p", "spawn", "o/r#1"])),
            Ok(())
        );
        for bad in [
            &["kill", "1234"][..],
            &["spawn", "o/r#2"],
            &["spawn"],
            &["--hub", "h", "spawn", "o/r#1"],
            &["--instance", "spawn", "o/r#1"],
            &["spawn", "o/r#1", "--as", "agent:x/s/y"],
            &["spawn", "o/r#1", "--as=agent:x/s/y"],
            &["spawn", "o/r#1", "--queued", "01Q"],
            &["spawn", "o/r#1", "--queued=01Q"],
        ] {
            assert!(shape(&with(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_retry_is_the_same_spawn_written_as_its_requester_and_never_queued_again() {
        let q = queued("box", "agent:box/s/l", 1, Utc::now());
        assert_eq!(
            retry_args("01Q", &q),
            [
                "--as",
                "agent:box/s/l",
                "spawn",
                "o/r#1",
                "--scope",
                "docs only",
                "--no-queue",
                "--no-wait",
                "--queued",
                "01Q"
            ]
        );
    }
}
