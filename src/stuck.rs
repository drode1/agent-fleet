//! Classify an agent’s V2 session from status, pending decisions and durable progress.
//! A generation-bound observation is required before recording a cause or taking an action.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};

use crate::event::*;
use crate::host::Host;
use crate::state::{Agent, State};
use futures_util::StreamExt;

/// A stuck agent's cause and, when known, the time the condition lifts.
pub struct Cause {
    pub kind: StuckCause,
    pub detail: String,
    pub until: Option<DateTime<Utc>>,
}

impl Cause {
    fn simple(kind: StuckCause, detail: &str) -> Self {
        Self {
            kind,
            detail: detail.into(),
            until: None,
        }
    }
}

/// An out-of-quota agent whose reset is at most this far out is just reported; further out
/// its work moves to the profile's `on_quota`.
pub const QUOTA_WAIT: Duration = Duration::minutes(30);
/// A rate-limit line without a number waits this long before the `continue`.
pub(crate) const RL_DEFAULT: Duration = Duration::minutes(5);

/// "reset(s) in ~?N", "retry after N" and friends: the wait a rate-limit line names,
/// including a compound one such as `4h2m29s`.
/// Only a line that is itself about a limit — "git reset in 3 steps" is not one.
pub(crate) fn retry_in(line: &str) -> Option<Duration> {
    let low = line.to_lowercase();
    if !(low.contains("limit") || low.contains("retry") || low.contains("quota")) {
        return None;
    }
    for needle in ["reset", "retry after"] {
        let Some(pos) = low.find(needle) else {
            continue;
        };
        let rest = low[pos + needle.len()..]
            .trim_start_matches(['s', ' '])
            .trim_start();
        let rest = if needle == "reset" {
            let Some(r) = rest.strip_prefix("in") else {
                continue;
            };
            r.trim_start().trim_start_matches('~').trim_start()
        } else {
            rest
        };
        let mut rest = rest;
        let mut total = Duration::zero();
        let mut parts = 0;
        loop {
            let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
            if digits == 0 {
                break;
            }
            let Ok(n) = rest[..digits].parse::<i64>() else {
                break;
            };
            let after = &rest[digits..];
            let unit = after.trim_start();
            let letters = unit.chars().take_while(|c| c.is_ascii_alphabetic()).count();
            let (wait, word) = match unit.chars().next() {
                Some('s') => (Duration::seconds(n), true),
                Some('h') => (Duration::hours(n), true),
                Some('m') => (Duration::minutes(n), true),
                _ => (Duration::minutes(n), false),
            };
            total += wait;
            parts += 1;
            if !word {
                break;
            }
            let letters = letters.max(1);
            rest = unit[letters..].trim_start();
            if !rest.chars().next().is_some_and(|c| c.is_ascii_digit()) {
                break;
            }
        }
        if parts > 0 {
            return Some(total);
        }
    }
    None
}

/// Every task `id` owns is finished — it has nothing left to be stuck on.
fn task_closed(s: &State, id: &str) -> bool {
    s.tasks
        .values()
        .any(|t| t.owner_or_finisher() == Some(id) && t.state().is_terminal())
        && !s
            .tasks
            .values()
            .any(|t| t.owner_or_finisher() == Some(id) && !t.state().is_terminal())
}

/// The cause the agent's standing stop record names: a program's own signal, folded to a
/// typed `Stop` (`program` set), or for Devin, which has no hooks, the account-level quota
/// read (`agent.quota` exhausted) while it sits idle. A screen-read record (`program` unset)
/// is the check's own output, not an input — it names no cause of its own.
fn signal_cause(s: &State, id: &str, a: &Agent, now: DateTime<Utc>) -> Option<Cause> {
    match s.episodes.get(id) {
        // A record speaks for the turn it arrived in: anything older than the last
        // working stretch is a replay, not a live cause.
        Some(crate::state::Stop {
            program: Some(stop),
            session,
            ..
        }) => {
            if !session.is_empty() && session != &a.session {
                return None;
            }
            if a.worked.is_some_and(|w| stop.since < w) {
                return None;
            }
            let with = |what: &str| match &stop.detail {
                d if !d.is_empty() => format!("{what}: {d}"),
                _ => what.to_string(),
            };
            Some(match &stop.cause {
                crate::state::EpisodeCause::Quota { until } => Cause {
                    kind: StuckCause::Quota,
                    detail: "the program reported its quota exhausted".into(),
                    until: *until,
                },
                crate::state::EpisodeCause::RateLimit { until } => Cause {
                    kind: StuckCause::RateLimit,
                    detail: with("rate limited"),
                    until: *until,
                },
                crate::state::EpisodeCause::Permission => {
                    Cause::simple(StuckCause::Permission, "a permission prompt waits")
                }
                crate::state::EpisodeCause::Question => Cause {
                    kind: StuckCause::Question,
                    detail: with("it asks the principal"),
                    until: None,
                },
                crate::state::EpisodeCause::ContextFull => Cause {
                    kind: StuckCause::ContextFull,
                    detail: with("context nearly full"),
                    until: None,
                },
                crate::state::EpisodeCause::Compacting => Cause::simple(
                    StuckCause::ContextFull,
                    "the program is compacting its context",
                ),
                crate::state::EpisodeCause::Error => Cause {
                    kind: StuckCause::Error,
                    detail: with("error"),
                    until: None,
                },
                crate::state::EpisodeCause::Account => Cause {
                    kind: StuckCause::Account,
                    detail: with("account problem"),
                    until: None,
                },
                _ => Cause {
                    kind: stop.cause.kind(),
                    detail: stop.detail.clone(),
                    until: stop.cause.until(),
                },
            })
        }
        _ => {
            // Devin reports no hooks; its quota is account-level — `agent.quota` exhausted
            // plus a stopped agent IS the structured signal. But only an episode that began
            // at or after the account ran out can be stuck on it: an agent already idle
            // (finished, waiting) when the outage started is just idle.
            if a.kind.as_deref() == Some("devin")
                && s.quotas
                    .get(&format!("{}:devin", a.host))
                    .is_some_and(|q| q.stopped_by_outage(a.since, now))
                && !task_closed(s, id)
            {
                return Some(Cause {
                    kind: StuckCause::Quota,
                    detail: "the program's account is out of quota".into(),
                    until: None,
                });
            }
            None
        }
    }
}

/// When a limit the recorded `stop` names lifts: the reset its cause carries; with none,
/// 5 min for a rate limit and `QUOTA_WAIT` for a quota (a notice with no time is re-checked,
/// never held for good).
pub(crate) fn recorded_reset(stop: &crate::state::Program) -> DateTime<Utc> {
    stop.cause.until().unwrap_or_else(|| {
        stop.since
            + if matches!(stop.cause, crate::state::EpisodeCause::RateLimit { .. }) {
                RL_DEFAULT
            } else {
                QUOTA_WAIT
            }
    })
}

/// Classify an intentional hold, a pending permission, a resource wait or a structured signal.
pub fn cause_of(s: &State, id: &str, a: &Agent, detected: Option<Cause>) -> Cause {
    if let Some(detail) = crate::doctor::held(s, id) {
        return Cause {
            kind: StuckCause::Held,
            detail,
            until: None,
        };
    }
    // A failed login outranks a prompt on screen and a resource wait: its ACCOUNT tell is the
    // one notice such an agent gets (#460).
    if let Some(
        c @ Cause {
            kind: StuckCause::Account,
            ..
        },
    ) = detected
    {
        return c;
    }
    // A limit blocks too: Devin's rate-limit notice and Codex's usage-limit notice make their
    // host record `blocked` (#310, #335).
    if a.state == AgentState::Blocked
        && detected.as_ref().is_none_or(|c| {
            !matches!(
                c.kind,
                StuckCause::RateLimit | StuckCause::Quota | StuckCause::Error
            )
        })
    {
        return Cause::simple(StuckCause::Permission, "a permission or trust prompt waits");
    }
    if let Some((detail, _, _)) = crate::doctor::resource_wait(s, a) {
        return Cause {
            kind: StuckCause::Resource,
            detail,
            until: None,
        };
    }
    detected.unwrap_or_else(|| {
        if matches!(a.state, AgentState::Idle | AgentState::Done) && a.worked.is_some() {
            Cause::simple(StuckCause::Waiting, "idle, no blocking condition reported")
        } else {
            Cause::simple(StuckCause::Unknown, "no known cause reported")
        }
    })
}

// ---------- the action, once per episode ----------

/// The `(session, state start)` an episode is once-per: another `agent.up` or another state
/// (a deaf agent's: another unread tell) is a new episode and re-earns the acts.
#[derive(Debug, Clone, PartialEq)]
pub struct EpisodeId {
    session: String,
    since: i64,
}

/// A stopped agent's once-per-episode action state, one per `Seen.episodes` row. `step` moves `Seen` to `Acting` when a
/// cause earns its act; `resolve` moves `Acting` to `Acted` when the write lands or `Failed`
/// when it does not (or had nobody to send to). `Failed` retries the act once on a later
/// pass, then tells the lead of the failure once. Any state/cause/session change is a new
/// episode (`for_cause`); an agent that works or goes down loses the row (`Seen.episodes`).
#[derive(Debug, Default)]
pub enum Episode {
    #[default]
    Clear,
    /// The cause stands; its act is not yet due or did not apply.
    Seen { id: EpisodeId, cause: StuckCause },
    /// An act was chosen and is in flight — `resolve` finishes the move.
    Acting {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
        retried: bool,
        /// A `continue` is what failed, so giving up gives up on it.
        stuck_continue: bool,
    },
    /// Its acts landed: `told` — a tell or a handoff went; `continued` — a rate limit's
    /// `continue` went (only a RateLimit episode ever sets it).
    Acted {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
    },
    /// The chosen act failed; `retried` marks the one retry already spent.
    Failed {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
        retried: bool,
        stuck_continue: bool,
    },
}

impl Episode {
    /// (Re)opens the episode `(a.session, start)` for `kind`: a different id or cause
    /// resets it `Seen`; the standing state of the same one is kept.
    fn for_cause(&mut self, a: &Agent, start: DateTime<Utc>, kind: StuckCause) -> &mut Self {
        let id = EpisodeId {
            session: a.session.clone(),
            since: start.timestamp(),
        };
        let same = match self {
            Self::Seen { id: i, cause: c }
            | Self::Acting {
                id: i, cause: c, ..
            }
            | Self::Acted {
                id: i, cause: c, ..
            }
            | Self::Failed {
                id: i, cause: c, ..
            } => *i == id && *c == kind,
            Self::Clear => false,
        };
        if !same {
            *self = Self::Seen { id, cause: kind };
        }
        self
    }

    /// Move the standing state to `Acting` — the act `run` is about to attempt. `told`,
    /// `continued` and the retry budget carry over from whatever stands.
    fn begin(&mut self, cause: StuckCause) {
        let (id, told, continued, retried, stuck_continue) = match self {
            Self::Seen { id, .. } => (id.clone(), false, false, false, false),
            Self::Acting {
                id,
                told,
                continued,
                retried,
                stuck_continue,
                ..
            } => (id.clone(), *told, *continued, *retried, *stuck_continue),
            Self::Acted {
                id,
                told,
                continued,
                ..
            } => (id.clone(), *told, *continued, false, false),
            // Retrying a failure spends the budget: this attempt is the retry.
            Self::Failed {
                id,
                told,
                continued,
                stuck_continue,
                ..
            } => (id.clone(), *told, *continued, true, *stuck_continue),
            Self::Clear => return,
        };
        *self = Self::Acting {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        };
    }

    /// `run`'s outcome moves `Acting` on: the episode has acted, or the act `Failed` and
    /// earns one retry.
    fn resolve(&mut self, act: &Act, ok: bool) {
        let Self::Acting {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        } = self
        else {
            return;
        };
        *self = if ok {
            Self::Acted {
                id: id.clone(),
                cause: *cause,
                told: *told || matches!(act, Act::Tell { .. } | Act::Handoff { .. }),
                continued: *continued || matches!(act, Act::Continue),
            }
        } else {
            Self::Failed {
                id: id.clone(),
                cause: *cause,
                told: *told,
                continued: *continued,
                retried: *retried,
                stuck_continue: *stuck_continue || matches!(act, Act::Continue),
            }
        };
    }

    /// No act could be built at all — nobody to tell — so the act is owed; a retry already
    /// spent stays spent.
    fn fail(&mut self) {
        let (id, cause, told, continued, retried, stuck_continue) = match self {
            Self::Seen { id, cause } => (id.clone(), *cause, false, false, false, false),
            Self::Acting {
                id,
                cause,
                told,
                continued,
                retried,
                stuck_continue,
            }
            | Self::Failed {
                id,
                cause,
                told,
                continued,
                retried,
                stuck_continue,
            } => (
                id.clone(),
                *cause,
                *told,
                *continued,
                *retried,
                *stuck_continue,
            ),
            Self::Acted { .. } | Self::Clear => return,
        };
        *self = Self::Failed {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        };
    }
}

/// What the host does for a cause; every variant lands in the log as an event or a key.
/// Only a structured signal ever earns one: `continue` for a rate limit, a handoff for
/// quota far out. Everything else is a tell to the lead.
pub enum Act {
    /// `continue` once, as a doorbell to the agent itself.
    Continue,
    /// A `msg.sent` to the lead (`to`), `kind` the cause's name.
    Tell {
        to: String,
        kind: String,
        text: String,
    },
    /// Hand the agent's work to profile `to` (a `spawn.requested` with `replaces`).
    Handoff { to: String, extra: String },
}

fn tell(s: &State, id: &str, kind: StuckCause, text: String) -> Option<Act> {
    // A lead outside the fleet tree is never rung on the fleet's own initiative.
    let to = crate::doctor::escalate(s, id)
        .filter(|l| s.in_tree(l))
        .or_else(|| s.coordinator())?;
    Some(Act::Tell {
        to: to.to_string(),
        kind: kind.name().to_uppercase(),
        text,
    })
}

/// The facts `step` reads for one pass: the agent, the screen hint text for the message, and
/// the caller's lookups — `handoff` is the vetted `on_quota` profile a `quota` cause may be
/// handed to.
pub struct Ctx<'a> {
    pub s: &'a State,
    pub id: &'a str,
    pub a: &'a Agent,
    pub hint: &'a str,
    pub now: DateTime<Utc>,
    pub handoff: Option<&'a str>,
}

/// The one action a cause earns this pass, or `None`. `Seen` (and a retrying `Failed`)
/// move to `Acting` when the cause's act is chosen; `Acted` refuses; a spent `Failed` earns
/// one tell of the failure itself. An act that cannot be built — nobody to tell — `fail`s
/// the episode without `Acting`. The caller `resolve`s `Acting` by `run`'s outcome.
pub fn step(c: &Ctx, cause: &Cause, ep: &mut Episode) -> Option<Act> {
    let (s, id, a, now) = (c.s, c.id, c.a, c.now);
    let (told, continued) = match ep {
        Episode::Clear => return None,
        Episode::Seen { .. } => (false, false),
        // An act still in flight is not re-chosen: `resolve` first, then the pass decides.
        Episode::Acting { .. } => return None,
        Episode::Acted {
            told, continued, ..
        }
        | Episode::Failed {
            told,
            continued,
            retried: false,
            ..
        } => (*told, *continued),
        // The act failed twice: the lead hears of the failure once, then the episode ends.
        Episode::Failed { retried: true, .. } => {
            let mut act = tell(
                s,
                id,
                cause.kind,
                format!(
                    "{}: the {} act failed twice",
                    crate::host::short(id),
                    cause.kind.name()
                ),
            );
            // Its own kind: the log dedupe would take the cause's earlier tell for it.
            if let Some(Act::Tell { kind, .. }) = &mut act {
                kind.push_str("_FAILED");
            }
            ep.begin(cause.kind);
            // Once the lead heard that the `continue` failed, it is not attempted again; a
            // failed tell leaves the `continue` still to come.
            if let Episode::Acting {
                continued,
                stuck_continue: true,
                ..
            } = ep
                && act.is_some()
            {
                *continued = true;
            }
            return act;
        }
    };
    let act = match cause.kind {
        StuckCause::Quota => {
            if told {
                None
            } else {
                // Only a KNOWN far reset earns the handoff; an unknown reset is told, not moved. codex's
                // model-switch picker (#385) holds the agent until someone answers it: handed off too.
                let picker = cause.detail == crate::spawn::SWITCH_PICKER_CAUSE;
                let far = picker || cause.until.is_some_and(|u| u - now > QUOTA_WAIT);
                let until = cause
                    .until
                    .map(|u| crate::ui::at(now, u))
                    .unwrap_or_else(|| "an unknown time".into());
                if far && c.handoff.is_some() {
                    Some(Act::Handoff {
                        to: c.handoff?.to_string(),
                        extra: format!(
                            "out of {} quota until {until}",
                            a.kind.as_deref().unwrap_or("its program's")
                        ),
                    })
                } else {
                    let text = if picker {
                        // A usage-limit notice above the picker names the reset (#393); the picker alone
                        // shows before the limit.
                        let reset = cause
                            .until
                            .map(|_| format!(", out of quota until {until}"))
                            .unwrap_or_default();
                        format!(
                            "{}: {}{reset} (no on_quota fallback)",
                            crate::host::short(id),
                            cause.detail
                        )
                    } else {
                        format!("{} is out of quota until {until}", crate::host::short(id))
                    };
                    tell_or_fail(s, id, cause.kind, text, ep)
                }
            }
        }
        StuckCause::RateLimit => {
            // The lead hears once per episode when it lifts; the agent is not lost.
            if !told && let Some(u) = cause.until.filter(|u| now < *u) {
                tell_or_fail(
                    s,
                    id,
                    cause.kind,
                    format!(
                        "{} is rate limited until {}; its tells wait and it is told to continue then",
                        crate::host::short(id),
                        crate::ui::at(now, u)
                    ),
                    ep,
                )
            } else if !continued && cause.until.is_none_or(|u| now >= u) {
                Some(Act::Continue)
            } else {
                None
            }
        }
        StuckCause::Resource => {
            if told {
                None
            } else {
                let (_, since, eta) = crate::doctor::resource_wait(s, a)?;
                // the wait is overdue once it beats 2× the holder's stated ETA or 60 min
                let waited = now - since;
                if waited > Duration::minutes(60) || eta.is_some_and(|e| waited > e * 2) {
                    tell_or_fail(
                        s,
                        id,
                        cause.kind,
                        format!("{} {}", crate::host::short(id), cause.detail),
                        ep,
                    )
                } else {
                    None
                }
            }
        }
        // A held task and a resource wait are silent; `permission`, `waiting` and `unknown`
        // are covered by the HUNG/STALLED push, which already names the cause.
        StuckCause::Held | StuckCause::Permission | StuckCause::Waiting | StuckCause::Unknown => {
            None
        }
        // question, context_full, error, account, unsent: one tell to the lead per episode.
        _ if told => None,
        _ => tell_or_fail(
            s,
            id,
            cause.kind,
            format!("{}: {}{}", crate::host::short(id), cause.detail, c.hint),
            ep,
        ),
    };
    if let Some(act) = act {
        ep.begin(cause.kind);
        return Some(act);
    }
    None
}

/// `tell`, and when nobody can be told the episode `fail`s — the act is owed and will be
/// retried rather than silently skipped.
fn tell_or_fail(
    s: &State,
    id: &str,
    kind: StuckCause,
    text: String,
    ep: &mut Episode,
) -> Option<Act> {
    let act = tell(s, id, kind, text);
    if act.is_none() {
        ep.fail();
    }
    act
}

// ---------- the host side ----------

/// Each agent's per-episode stuck-act state.
#[derive(Default)]
pub struct Seen {
    pub episodes: HashMap<String, Episode>,
}

#[derive(Debug, Clone)]
pub(crate) struct Observation {
    pub status: crate::opencode::Status,
    pub progress: Option<DateTime<Utc>>,
    pub progress_known: bool,
    pub retry_until: Option<DateTime<Utc>>,
}

/// Reconcile a complete durable session log; an incomplete or foreign log proves nothing.
fn observe_event(
    event: &serde_json::Value,
    sid: &str,
    last: &mut Option<u64>,
    progress: &mut Option<DateTime<Utc>>,
    retry: &mut Option<DateTime<Utc>>,
) -> anyhow::Result<bool> {
    use anyhow::{Context, bail};
    if event["type"] == "log.synced" {
        if event["aggregateID"].as_str() != Some(sid)
            || last.is_some_and(|seen| {
                event["seq"]
                    .as_u64()
                    .is_some_and(|watermark| watermark != seen)
            })
            || (!event["seq"].is_null() && event["seq"].as_u64().is_none())
        {
            bail!("session log watermark mismatch");
        }
        return Ok(true);
    }
    if event
        .pointer("/durable/aggregateID")
        .and_then(|v| v.as_str())
        != Some(sid)
        || event.pointer("/data/sessionID").and_then(|v| v.as_str()) != Some(sid)
    {
        bail!("session log identity mismatch");
    }
    let seq = event
        .pointer("/durable/seq")
        .and_then(|v| v.as_u64())
        .context("session log sequence missing")?;
    if last.is_some_and(|prev| seq <= prev) {
        bail!("session log sequence out of order");
    }
    *last = Some(seq);
    let kind = event["type"]
        .as_str()
        .context("session event type missing")?;
    if kind == "session.retry.scheduled" {
        let millis = event
            .pointer("/data/at")
            .and_then(|v| v.as_i64())
            .context("retry deadline missing")?;
        *retry = Some(DateTime::from_timestamp_millis(millis).context("invalid retry deadline")?);
    } else if kind == "session.execution.started"
        || kind.starts_with("session.step.")
        || kind.starts_with("session.tool.")
    {
        let millis = event["created"]
            .as_i64()
            .context("progress timestamp missing")?;
        let at = DateTime::from_timestamp_millis(millis).context("invalid progress timestamp")?;
        *progress = Some(if kind == "session.execution.started" {
            at
        } else {
            progress.map_or(at, |old| old.max(at))
        });
        if matches!(
            kind,
            "session.execution.started"
                | "session.step.started"
                | "session.step.first-token"
                | "session.step.streamed"
        ) {
            *retry = None;
        }
    } else if matches!(
        kind,
        "session.execution.succeeded"
            | "session.execution.failed"
            | "session.execution.interrupted"
    ) {
        *retry = None;
        let millis = event["created"]
            .as_i64()
            .context("execution timestamp missing")?;
        *progress =
            Some(DateTime::from_timestamp_millis(millis).context("invalid execution timestamp")?);
    }
    Ok(false)
}

pub(crate) async fn observe_v2(
    host: &Host,
    id: &str,
    agent: &Agent,
) -> anyhow::Result<Observation> {
    use anyhow::{Context, bail};
    let sid = agent.pane.as_deref().context("agent has no session")?;
    if agent.session.is_empty() {
        bail!("agent generation is unknown");
    }
    let session = host.cfg.oc.get(sid).await?.context("session missing")?;
    if session.archived
        || !session.fleet.as_ref().is_some_and(|f| {
            f.instance == host.cfg.oc.instance
                && f.server == host.cfg.session
                && f.host == host.cfg.host
                && f.agent == id
                && id == format!("agent:{}/{}/{}", f.host, f.server, f.name)
        })
    {
        bail!("session identity mismatch");
    }
    let identity = session.fleet.clone();
    let status = host.cfg.oc.status(sid).await?;
    let (progress, retry_until, progress_known) = if matches!(
        status,
        crate::opencode::Status::Blocked(
            crate::opencode::BlockReason::Permission | crate::opencode::BlockReason::Form
        )
    ) {
        (None, None, true)
    } else {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut log = host.cfg.oc.log(sid, None, false).await?;
            let (mut last, mut progress, mut retry) = (None, None, None);
            while let Some(event) = log.next().await {
                let event = event?;
                if observe_event(&event, sid, &mut last, &mut progress, &mut retry)? {
                    // A watermark without event payloads is valid, but cannot prove inactivity.
                    let known = last.is_some() || event["seq"].as_u64().is_none();
                    return Ok::<_, anyhow::Error>((progress, retry, known));
                }
            }
            bail!("session log ended before synchronization")
        })
        .await
        .context("session log timed out")??
    };
    let final_status = host.cfg.oc.status(sid).await?;
    if final_status != status {
        bail!("session status changed during observation");
    }
    let current = host.client.state().await?;
    if current
        .agents
        .get(id)
        .is_none_or(|a| a.session != agent.session || a.pane.as_deref() != Some(sid))
    {
        bail!("agent generation changed");
    }
    let session = host.cfg.oc.get(sid).await?.context("session disappeared")?;
    if session.archived
        || session.fleet != identity
        || !session.fleet.as_ref().is_some_and(|f| {
            f.instance == host.cfg.oc.instance
                && f.server == host.cfg.session
                && f.host == host.cfg.host
                && f.agent == id
                && id == format!("agent:{}/{}/{}", f.host, f.server, f.name)
        })
    {
        bail!("session ownership changed");
    }
    if let Some(meta) = &session.fleet
        && let Some(spawn) = &meta.spawn
    {
        let sp = current
            .spawns
            .get(spawn)
            .context("session spawn is not in the hub")?;
        if sp.request.agent != id
            || sp.request.host != host.cfg.host
            || !sp
                .result()
                .is_some_and(|result| result.ok && result.pane.as_deref() == Some(sid))
            || sp.start().map(|start| start.run.as_str()) != meta.run.as_deref()
        {
            bail!("session spawn identity mismatch");
        }
    }
    Ok(Observation {
        status,
        progress,
        progress_known,
        retry_until,
    })
}

/// `minute` precision is enough for `until`: a countdown re-parses to the same instant.
fn minute(t: Option<DateTime<Utc>>) -> Option<i64> {
    t.map(|t| t.timestamp() / 60)
}

/// The `on_quota` profile `id` may be handed to, when this host can use it: never a profile
/// whose quota account is the agent's own — a haiku shares the stock claude account, so a
/// claude agent is never handed to it here — one pinned to another host (the worktree cannot
/// move), or one spawn routing refuses for quota or login. `None` while a replacement is open.
pub fn on_quota(host: &Host, s: &State, id: &str, now: DateTime<Utc>) -> Option<String> {
    if crate::spawn::replacement_open(s, id) {
        return None;
    }
    let sp = s.spawn_of(id)?;
    if !crate::handoff::may_request(&sp.handoff, crate::handoff::Why::Quota) {
        return None;
    }
    let checkout = host.cfg.checkouts_now().ok()?.remove(&sp.request.repo)?;
    let (cfg, _) = crate::spawn::load_in(&checkout, host.cfg.config_dir.as_deref()).ok()?;
    let prof = cfg.profiles.get(&sp.request.profile)?;
    let to = prof.on_quota.as_deref()?;
    let target = cfg.profiles.get(to)?;
    // An unspecified OpenCode account cannot prove that the target uses another account.
    if prof.kind == "opencode"
        && target.kind == "opencode"
        && (prof
            .quota_account
            .as_deref()
            .is_none_or(|v| v.trim().is_empty())
            || target
                .quota_account
                .as_deref()
                .is_none_or(|v| v.trim().is_empty()))
    {
        return None;
    }
    if crate::spawn::quota_kind(target) == crate::spawn::quota_kind(prof)
        || target
            .host
            .as_ref()
            .is_some_and(|pin| pin != &host.cfg.host)
        || crate::spawn::quota_block_reason(
            s,
            &host.cfg.host,
            &crate::spawn::quota_kind(target),
            now,
        )
        .is_some()
    {
        return None;
    }
    Some(to.to_string())
}

/// Whether `check` reads why `id` is stopped: idle or blocked, deaf to a tell, hung mid-turn,
/// or stopped on its account, whose ACCOUNT notification is the one notice it gets.
fn eligible(s: &State, id: &str, a: &Agent, deaf: bool, now: DateTime<Utc>) -> bool {
    matches!(a.state, AgentState::Idle | AgentState::Blocked)
        || s.stopped_on_account(id)
        || deaf
        || (a.state == AgentState::Working && crate::doctor::hung(s, id, a, now).is_some())
}

/// Record the session's reconciled cause, or clear it on recent progress; run at most one
/// cause-specific action per episode.
/// Returns the cause for the caller's report — `None` when the agent is not stuck.
#[allow(clippy::too_many_arguments)]
pub async fn check(
    host: &Arc<Host>,
    s: &State,
    events: &[Event],
    eps: &mut HashMap<String, Episode>,
    id: &str,
    a: &Agent,
    now: DateTime<Utc>,
) -> Option<(Cause, String)> {
    use crate::opencode::{BlockReason, Status};
    let observed = match observe_v2(host, id, a).await {
        Ok(value) => value,
        Err(err) => {
            eprintln!("agent-fleet host: cannot reconcile {id}: {err:#}");
            return None;
        }
    };
    let stall = Duration::minutes(host.cfg.stall_min as i64);
    let blocked = match &observed.status {
        Status::Blocked(BlockReason::Permission) => Some(Cause::simple(
            StuckCause::Permission,
            "OpenCode is waiting for permission",
        )),
        Status::Blocked(BlockReason::Form) => Some(Cause::simple(
            StuckCause::Question,
            "OpenCode is waiting for a form response",
        )),
        _ => observed.retry_until.map(|until| Cause {
            kind: StuckCause::RateLimit,
            detail: "OpenCode scheduled a model retry".into(),
            until: Some(until),
        }),
    };
    if let Some(cause) = blocked {
        if s.episodes.get(id).is_none_or(|e| {
            !e.recorded
                || e.cause.kind() != cause.kind
                || minute(e.cause.until()) != minute(cause.until)
        }) {
            host.publish(host.presence(Known::AgentStuck(AgentStuck {
                agent: id.to_string(),
                cause: Some(cause.kind),
                detail: cause.detail,
                until: cause.until,
                session: Some(a.session.clone()),
            })))
            .await;
        }
        // A pending decision or server retry is blocked, not a hung turn. The caller must
        // not advance the stall ladder or send a continue on that evidence.
        eps.remove(id);
        return None;
    }
    // Rune may persist only a watermark. A generation-bound program signal is independent
    // evidence, but a watermark never proves a working turn has stopped making progress.
    let signal = signal_cause(s, id, a, now);
    if !observed.progress_known
        && (matches!(observed.status, Status::Working)
            || signal.is_none()
            || s.episodes
                .get(id)
                .is_none_or(|episode| episode.program.is_none()))
    {
        return None;
    }
    let mut current = a.clone();
    current.state = match &observed.status {
        Status::Idle => AgentState::Idle,
        Status::Working => AgentState::Working,
        Status::Blocked(_) => AgentState::Blocked,
    };
    if matches!(observed.status, Status::Working) {
        if observed
            .progress
            .is_some_and(|at| at > now + Duration::minutes(1))
        {
            return None; // a clock anomaly is not evidence of a hang
        }
        let last = observed.progress.unwrap_or(a.since).max(a.since);
        if now - last < stall {
            not_stuck(host, s, eps, id).await;
            return None;
        }
    } else if matches!(observed.status, Status::Idle)
        && !eligible(
            s,
            id,
            &current,
            crate::doctor::deaf(s, id, a, now, stall).is_some(),
            now,
        )
    {
        not_stuck(host, s, eps, id).await;
        return None;
    }
    let detected = match &observed.status {
        Status::Blocked(BlockReason::Failed(detail)) => {
            Some(Cause::simple(StuckCause::Error, detail))
        }
        _ => signal,
    };
    let mut cause = cause_of(s, id, &current, detected);
    if matches!(observed.status, Status::Working) && cause.kind == StuckCause::Unknown {
        cause.detail = "active OpenCode turn has not reported progress".into();
    }
    if let Some(prev) = s
        .episodes
        .get(id)
        .filter(|prev| prev.cause.kind() == cause.kind)
    {
        cause.until = prev.cause.until().or(cause.until);
    }
    if s.episodes.get(id).is_none_or(|e| {
        !e.recorded
            || e.cause.kind() != cause.kind
            || minute(e.cause.until()) != minute(cause.until)
    }) || !s
        .stalls
        .get(id)
        .is_some_and(crate::stall::Ladder::is_active)
    {
        host.publish(host.presence(Known::AgentStuck(AgentStuck {
            agent: id.to_string(),
            cause: Some(cause.kind),
            detail: cause.detail.clone(),
            until: cause.until,
            session: Some(a.session.clone()),
        })))
        .await;
    }
    let start = if matches!(observed.status, Status::Working) {
        observed.progress.unwrap_or(a.since).max(a.since)
    } else {
        crate::doctor::deaf(s, id, a, now, stall).map_or(a.since, |(at, _)| at)
    };
    if task_closed(s, id) && cause.kind != StuckCause::Account
        || cause.kind == StuckCause::Quota && crate::spawn::replacement_open(s, id)
        || now - start < stall
    {
        return observed.progress_known.then_some((cause, String::new()));
    }
    let handoff = (cause.kind == StuckCause::Quota)
        .then(|| on_quota(host, s, id, now))
        .flatten();
    let ep = eps
        .entry(id.to_string())
        .or_default()
        .for_cause(a, start, cause.kind);
    if let Some(act) = step(
        &Ctx {
            s,
            id,
            a: &current,
            hint: "",
            now,
            handoff: handoff.as_deref(),
        },
        &cause,
        ep,
    ) {
        match downgrade(host.cfg.stuck_act, s.in_tree(id), s, id, &cause, act) {
            Some(act) => {
                let ok = run(host, s, events, id, a, &cause, &act).await;
                ep.resolve(&act, ok);
            }
            None => ep.fail(),
        }
    }
    // A signal may justify its own action but cannot prove a stalled execution.
    observed.progress_known.then_some((cause, String::new()))
}

/// The agent is not stopped: clear its `agent.stuck` record and its episode.
async fn not_stuck(host: &Arc<Host>, s: &State, eps: &mut HashMap<String, Episode>, id: &str) {
    if s.episodes.get(id).is_some_and(|e| e.recorded) {
        host.publish(host.presence(Known::AgentStuck(AgentStuck {
            agent: id.to_string(),
            cause: None,
            detail: "back at work".into(),
            until: None,
            session: s.session_of(id),
        })))
        .await;
    }
    eps.remove(id);
}

/// With `--stuck-act` off, or for a pane outside the fleet tree (never typed into on the
/// fleet's own initiative), the host never types into an agent and never hands its work
/// off: each would-be action becomes one tell to the lead of what it would have done.
/// `None` when there is nobody to tell.
fn downgrade(
    act_ok: bool,
    in_tree: bool,
    s: &State,
    id: &str,
    cause: &Cause,
    act: Act,
) -> Option<Act> {
    if act_ok && in_tree {
        return Some(act);
    }
    let name = crate::host::short(id);
    let text = match act {
        Act::Tell { .. } => return Some(act),
        Act::Handoff { to, extra } => format!("{name} would be handed to {to} ({extra})"),
        Act::Continue => format!("{name} would get a `continue` ({})", cause.detail),
    };
    let why = if in_tree {
        "stuck actions are off (--stuck-act)"
    } else {
        "the pane is outside the tree"
    };
    tell(s, id, cause.kind, format!("{text} — {why}"))
}

/// Runs the chosen act and answers whether it landed, so the episode can move `Acting` →
/// `Acted`/`Failed`. An act the log already holds — the dedupe across restarts — counts as
/// landed: the episode is done, not retried.
async fn run(
    host: &Arc<Host>,
    s: &State,
    events: &[Event],
    id: &str,
    a: &Agent,
    cause: &Cause,
    act: &Act,
) -> bool {
    let name = crate::host::short(id);
    match act {
        Act::Continue => {
            // The log is the dedupe across restarts: one `continue` per episode, like a tell.
            if events.iter().any(|e| {
                e.ts > a.since
                    && matches!(&e.body,
                        Body::Known(Known::MsgSent(m))
                            if m.kind == "CONTINUE" && m.reference == cause.kind.name() && m.to == id)
            }) {
                return true;
            }
            host.publish(host.presence(Known::MsgSent(MsgSent {
                to: id.to_string(),
                kind: "CONTINUE".into(),
                reference: cause.kind.name().into(),
                text: "continue where you stopped".into(),
                closes: Vec::new(),
                group: None,
            })))
            .await
        }
        Act::Tell { to, kind, text } => {
            // The log is the dedupe across restarts: one tell of this kind per episode.
            // Match full agent id, or a legacy short-name tell from this host (no `re`), so
            // same-short-name agents on two hosts never suppress each other and `handoffs()`'s
            // full-id `QUOTA` tell is recognized here too.
            let host_actor_id = host.actor().id;
            if events.iter().any(|e| {
                e.ts > a.since
                    && matches!(&e.body,
                        Body::Known(Known::MsgSent(m))
                            if m.kind == *kind
                                && m.to == *to
                                && (m.reference == id
                                    || (m.reference == name
                                        && e.actor.id == host_actor_id
                                        && e.re.is_none())))
            }) {
                return true;
            }
            let mut env = host.presence(Known::MsgSent(MsgSent {
                to: to.clone(),
                kind: kind.clone(),
                reference: id.to_string(),
                text: text.clone(),
                closes: Vec::new(),
                group: None,
            }));
            if let Some(session) = s.session_of(id) {
                env = env.re(session);
            }
            host.publish(env).await
        }
        Act::Handoff { to, extra } => {
            let Some((old_spawn, sp)) = s.spawn_entry_of(id) else {
                return false;
            };
            match crate::spawn::hand_off(
                host,
                s,
                old_spawn,
                sp,
                to,
                extra,
                crate::handoff::Why::Quota,
            )
            .await
            {
                Err(e) => {
                    eprintln!(
                        "agent-fleet host: handoff for {id} on {}: {e:#}",
                        cause.kind.name()
                    );
                    false
                }
                Ok(_) => true,
            }
        }
    }
}

/// #457: automatic context compactions after which an implementer's work moves to a fresh
/// session of its profile.
pub const COMPACTIONS: u32 = 3;

/// #457: the implementers of this host process (`prefix`) worn out by context compactions:
/// `COMPACTIONS` or more this incarnation, the turn over (idle or done, so no work in flight is
/// cut), a spawn record to hand over, no replacement open (also what keeps a host restart from
/// handing it off twice), its tasks not all finished, no PR of its `READY` merged and no retire
/// under way. One that its lead was already
/// asked about (`HANDOFF?` since its latest compaction) is left out.
pub fn worn_out<'a>(
    s: &'a State,
    events: &[Event],
    host: &str,
    prefix: &str,
    now: DateTime<Utc>,
) -> Vec<&'a String> {
    s.compactions
        .iter()
        .filter(|(id, c)| {
            c.count >= COMPACTIONS
                && id.starts_with(prefix)
                && s.agents.get(id).is_some_and(|a| {
                    a.host == host && matches!(a.state, AgentState::Idle | AgentState::Done)
                })
                && s.roles
                    .get(*id)
                    .is_some_and(|r| r.level == crate::event::Level::Implementer)
                && s.spawn_of(id).is_some_and(|sp| {
                    !matches!(
                        sp.handoff,
                        crate::handoff::Handoff::Requested { .. }
                            | crate::handoff::Handoff::Replaced { .. }
                    ) && !matches!(
                        sp.handoff,
                        crate::handoff::Handoff::Suggested { at }
                            | crate::handoff::Handoff::Failed { at, .. } if at >= c.last
                    )
                })
                // #651: a rate limit stops every agent of the account at once; a handoff
                // then only starts more sessions against the same limit.
                && !rate_limited(s, id, now)
                // Finished work, a merged PR, or a retire under way is nobody's to continue.
                && !task_closed(s, id)
                && !merged(s, events, id)
                && !s
                    .retires
                    .values()
                    .any(|r| &r.request.agent == *id && r.open())
        })
        .map(|(id, _)| id)
        .collect()
}

/// Whether a rate limit that has not reset yet holds `id`: its own signal or stuck record, or
/// (`quota_block_reason`) its account's, which for devin any agent of the host may have shown.
fn rate_limited(s: &State, id: &str, now: DateTime<Utc>) -> bool {
    s.episodes.get(id).is_some_and(|e| {
        matches!(e.cause, crate::state::EpisodeCause::RateLimit { until } if until.is_none_or(|u| u > now))
            || e.program.as_ref().is_some_and(|p| {
                matches!(p.cause, crate::state::EpisodeCause::RateLimit { .. })
                    && recorded_reset(p) > now
            })
    }) || s.agents.get(id).is_some_and(|a| {
        a.kind
            .as_deref()
            .is_some_and(|k| crate::spawn::quota_block_reason(s, &a.host, k, now).is_some())
    })
}

/// Whether a PR `id` sent a `READY` for has ended its merge lifecycle (`merge.done`): its work
/// is delivered and merged, whatever its task's state says.
fn merged(s: &State, events: &[Event], id: &str) -> bool {
    events.iter().any(|e| {
        e.actor.id == id
            && matches!(&e.body, Body::Known(Known::MsgSent(m))
                if m.kind == "READY"
                    && crate::review::pr_of(&m.reference, &m.text)
                        .is_some_and(|(slug, n)| s.pr_ended(&State::verdict_key(&slug, n))))
    })
}

/// #457: the one tell that asks `id`'s lead to hand it to a fresh session, saying `why` the
/// host does not: no `--stuck-act`, or its own handoff failed.
pub fn handoff_suggestion(s: &State, id: &str, why: &str) -> MsgSent {
    let name = crate::host::short(id);
    let n = s.compactions.get(id).map_or(0, |c| c.count);
    MsgSent {
        to: crate::doctor::escalate(s, id)
            .unwrap_or(crate::event::COORDINATOR)
            .to_string(),
        kind: "HANDOFF?".into(),
        reference: id.to_string(),
        text: format!(
            "{name} compacted its context {n} times on one PR: hand it to a fresh session (`agent-fleet handoff {name} --to <its profile>`); {why}"
        ),
        closes: Vec::new(),
        group: None,
    }
}

/// #460: once a turn of the same login ended after an agent stopped on its account (an agent
/// of the same program on the same host, `State::turns`), each such agent of this host process
/// (`prefix`) in the fleet tree is resumed once: one `CONTINUE` `account` when the host may act
/// (`--stuck-act`), else one `RESUME` tell to its lead naming it. So the human's `/login` and
/// one message in any pane resume the rest. A turn from before the stop never counts; the log
/// holds one until the agent ends a turn of its own, however often it stops again.
pub fn account_resumes(
    s: &State,
    events: &[Event],
    host: &str,
    prefix: &str,
    act: bool,
) -> Vec<MsgSent> {
    s.agents
        .iter()
        .filter(|(id, a)| {
            a.host == host && id.starts_with(prefix) && s.in_tree(id) && s.stopped_on_account(id)
        })
        .filter_map(|(id, _)| {
            let stop = s.episodes.get(id)?.program.as_ref()?;
            let fixed = s
                .turns
                .get(&format!("{host}:{}", stop.name))
                .is_some_and(|t| *t > stop.since);
            // One resume until the agent ends a turn of its own: a login broken for this agent
            // alone fails each CONTINUE anew, and each failure is a new stop (#460).
            let own = events
                .iter()
                .filter(|e| {
                    matches!(&e.body, Body::Known(Known::AgentSignal(d))
                        if &d.agent == id && d.signal == "turn_end")
                })
                .map(|e| e.ts)
                .max();
            let sent = events.iter().any(|e| {
                own.is_none_or(|t| e.ts > t)
                    && matches!(&e.body, Body::Known(Known::MsgSent(m))
                        if (m.kind == "CONTINUE" && m.reference == "account" && &m.to == id)
                            || (m.kind == "RESUME" && &m.reference == id))
            });
            if !fixed || sent {
                return None;
            }
            let name = crate::host::short(id);
            Some(if act {
                MsgSent {
                    to: id.clone(),
                    kind: "CONTINUE".into(),
                    reference: "account".into(),
                    text: "the login works again: continue where you stopped".into(),
                    closes: Vec::new(),
                    group: None,
                }
            } else {
                MsgSent {
                    to: crate::doctor::escalate(s, id)
                        .unwrap_or(crate::event::COORDINATOR)
                        .to_string(),
                    kind: "RESUME".into(),
                    reference: id.clone(),
                    text: format!(
                        "{name} stopped on its account and the login works again: tell it to continue (this host does not act, no --stuck-act)"
                    ),
                    closes: Vec::new(),
                    group: None,
                }
            })
        })
        .collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Quota;

    #[test]
    fn v2_durable_progress_and_retry_are_bound_to_the_session_and_execution() {
        let sid = "ses_test";
        let now = Utc::now();
        let mut seq = None;
        let mut progress = None;
        let mut retry = None;
        let event = |n: u64, kind: &str, data: serde_json::Value| {
            serde_json::json!({
                "type":kind,"created":now.timestamp_millis(),
                "durable":{"aggregateID":sid,"seq":n},"data":data
            })
        };
        observe_event(
            &event(
                0,
                "session.step.started",
                serde_json::json!({"sessionID":sid}),
            ),
            sid,
            &mut seq,
            &mut progress,
            &mut retry,
        )
        .unwrap();
        assert_eq!(progress.unwrap().timestamp_millis(), now.timestamp_millis());
        let due = now + Duration::minutes(2);
        observe_event(
            &event(
                1,
                "session.retry.scheduled",
                serde_json::json!({"sessionID":sid,"at":due.timestamp_millis()}),
            ),
            sid,
            &mut seq,
            &mut progress,
            &mut retry,
        )
        .unwrap();
        assert_eq!(retry.unwrap().timestamp_millis(), due.timestamp_millis());
        observe_event(
            &event(
                2,
                "session.step.started",
                serde_json::json!({"sessionID":sid}),
            ),
            sid,
            &mut seq,
            &mut progress,
            &mut retry,
        )
        .unwrap();
        assert!(retry.is_none());
        assert!(
            observe_event(
                &event(
                    2,
                    "session.tool.called",
                    serde_json::json!({"sessionID":sid})
                ),
                sid,
                &mut seq,
                &mut progress,
                &mut retry
            )
            .is_err()
        );
        assert!(
            observe_event(
                &event(
                    3,
                    "session.tool.called",
                    serde_json::json!({"sessionID":"ses_other"})
                ),
                sid,
                &mut seq,
                &mut progress,
                &mut retry
            )
            .is_err()
        );
        assert!(
            observe_event(
                &serde_json::json!({"type":"log.synced","aggregateID":sid,"seq":2}),
                sid,
                &mut seq,
                &mut progress,
                &mut retry
            )
            .unwrap()
        );
        assert!(
            observe_event(
                &serde_json::json!({"type":"log.synced","aggregateID":sid,"seq":3}),
                sid,
                &mut seq,
                &mut progress,
                &mut retry
            )
            .is_err()
        );
        // A server may return only a captured watermark with no event payloads.
        let (mut empty_seq, mut empty_progress, mut empty_retry) = (None, None, None);
        assert!(
            observe_event(
                &serde_json::json!({"type":"log.synced","aggregateID":sid,"seq":7}),
                sid,
                &mut empty_seq,
                &mut empty_progress,
                &mut empty_retry
            )
            .unwrap()
        );
        assert!(empty_progress.is_none() && empty_retry.is_none());
    }

    #[tokio::test]
    async fn v2_observation_requires_owned_session_current_generation_and_complete_log() {
        let dir = tempfile::tempdir().unwrap();
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_a", "a", "h", "s", "test");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hub = crate::hub::Hub::new(crate::store::Store::memory().unwrap()).unwrap();
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let host = Arc::new(Host::new(
            crate::host::Config {
                host: "h".into(),
                session: "s".into(),
                oc: fake.oc.clone(),
                replica: dir.path().join("replica"),
                data_dir: dir.path().into(),
                repos: Vec::new(),
                checkouts: Default::default(),
                config_dir: None,
                locks: Vec::new(),
                stall_min: 15,
                waiting_min: 10,
                stuck_act: false,
            },
            crate::client::Client::new(&url, "t".into(), dir.path().join("spool")),
            crate::store::Store::memory().unwrap(),
        ));
        let id = "agent:h/s/a";
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: id.into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Working,
            pane: Some("ses_a".into()),
        }));
        host.client.write_unspooled(&up).await.unwrap();
        let state = host.client.state().await.unwrap();
        let a = &state.agents[id];
        // Rune may provide a watermark with no payload. A separately written signal is
        // still evidence of a quota stop, but the watermark cannot justify escalation.
        fake.watermark(7);
        let signal = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: id.into(),
            },
            "p",
            Known::AgentSignal(AgentSignal {
                agent: id.into(),
                program: "opencode".into(),
                signal: "quota".into(),
                detail: Some("usage limit resets in 2 hours".into()),
            }),
        )
        .re(&up.id);
        host.client.write_unspooled(&signal).await.unwrap();
        let signalled_state = host.client.state().await.unwrap();
        let observed = observe_v2(&host, id, &signalled_state.agents[id])
            .await
            .unwrap();
        assert!(!observed.progress_known);
        let mut stale = signalled_state.clone();
        stale.episodes.get_mut(id).unwrap().session = "an-older-generation".into();
        assert!(
            check(
                &host,
                &stale,
                &[],
                &mut HashMap::new(),
                id,
                &stale.agents[id],
                Utc::now()
            )
            .await
            .is_none()
        );
        assert!(
            host.replica.lock().unwrap().all().unwrap().is_empty(),
            "a stale signal has no effect"
        );
        fake.set_active("ses_a", true);
        assert!(
            check(
                &host,
                &signalled_state,
                &[],
                &mut HashMap::new(),
                id,
                &signalled_state.agents[id],
                Utc::now()
            )
            .await
            .is_none()
        );
        assert!(
            host.replica.lock().unwrap().all().unwrap().is_empty(),
            "unknown active progress cannot act"
        );
        fake.set_active("ses_a", false);
        assert!(
            check(
                &host,
                &signalled_state,
                &[],
                &mut HashMap::new(),
                id,
                &signalled_state.agents[id],
                Utc::now()
            )
            .await
            .is_none(),
            "unknown history cannot authorize escalation"
        );
        let classified = host.client.state().await.unwrap();
        assert_eq!(
            classified.episodes[id].cause.kind(),
            StuckCause::Quota,
            "the independent signal must be recorded despite the empty log"
        );
        assert_eq!(fake.enqueues(), 0);
        fake.set_permission("ses_a", true);
        assert!(matches!(
            observe_v2(&host, id, a).await.unwrap().status,
            crate::opencode::Status::Blocked(crate::opencode::BlockReason::Permission)
        ));
        let mut episodes = HashMap::new();
        assert!(
            check(&host, &state, &[], &mut episodes, id, a, Utc::now())
                .await
                .is_none()
        );
        let after = host.client.state().await.unwrap();
        assert_eq!(after.episodes[id].cause.kind(), StuckCause::Permission);
        assert_eq!(
            fake.enqueues(),
            0,
            "permission is never answered by the host"
        );
        fake.set_permission("ses_a", false);
        fake.set_form("ses_a", true);
        assert!(matches!(
            observe_v2(&host, id, a).await.unwrap().status,
            crate::opencode::Status::Blocked(crate::opencode::BlockReason::Form)
        ));
        fake.set_form("ses_a", false);
        fake.set_active("ses_a", true);
        assert!(matches!(
            observe_v2(&host, id, a).await.unwrap().status,
            crate::opencode::Status::Working
        ));
        fake.omit_synced(true);
        assert!(observe_v2(&host, id, a).await.is_err());
        fake.omit_synced(false);
        fake.insert_session("ses_other", "a", "h", "s", "test");
        let newer = host.presence(Known::AgentUp(AgentUp {
            agent: id.into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Working,
            pane: Some("ses_other".into()),
        }));
        host.client.write_unspooled(&newer).await.unwrap();
        assert!(observe_v2(&host, id, a).await.is_err());
    }

    /// #460: a claude agent herdr shows `done` after its turn failed on its account is read,
    /// so its ACCOUNT tell goes; a plain `done` one is not.
    #[test]
    fn a_done_agent_stopped_on_its_account_is_read_for_its_cause() {
        let now = Utc::now();
        let mut s = State::default();
        let a: Agent = serde_json::from_value(serde_json::json!({
            "host": "h", "kind": "claude", "state": "done", "since": now
        }))
        .unwrap();
        s.agents.insert("agent:h/s/a".into(), a.clone());
        assert!(!eligible(&s, "agent:h/s/a", &a, false, now));
        s.episodes.insert(
            "agent:h/s/a".into(),
            crate::state::signalled("account", Some("authentication_failed"), "claude", now)
                .unwrap(),
        );
        assert!(eligible(&s, "agent:h/s/a", &a, false, now));
    }

    /// #457: an implementer whose context was compacted 3 times this incarnation is worn out
    /// once its turn is over; its lead is asked once per compaction without --stuck-act.
    #[test]
    fn an_implementer_compacted_three_times_is_worn_out_once_its_turn_is_over() {
        use crate::event::{
            Actor, ActorKind, AgentDown, AgentSignal, AgentStateChanged, AgentUp, Envelope, Level,
        };
        let t0 = Utc::now() - Duration::minutes(30);
        let (a, c) = ("agent:h/s/a", "agent:h/s/c");
        let ev = |mins: i64, actor: &str, body| {
            let mut e = Envelope::new(
                Actor {
                    kind: if actor.starts_with("host:") {
                        ActorKind::Host
                    } else {
                        ActorKind::Agent
                    },
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + Duration::minutes(mins);
            e
        };
        let up = |id: &str| {
            ev(
                0,
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Done,
                    pane: None,
                }),
            )
        };
        let role = |id: &str, level, lead: Option<&str>| {
            ev(
                0,
                c,
                Known::AgentRole(crate::event::AgentRole {
                    model_role: None,
                    agent: id.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
        };
        let spawn = |id: &str, name: &str| {
            ev(
                0,
                c,
                Known::SpawnRequested(Box::new(crate::event::SpawnRequested {
                    model_role: None,
                    expect: None,
                    name: name.into(),
                    agent: id.into(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: Some(7),
                    branch: "b".into(),
                    profile: "cl".into(),
                    brief: "do it".into(),
                    level: Some(Level::Implementer),
                    lead: Some(c.into()),
                    worktree: None,
                    replaces: None,
                    handoff: None,
                    in_place: false,
                    why: "t".into(),
                })),
            )
        };
        let compact = |mins, id: &str| {
            ev(
                mins,
                id,
                Known::AgentSignal(AgentSignal {
                    agent: id.into(),
                    program: "claude".into(),
                    signal: "compacting".into(),
                    detail: None,
                }),
            )
        };
        let state = |mins, id: &str, st| {
            ev(
                mins,
                "host:h",
                Known::AgentState(AgentStateChanged {
                    agent: id.into(),
                    state: st,
                    session: None,
                }),
            )
        };
        let mut log = vec![
            up(a),
            up(c),
            role(c, Level::RootCoordinator, None),
            role(a, Level::Implementer, Some(c)),
            spawn(a, "a"),
            spawn(c, "c"),
        ];
        for m in 1..=3 {
            log.push(compact(m, c)); // a lead is never worn out
        }
        let worn = |log: &[Event]| -> Vec<String> {
            worn_out(&State::fold(log), log, "h", "agent:h/s/", Utc::now())
                .into_iter()
                .cloned()
                .collect()
        };
        log.push(compact(1, a));
        log.push(compact(2, a));
        assert!(worn(&log).is_empty(), "two compactions");
        log.push(compact(3, a));
        log.push(state(3, a, AgentState::Working));
        assert!(worn(&log).is_empty(), "mid-turn: no work in flight is cut");
        log.push(state(4, a, AgentState::Done));
        assert_eq!(worn(&log), [a]);
        // #651: devin's `PreCompact` fires for every background attempt, retries under a
        // rate limit included; only its `PostCompaction` is a compaction.
        let devin = |mins, signal: &str| {
            ev(
                mins,
                a,
                Known::AgentSignal(AgentSignal {
                    agent: a.into(),
                    program: "devin".into(),
                    signal: signal.into(),
                    detail: None,
                }),
            )
        };
        let mut dv = log[..6].to_vec();
        dv.push(state(1, a, AgentState::Done));
        let limited = |mins, wait: &str| {
            let mut e = devin(mins, "rate_limit");
            if let Body::Known(Known::AgentSignal(d)) = &mut e.body {
                d.detail = Some(format!("rate limit resets in {wait}"));
            }
            e
        };
        dv.push(limited(2, "90 minutes"));
        dv.extend((0..16).map(|_| devin(3, "compacting")));
        let st = State::fold(&dv);
        assert!(!st.compactions.contains_key(a), "attempts are not counted");
        assert_eq!(
            st.episodes[a].cause.kind(),
            StuckCause::RateLimit,
            "nor hide the limit"
        );
        dv.extend((4..7).map(|m| devin(m, "compacted")));
        assert!(worn(&dv).is_empty(), "never while rate limited");
        dv.push(devin(6, "idle"));
        assert!(worn(&dv).is_empty(), "an idle notice does not lift it");
        dv.push(devin(7, "turn_end"));
        assert_eq!(worn(&dv), [a]);
        dv.push(ev(
            8,
            "host:h",
            Known::AgentStuck(crate::event::AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::RateLimit),
                detail: "rate limited".into(),
                until: None,
                session: None,
            }),
        ));
        assert!(
            worn(&dv).is_empty(),
            "a rate-limit stuck record holds it too"
        );
        dv.pop();
        // A limit past its reset holds nothing.
        dv.push(limited(8, "1 minutes"));
        assert_eq!(worn(&dv), [a]);
        // Devin's limit is the account's: a sibling's screen holds this agent too.
        let b = "agent:h/s/b";
        let mut sibling = up(b);
        let mut own = up(a);
        for e in [&mut sibling, &mut own] {
            if let Body::Known(Known::AgentUp(u)) = &mut e.body {
                u.kind = Some("devin".into());
            }
        }
        dv[0] = own;
        let mut theirs = limited(9, "90 minutes");
        if let Body::Known(Known::AgentSignal(d)) = &mut theirs.body {
            d.agent = b.into();
        }
        dv.extend([sibling, theirs]);
        assert!(worn(&dv).is_empty(), "a sibling's limit is this login's");
        // `compacted` ends a `compacting` episode and no other one; Claude counts it once.
        let mut cl = log[..6].to_vec();
        cl.extend([compact(1, a), devin(2, "compacted")]);
        if let Body::Known(Known::AgentSignal(d)) = &mut cl[7].body {
            d.program = "claude".into();
        }
        let st = State::fold(&cl);
        assert_eq!(st.compactions[a].count, 1);
        assert!(!st.episodes.contains_key(a));
        cl.extend([limited(3, "90 minutes"), devin(4, "compacted")]);
        assert_eq!(
            State::fold(&cl).episodes[a].cause.kind(),
            StuckCause::RateLimit
        );
        // Finished work, or a retire under way, is not handed on.
        let mut st = State::fold(&log);
        st.tasks.insert(
            "t".into(),
            crate::state::task_for_test(
                "p",
                "T",
                crate::event::TaskState::Completed,
                Some(a.into()),
                t0,
            ),
        );
        assert!(
            worn_out(&st, &log, "h", "agent:h/s/", Utc::now()).is_empty(),
            "its task is done"
        );
        let mut retiring = log.clone();
        retiring.push(ev(
            4,
            c,
            Known::RetireRequested(crate::event::RetireRequested {
                agent: a.into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        ));
        assert!(worn(&retiring).is_empty(), "a retire under way");
        // A READY PR merged: delivered, never handed on (qaf457 a); an unmerged one is no bar.
        let mut ready = log.clone();
        ready.push(ev(
            4,
            a,
            Known::MsgSent(MsgSent {
                to: c.into(),
                kind: "READY".into(),
                reference: "o/r#12".into(),
                text: "t".into(),
                closes: vec![],
                group: None,
            }),
        ));
        assert_eq!(worn(&ready), [a], "READY, not merged");
        ready.push(ev(
            4,
            c,
            Known::MergeDone(crate::event::MergeDone {
                repo: "o/r".into(),
                pr: 12,
                sha: "s".into(),
                commit: None,
                skip_review: None,
            }),
        ));
        assert!(worn(&ready).is_empty(), "its PR merged");
        // No spawn record: nothing to hand over.
        let mut st = State::fold(&log);
        st.spawns.retain(|_, sp| sp.request.agent != a);
        assert!(
            worn_out(&st, &log, "h", "agent:h/s/", Utc::now()).is_empty(),
            "no spawn record"
        );
        // A replacement already requested (and not failed): the restart dedupe.
        let mut replaced = log.clone();
        let mut r = spawn("agent:h/s/a-2", "a-2");
        if let Body::Known(Known::SpawnRequested(q)) = &mut r.body {
            q.replaces = Some(a.into());
        }
        replaced.push(r);
        assert!(worn(&replaced).is_empty(), "a replacement is open");
        // A failed replacement is tried once per compaction, not once per pass.
        let mut failed = replaced.clone();
        let mut res = ev(
            4,
            "host:h",
            Known::SpawnResult(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/a-2".into(),
                ok: false,
                pane: None,
                worktree: None,
                error: Some("x".into()),
            }),
        );
        res.re = Some(failed.last().unwrap().id.clone());
        failed.push(res);
        assert!(worn(&failed).is_empty(), "failed since the last compaction");
        failed.push(compact(6, a));
        assert_eq!(worn(&failed), [a], "a later compaction retries");
        assert!(
            worn_out(&State::fold(&log), &log, "h", "agent:h/t/", Utc::now()).is_empty(),
            "another session's"
        );
        // Without --stuck-act its lead is asked, once per compaction.
        let st = State::fold(&log);
        let m = handoff_suggestion(&st, a, "no --stuck-act");
        assert_eq!(
            (m.to.as_str(), m.kind.as_str(), m.reference.as_str()),
            (c, "HANDOFF?", a)
        );
        assert!(m.text.contains("3 times"), "{}", m.text);
        log.push(ev(5, "host:h", Known::MsgSent(m)));
        assert!(worn(&log).is_empty(), "asked");
        log.push(compact(6, a));
        assert_eq!(worn(&log), [a], "asked again after a later compaction");
        // A new incarnation starts at zero.
        log.push(ev(
            7,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        ));
        log.push(up(a));
        assert!(!State::fold(&log).compactions.contains_key(a));
    }

    /// #460: after a login expiry, an agent stopped on its account gets one CONTINUE once a turn
    /// of the same login (same host, same program) ends after its stop; a turn from before the
    /// stop, another host's or another program's never resumes it.
    #[test]
    fn a_turn_of_the_same_login_after_the_stop_resumes_an_agent_stopped_on_its_account() {
        use crate::event::{Actor, ActorKind, AgentSignal, AgentUp, Envelope};
        let t0 = Utc::now() - Duration::minutes(30);
        let ev = |mins: i64, actor: (ActorKind, &str), body| {
            let mut e = Envelope::new(
                Actor {
                    kind: actor.0,
                    id: actor.1.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + Duration::minutes(mins);
            e
        };
        let up = |name: &str, host: &str| {
            ev(
                0,
                (ActorKind::Host, "host:h"),
                Known::AgentUp(AgentUp {
                    agent: format!("agent:{host}/s/{name}"),
                    host: host.into(),
                    kind: Some("claude".into()),
                    state: AgentState::Done,
                    pane: None,
                }),
            )
        };
        let sig = |mins, agent: &str, program: &str, signal: &str| {
            ev(
                mins,
                (ActorKind::Agent, agent),
                Known::AgentSignal(AgentSignal {
                    agent: agent.into(),
                    program: program.into(),
                    signal: signal.into(),
                    detail: None,
                }),
            )
        };
        let (a, c) = ("agent:h/s/a", "agent:h/s/c");
        let role = |agent: &str, level, lead: Option<&str>| {
            ev(
                0,
                (ActorKind::Agent, c),
                Known::AgentRole(crate::event::AgentRole {
                    model_role: None,
                    agent: agent.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
        };
        let mut log = vec![
            up("a", "h"),
            up("c", "h"),
            up("x", "k"),
            role(c, crate::event::Level::RootCoordinator, None),
            role(a, crate::event::Level::Implementer, Some(c)),
        ];
        log.push(sig(1, c, "claude", "turn_end")); // before the stop
        log.push(sig(2, a, "claude", "account"));
        // Claude's idle_prompt a minute later keeps the stop.
        log.push(sig(3, a, "claude", "idle"));
        log.push(sig(3, "agent:k/s/x", "claude", "turn_end")); // another host's login
        log.push(sig(4, c, "codex", "turn_end")); // another program's
        let resumes =
            |log: &[Event]| account_resumes(&State::fold(log), log, "h", "agent:h/s/", true);
        assert!(resumes(&log).is_empty(), "nothing proves this login fixed");
        log.push(sig(5, c, "claude", "turn_end"));
        let got = resumes(&log);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!((got[0].to.as_str(), got[0].kind.as_str()), (a, "CONTINUE"));
        assert_eq!(got[0].reference, "account");
        log.push(ev(
            6,
            (ActorKind::Host, "host:h"),
            Known::MsgSent(got[0].clone()),
        ));
        assert!(resumes(&log).is_empty(), "already sent");
        // The CONTINUE fails: a stops again. The turn at minute 5 does not resume that stop.
        log.push(sig(7, a, "claude", "account"));
        assert!(resumes(&log).is_empty(), "a turn from before the new stop");
        // Nor does a later turn of its login: a has not ended a turn of its own since its last
        // resume, so its login may be broken for it alone. No loop.
        log.push(sig(8, c, "claude", "turn_end"));
        assert!(resumes(&log).is_empty(), "one resume until a ends a turn");
        // a works again and ends a turn; a later outage is resumed again. Without --stuck-act
        // the lead is told instead, once; another session's agents are not this process's.
        log.push(sig(9, a, "claude", "prompt"));
        log.push(sig(10, a, "claude", "turn_end"));
        log.push(sig(11, a, "claude", "account"));
        log.push(sig(12, c, "claude", "turn_end"));
        let st = State::fold(&log);
        let told = account_resumes(&st, &log, "h", "agent:h/s/", false);
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!((told[0].to.as_str(), told[0].kind.as_str()), (c, "RESUME"));
        assert_eq!(told[0].reference, a);
        log.push(ev(
            13,
            (ActorKind::Host, "host:h"),
            Known::MsgSent(told[0].clone()),
        ));
        assert!(account_resumes(&State::fold(&log), &log, "h", "agent:h/s/", false).is_empty());
        assert!(account_resumes(&st, &[], "h", "agent:h/t/", true).is_empty());
    }

    fn utc(h: u32, m: u32) -> DateTime<Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 12, 3)
            .unwrap()
            .and_hms_opt(h, m, 0)
            .unwrap()
            .and_utc()
    }

    #[test]
    fn a_recorded_limit_lifts_at_its_reset() {
        let sig = |signal: &str, detail: Option<&str>| {
            crate::state::signalled(signal, detail, "codex", utc(17, 0))
                .unwrap()
                .program
                .unwrap()
        };
        let quota = sig(
            "quota",
            Some("usage limit resets in 60 minutes (at 18:00 UTC)"),
        );
        assert_eq!(recorded_reset(&quota), utc(18, 0));
        assert_eq!(
            recorded_reset(&sig("quota", Some("usage limit reached"))),
            utc(17, 30)
        );
        assert_eq!(recorded_reset(&sig("rate_limit", None)), utc(17, 5));
    }

    fn agent(state: AgentState, worked: bool) -> Agent {
        let now = Utc::now();
        Agent {
            life: String::new(),
            host: "h".into(),
            kind: Some("devin".into()),
            pane: None,
            state,
            since: now,
            worked: worked.then_some(now),
            finished: None,
            session: String::new(),
            usage: None,
        }
    }

    fn kind(c: Option<Cause>) -> Option<StuckCause> {
        c.map(|c| c.kind)
    }

    #[test]
    fn retry_in_reads_compound_durations() {
        assert_eq!(
            retry_in("RESOURCE_EXHAUSTED: Individual quota reached. Resets in 4h2m29s."),
            Some(Duration::hours(4) + Duration::minutes(2) + Duration::seconds(29))
        );
        assert_eq!(
            retry_in("rate limit, retry after 30s"),
            Some(Duration::seconds(30))
        );
        assert_eq!(
            retry_in("quota resets in ~45 minutes"),
            Some(Duration::minutes(45))
        );
        assert_eq!(retry_in("git reset in 3 steps"), None);
    }

    fn cause(k: StuckCause, until: Option<DateTime<Utc>>) -> Cause {
        Cause {
            kind: k,
            detail: "d".into(),
            until,
        }
    }

    fn near_q(now: DateTime<Utc>) -> Cause {
        cause(StuckCause::Quota, Some(now + Duration::minutes(10)))
    }

    fn state_with_lead() -> State {
        let mut s = State::default();
        for (id, level, lead) in [
            ("agent:h/s/a", Level::Implementer, Some("agent:h/s/lead")),
            ("agent:h/s/lead", Level::DomainLead, Some("agent:h/s/root")),
            ("agent:h/s/root", Level::RootCoordinator, None),
        ] {
            s.roles.insert(
                id.into(),
                crate::state::Role {
                    model_role: None,
                    level,
                    lead: lead.map(Into::into),
                    domain: None,
                    by: "agent:h/s/x".into(),
                    since: Utc::now(),
                },
            );
        }
        s
    }

    /// The host's record never replaces what the program said: once the hold ends, the
    /// signalled cause is back.
    #[test]
    fn a_held_record_does_not_swallow_the_programs_signal() {
        let now = Utc::now();
        let a = agent(AgentState::Idle, true);
        let id = "agent:h/s/a";
        let mut s = State::default();
        let mut stop =
            crate::state::signalled("error", Some("boom"), "claude", now + Duration::hours(1))
                .unwrap();
        stop.cause = crate::state::EpisodeCause::Held;
        stop.detail = "held".into();
        stop.recorded = true;
        s.episodes.insert(id.into(), stop);
        let c = signal_cause(&s, id, &a, now).expect("the signal stands");
        assert_eq!(c.kind, StuckCause::Error);
        assert!(c.detail.contains("boom"), "{}", c.detail);
    }

    /// Giving up on a failed tell does not give up the `continue` that was never tried.
    #[test]
    fn a_twice_failed_rate_limit_tell_still_continues() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let c = |now| Ctx {
            s: &s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: None,
        };
        let rl = cause(StuckCause::RateLimit, Some(now + Duration::minutes(5)));
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::RateLimit);
        for _ in 0..2 {
            let act = step(&c(now), &rl, ep).expect("tell");
            ep.resolve(&act, false);
        }
        let notice = step(&c(now), &rl, ep).expect("notice");
        assert!(
            matches!(&notice, Act::Tell { kind, .. } if kind == "RATE_LIMIT_FAILED"),
            "{notice:?}"
        );
        ep.resolve(&notice, true);
        let later = now + Duration::minutes(6);
        assert!(matches!(step(&c(later), &rl, ep), Some(Act::Continue)));
    }

    /// `step`, with the act landing — what `check` does when the write succeeds.
    fn go(c: &Ctx, cause: &Cause, ep: &mut Episode) -> Option<Act> {
        let act = step(c, cause, ep);
        if let Some(act) = &act {
            ep.resolve(act, true);
        }
        act
    }

    /// A failed act is retried once, then the lead hears of the failure once.
    #[test]
    fn a_failed_act_is_retried_once_and_then_told() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let c = Ctx {
            s: &s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: Some("haiku"),
        };
        let far = cause(StuckCause::Quota, Some(now + Duration::hours(2)));
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Quota);
        for _ in 0..2 {
            let act = step(&c, &far, ep).expect("handoff");
            assert!(matches!(act, Act::Handoff { .. }), "{act:?}");
            assert!(step(&c, &far, ep).is_none(), "in flight");
            ep.resolve(&act, false);
        }
        let act = step(&c, &far, ep).expect("the failure is told");
        assert!(matches!(&act, Act::Tell { text, .. } if text.contains("failed twice")));
        ep.resolve(&act, true);
        assert!(step(&c, &far, ep).is_none());
        // Another incarnation of the same agent is another episode.
        let mut next = a.clone();
        next.session = "up2".into();
        let ep = ep.for_cause(&next, a.since, StuckCause::Quota);
        assert!(step(&c, &far, ep).is_some());
    }

    /// Nobody to tell: the act stays owed instead of counting as done.
    #[test]
    fn an_act_with_nobody_to_tell_stays_owed() {
        let now = Utc::now();
        let a = agent(AgentState::Idle, true);
        let alone = State::default();
        let led = state_with_lead();
        let q = cause(StuckCause::Question, None);
        let ctx = |s| Ctx {
            s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: None,
        };
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Question);
        assert!(step(&ctx(&alone), &q, ep).is_none());
        assert!(matches!(step(&ctx(&led), &q, ep), Some(Act::Tell { .. })));
    }

    #[test]
    fn the_policy_acts_once_per_episode_per_cause() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let id = "agent:h/s/a";
        let ctx = |hint: &'static str, now, handoff: Option<&'static str>| Ctx {
            s: &s,
            id,
            a: &a,
            hint,
            now,
            handoff,
        };
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Quota);
        // far-out quota with an on_quota target that has quota → handoff
        let far = cause(StuckCause::Quota, Some(now + Duration::hours(2)));
        assert!(matches!(
            go(&ctx("", now, Some("haiku")), &far, ep),
            Some(Act::Handoff { .. })
        ));
        // a second pass in the same episode does nothing
        assert!(go(&ctx("", now, Some("haiku")), &far, ep).is_none());
        // no vetted target → tell the lead, never hand off
        let mut ep2 = Episode::default();
        let ep2 = ep2.for_cause(&a, a.since, StuckCause::Quota);
        match go(&ctx("", now, None), &far, ep2) {
            Some(Act::Tell { to, kind, text }) => {
                assert_eq!((to.as_str(), kind.as_str()), ("agent:h/s/lead", "QUOTA"));
                assert!(text.contains("out of quota until"), "{text}");
            }
            x => panic!("{x:?} is no tell"),
        }
        // an unknown reset is not "far" — a tell even with a vetted target
        let mut ep2c = Episode::default();
        let ep2c = ep2c.for_cause(&a, a.since, StuckCause::Quota);
        match go(
            &ctx("", now, Some("haiku")),
            &cause(StuckCause::Quota, None),
            ep2c,
        ) {
            Some(Act::Tell { text, .. }) => {
                assert!(text.contains("an unknown time"), "{text}")
            }
            x => panic!("{x:?} is no tell"),
        }
        // a near reset → tell, even with a vetted target
        let mut ep2b = Episode::default();
        let ep2b = ep2b.for_cause(&a, a.since, StuckCause::Quota);
        assert!(matches!(
            go(&ctx("", now, Some("haiku")), &near_q(now), ep2b),
            Some(Act::Tell { .. })
        ));
        // quota near: one tell, no continue ever
        let mut ep3 = Episode::default();
        let ep3 = ep3.for_cause(&a, a.since, StuckCause::Quota);
        let near = cause(StuckCause::Quota, Some(now + Duration::minutes(10)));
        assert!(matches!(
            go(&ctx("", now, None), &near, ep3),
            Some(Act::Tell { .. })
        ));
        let past = now + Duration::minutes(11);
        assert!(go(&ctx("", past, None), &near, ep3).is_none());
        // rate limit: one tell naming the reset before until, continue once after
        let mut ep4 = Episode::default();
        let ep4 = ep4.for_cause(&a, a.since, StuckCause::RateLimit);
        let rl = cause(StuckCause::RateLimit, Some(now + Duration::minutes(5)));
        match go(&ctx("", now, None), &rl, ep4) {
            Some(Act::Tell { kind, text, .. }) => {
                assert_eq!(kind, "RATE_LIMIT");
                assert!(text.contains("rate limited until"), "{text}");
            }
            _ => panic!("no tell before the reset"),
        }
        assert!(go(&ctx("", now, None), &rl, ep4).is_none());
        let later = now + Duration::minutes(6);
        assert!(matches!(
            go(&ctx("", later, None), &rl, ep4),
            Some(Act::Continue)
        ));
        assert!(go(&ctx("", later, None), &rl, ep4).is_none());
        // an unknown rate-limit wait defaults to 5 min — the caller sets `until`
        // error, question, context_full, account, unsent: one tell each, never a keystroke,
        // never a handoff — even with a target on the context
        for k in [
            StuckCause::Error,
            StuckCause::Question,
            StuckCause::ContextFull,
            StuckCause::Account,
            StuckCause::Unsent,
        ] {
            let mut e = Episode::default();
            let e = e.for_cause(&a, a.since, k);
            match go(&ctx("", now, Some("haiku")), &cause(k, None), e) {
                Some(Act::Tell { kind, .. }) => assert_eq!(kind, k.name().to_uppercase()),
                x => panic!("{k:?}: {x:?} is no tell"),
            }
            assert!(go(&ctx("", now, Some("haiku")), &cause(k, None), e).is_none());
        }
        // the tell carries the screen hint when it differs
        let mut e = Episode::default();
        let e = e.for_cause(&a, a.since, StuckCause::Question);
        match go(
            &ctx(" · screen hints a quota line", now, None),
            &cause(StuckCause::Question, None),
            e,
        ) {
            Some(Act::Tell { text, .. }) => assert!(text.contains("screen hints"), "{text}"),
            x => panic!("{x:?} is no tell"),
        }
        // permission/waiting/unknown never act — the stalled/hung push covers them
        for k in [
            StuckCause::Permission,
            StuckCause::Waiting,
            StuckCause::Unknown,
        ] {
            let mut e = Episode::default();
            let e = e.for_cause(&a, a.since, k);
            assert!(go(&ctx("", now, None), &cause(k, None), e).is_none());
        }
    }

    #[test]
    fn held_and_resource_beat_the_screen_and_the_resource_wait_can_be_overdue() {
        let now = Utc::now();
        let mut s = state_with_lead();
        let id = "agent:h/s/a";
        let a = agent(AgentState::Idle, true);
        // a held task: the cause is held whatever the screen says
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test("p", "t", TaskState::Working, Some(id.into()), now),
        );
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("task:p/1".into()),
                what: "ships with the next release".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "agent:h/s/x".into(),
                since: now,
            },
        );
        let detected = Some(Cause::simple(StuckCause::Error, "e"));
        assert_eq!(cause_of(&s, id, &a, detected).kind, StuckCause::Held);
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Held);
        let hc = cause(StuckCause::Held, None);
        assert!(
            go(
                &Ctx {
                    s: &s,
                    id,
                    a: &a,
                    hint: "",
                    now,
                    handoff: None
                },
                &hc,
                ep
            )
            .is_none()
        );
        // a resource wait: cause resource; the tell fires only when overdue
        let mut s2 = state_with_lead();
        s2.worktrees.insert(
            "h:/w/a".into(),
            crate::state::Worktree {
                state: crate::event::WorktreeState {
                    host: "h".into(),
                    path: "/w/a".into(),
                    repo: "/r".into(),
                    branch: None,
                    head: "x".into(),
                    unpushed: 0,
                    dirty: 0,
                    files: vec![],
                    last_commit: now,
                    in_main: false,
                    fleet_managed: false,
                    dirty_submodules: 0,
                },
                since: now,
                orphaned: None,
            },
        );
        s2.resources.insert(
            "h:sim".into(),
            crate::state::Resource {
                host: "h".into(),
                resource: "sim".into(),
                holder: Some(crate::state::Hold {
                    pid: 1,
                    cwd: Some("/w/other".into()),
                    scope: Some("e2e, ~21m".into()),
                    since: now - Duration::minutes(30),
                }),
                waiting: vec![crate::state::Hold {
                    pid: 2,
                    cwd: Some("/w/a".into()),
                    scope: None,
                    since: now - Duration::minutes(10),
                }],
            },
        );
        let mut aq = agent(AgentState::Working, true);
        aq.usage = Some(crate::state::Usage {
            rss_kb: None,
            cpu_pct: Some(0),
            procs: None,
            cwd: Some("/w/a".into()),
            ts: now,
        });
        let c = cause_of(&s2, id, &aq, None);
        assert_eq!(c.kind, StuckCause::Resource);
        assert!(c.detail.contains("waiting for sim"), "{}", c.detail);
        let mut ep2 = Episode::default();
        let ep2 = ep2.for_cause(&aq, aq.since, StuckCause::Resource);
        let rc = cause(StuckCause::Resource, None);
        // 10 min in behind a ~21m ETA: not overdue
        assert!(
            go(
                &Ctx {
                    s: &s2,
                    id,
                    a: &aq,
                    hint: "",
                    now,
                    handoff: None
                },
                &rc,
                ep2
            )
            .is_none()
        );
        // past 2× the ETA: one tell to the lead
        let later = now + Duration::minutes(40);
        let x = go(
            &Ctx {
                s: &s2,
                id,
                a: &aq,
                hint: "",
                now: later,
                handoff: None,
            },
            &rc,
            ep2,
        );
        assert!(matches!(x, Some(Act::Tell { .. })), "{x:?}");
        assert!(
            go(
                &Ctx {
                    s: &s2,
                    id,
                    a: &aq,
                    hint: "",
                    now: later,
                    handoff: None
                },
                &rc,
                ep2
            )
            .is_none()
        );
    }

    #[test]
    fn a_signal_acts_only_in_its_own_turn() {
        let now = Utc::now();
        let mut s = state_with_lead();
        let id = "agent:h/s/a";
        let sig = |s: &mut State, since: DateTime<Utc>| {
            s.episodes.insert(
                id.into(),
                crate::state::signalled("rate_limit", None, "claude", since).unwrap(),
            );
        };
        // The agent worked AFTER the signal arrived — a replayed event, not this turn's.
        let mut a = agent(AgentState::Idle, false);
        a.kind = Some("claude".into());
        a.worked = Some(now - Duration::minutes(5));
        a.since = now - Duration::minutes(2);
        sig(&mut s, now - Duration::minutes(10));
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(
            cause_of(&s, id, &a, None).kind,
            StuckCause::Waiting,
            "a stale rate_limit is no cause, and no continue"
        );
        // A signal at or after the last working stretch still names the cause.
        sig(&mut s, now - Duration::minutes(4));
        assert_eq!(
            kind(signal_cause(&s, id, &a, now)),
            Some(StuckCause::RateLimit)
        );
    }

    #[test]
    fn devins_quota_cause_needs_the_episode_to_start_inside_the_outage() {
        let now = Utc::now();
        let id = "agent:h/s/a";
        let t_out = now - Duration::minutes(30);
        let mut s = state_with_lead();
        s.quotas.insert(
            "h:devin".into(),
            Quota {
                windows: vec![],
                plan: None,
                exhausted: true,
                read_at: now,
                ts: t_out,
                exhausted_since: Some(t_out),
            },
        );
        // Idle since BEFORE the account ran out: just idle — waiting, not quota.
        let mut a = agent(AgentState::Idle, true);
        a.since = t_out - Duration::minutes(10);
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(cause_of(&s, id, &a, None).kind, StuckCause::Waiting);
        // Idle since after the outage began: the quota cause.
        a.since = t_out + Duration::minutes(5);
        assert_eq!(kind(signal_cause(&s, id, &a, now)), Some(StuckCause::Quota));
        // But a finished task is never a quota handoff — the work is done.
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test(
                "p",
                "t",
                TaskState::Completed,
                Some(id.into()),
                t_out + Duration::minutes(5),
            ),
        );
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(cause_of(&s, id, &a, None).kind, StuckCause::Waiting);
    }

    impl std::fmt::Debug for Act {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Continue => write!(f, "Continue"),
                Self::Tell { kind, .. } => write!(f, "Tell({kind})"),
                Self::Handoff { to, .. } => write!(f, "Handoff({to})"),
            }
        }
    }
}
