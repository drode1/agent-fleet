//! One retire request, from `retire.requested` to its one answer (#507).
//!
//! `Requested -> Closed{outcome}`. The one move out of `Closed`: `expired` to a removal, once,
//! because another host session can say `expired` while the owner is still running the retire.
//! The request pins the agent's
//! life at the moment it was asked: an answer for a request whose agent has begun a newer life
//! still closes the request, but touches nothing of the new one.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::event::{RetireOutcome, RetireRequested, RetireResult};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    /// `life`: `Agent::life` of the agent when it was asked; `None` when it was not up.
    Requested {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        life: Option<String>,
        /// A newer life of the agent came up since. It stays true once that one is down.
        #[serde(default)]
        superseded: bool,
    },
    Closed {
        outcome: RetireOutcome,
        text: String,
        /// The answer was about a life since replaced: it retired nobody who is there now.
        #[serde(default)]
        superseded: bool,
    },
}

impl Default for Phase {
    fn default() -> Self {
        Phase::Requested {
            life: None,
            superseded: false,
        }
    }
}

/// A `retire.requested` and what became of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Retire {
    pub request: RetireRequested,
    /// Who asked (the request's actor id).
    pub by: String,
    pub project: String,
    /// The request's `ts`.
    pub since: DateTime<Utc>,
    /// Absent from an older hub's state: the whole state must still parse.
    #[serde(default)]
    phase: Phase,
}

impl Retire {
    pub fn requested(
        request: RetireRequested,
        by: String,
        project: String,
        since: DateTime<Utc>,
        life: Option<String>,
    ) -> Self {
        let phase = Phase::Requested {
            life,
            superseded: false,
        };
        Self {
            request,
            by,
            project,
            since,
            phase,
        }
    }

    #[cfg(test)]
    pub fn answered(mut self, outcome: RetireOutcome) -> Self {
        let (actor, agent) = (
            format!("host:{}", self.request.host),
            self.request.agent.clone(),
        );
        assert!(self.answer(
            &actor,
            &RetireResult::new(agent, outcome, String::new()),
            false
        ));
        self
    }

    /// Whether an answer can still move it.
    pub fn answerable(&self) -> bool {
        matches!(
            self.phase,
            Phase::Requested { .. }
                | Phase::Closed {
                    outcome: RetireOutcome::Expired,
                    ..
                }
        )
    }

    pub fn open(&self) -> bool {
        matches!(self.phase, Phase::Requested { .. })
    }

    /// The answer, once there is one.
    pub fn closed(&self) -> Option<(RetireOutcome, &str)> {
        match &self.phase {
            Phase::Requested { .. } => None,
            Phase::Closed { outcome, text, .. } => Some((*outcome, text)),
        }
    }

    /// The agent is retired: its pane and tree are gone, and no newer life replaced it.
    pub fn removed(&self) -> bool {
        matches!(&self.phase, Phase::Closed { outcome, superseded: false, .. } if outcome.removed())
    }

    /// Whether `life`, the agent's life now, or one seen since the ask, is a later one than the
    /// request was asked of.
    pub fn newer_life(&self, life: Option<&str>) -> bool {
        match &self.phase {
            Phase::Requested {
                life: asked,
                superseded,
            } => *superseded || life.is_some() && life != asked.as_deref(),
            Phase::Closed { .. } => false,
        }
    }

    /// The agent began `life`. An open request asked of another one is superseded.
    pub fn began(&mut self, life: &str) {
        match &mut self.phase {
            Phase::Requested {
                life: asked,
                superseded,
            } => *superseded |= asked.as_deref() != Some(life),
            // A removal may still replace `expired`; it was not about this life.
            Phase::Closed {
                outcome: RetireOutcome::Expired,
                superseded,
                ..
            } => *superseded = true,
            Phase::Closed { .. } => {}
        }
    }

    /// The only move: the host the request names answers it about its agent, once; a removal
    /// also replaces `expired`. False when refused; nothing changes then.
    pub fn answer(&mut self, actor: &str, r: &RetireResult, respawned: bool) -> bool {
        let superseded = match self.phase {
            Phase::Requested { superseded, .. } => superseded,
            Phase::Closed {
                outcome: RetireOutcome::Expired,
                superseded,
                ..
            } if r.outcome().removed() => superseded,
            Phase::Closed { .. } => return false,
        };
        if actor != format!("host:{}", self.request.host) || r.agent != self.request.agent {
            return false;
        }
        // An older host has no `outcome`, and answers a `keep` with `ok`.
        let keep = r.outcome.is_none() && r.ok && self.request.decide.as_deref() == Some("keep");
        self.phase = Phase::Closed {
            outcome: if keep {
                RetireOutcome::Kept
            } else {
                r.outcome()
            },
            text: r.text.clone(),
            superseded: superseded || respawned,
        };
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [RetireOutcome; 6] = [
        RetireOutcome::Retired,
        RetireOutcome::Stashed,
        RetireOutcome::Kept,
        RetireOutcome::Gone,
        RetireOutcome::Refused,
        RetireOutcome::Expired,
    ];

    fn asked() -> Retire {
        Retire::requested(
            RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "agent:h/s/lead".into(),
            "p".into(),
            Utc::now(),
            Some("up-1".into()),
        )
    }

    fn result(agent: &str, o: RetireOutcome) -> RetireResult {
        RetireResult::new(agent.into(), o, "t".into())
    }

    #[test]
    fn a_request_is_answered_once_and_only_retired_stashed_and_gone_remove() {
        for first in ALL {
            let mut r = asked();
            assert!(r.answer("host:h", &result("agent:h/s/a", first), false));
            assert_eq!(r.closed(), Some((first, "t")));
            use RetireOutcome::*;
            assert_eq!(r.removed(), matches!(first, Retired | Stashed | Gone));
            // `expired` alone gives way to a removal: see below.
            for second in ALL {
                if first == Expired && second.removed() {
                    continue;
                }
                assert!(!r.answer("host:h", &result("agent:h/s/a", second), false));
                assert_eq!(r.closed(), Some((first, "t")));
            }
        }
    }

    #[test]
    fn a_retire_that_ran_while_another_session_said_expired_still_counts() {
        use RetireOutcome::*;
        let ran = result("agent:h/s/a", Retired);
        let mut r = asked().answered(Expired);
        assert!(r.answer("host:h", &ran, false));
        assert!(r.removed());
        assert!(!r.answer("host:h", &ran, false), "once");
        // A life begun between the two answers is still spared.
        let mut r = asked().answered(Expired);
        r.began("up-2");
        assert!(r.answer("host:h", &ran, false));
        assert!(!r.removed());
    }

    #[test]
    fn another_host_or_agent_cannot_answer() {
        let mut r = asked();
        let ok = result("agent:h/s/a", RetireOutcome::Retired);
        assert!(!r.answer("host:other", &ok, false));
        assert!(!r.answer(
            "host:h",
            &result("agent:h/s/b", RetireOutcome::Retired),
            false
        ));
        assert!(r.open());
    }

    #[test]
    fn an_older_hosts_ok_for_a_keep_is_not_a_retire() {
        let mut r = asked();
        r.request.decide = Some("keep".into());
        let mut old = result("agent:h/s/a", RetireOutcome::Retired);
        old.outcome = None;
        assert!(r.answer("host:h", &old, false));
        assert!(!r.removed());
    }

    #[test]
    fn only_another_life_is_newer() {
        let r = asked();
        assert!(r.newer_life(Some("up-2")));
        assert!(!r.newer_life(Some("up-1")));
        assert!(!r.newer_life(None));
    }
}
