//! An agent incarnation's replacement as one explicit state (#640).
//!
//! The state lives on the spawn record of the agent being replaced, keyed by that spawn's
//! request id, so a later incarnation of the same agent id starts at `None`. `next` is the one
//! transition table: pure, no I/O, no clock. Writers ask it before requesting a replacement,
//! and the fold asks it again so a refused or late event changes nothing.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Who initiated the handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum Why {
    /// The agent's program is out of quota far enough out that the work moves profiles.
    Quota,
    /// The agent is worn out by context compactions and continues in a fresh session.
    Worn,
    /// `agent-fleet handoff` asked for it.
    Manual,
}

/// Where replacing this spawn's agent stands.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Handoff {
    /// No replacement is open or decided.
    #[default]
    None,
    /// The replacement is the `spawn.requested` whose id is `spawn`.
    Requested {
        spawn: String,
        to: String,
        why: Why,
        at: DateTime<Utc>,
    },
    /// The replacement spawn succeeded. `by` is its agent id; `old_closed` turns true when the
    /// replaced incarnation's own pane is down.
    Replaced { by: String, old_closed: bool },
    /// The replacement spawn failed or expired.
    Failed {
        spawn: String,
        why: String,
        at: DateTime<Utc>,
    },
    /// The lead was asked to hand the agent off (`HANDOFF?`). `at` lets a newer compaction's
    /// ask refresh the state while an older one is refused.
    Suggested { at: DateTime<Utc> },
}

/// One fact offered to the table. Ids are event ids: `spawn` is the replacement request's id,
/// never the replaced agent's name.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    Request {
        spawn: String,
        to: String,
        why: Why,
        at: DateTime<Utc>,
    },
    Result {
        spawn: String,
        agent: String,
        ok: bool,
        error: Option<String>,
        at: DateTime<Utc>,
    },
    OldClosed,
    Suggest {
        at: DateTime<Utc>,
    },
}

impl Handoff {
    /// The default is left off the wire, so an untouched record serializes as it did before.
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }
}

/// The transition table. A pair it does not list is refused (`None`) and the state stays.
pub fn next(state: &Handoff, input: &Input) -> Option<Handoff> {
    use Handoff as H;
    use Input as I;
    match (state, input) {
        (H::None | H::Failed { .. }, I::Request { spawn, to, why, at }) => Some(H::Requested {
            spawn: spawn.clone(),
            to: to.clone(),
            why: *why,
            at: *at,
        }),
        // A suggestion is the lead's decision point: only a person asking (the CLI) turns it
        // into a request. The automatic initiators must not quietly overrule it.
        (
            H::Suggested { .. },
            I::Request {
                spawn,
                to,
                why: Why::Manual,
                at,
            },
        ) => Some(H::Requested {
            spawn: spawn.clone(),
            to: to.clone(),
            why: Why::Manual,
            at: *at,
        }),
        (
            H::Requested { spawn: open, .. },
            I::Result {
                spawn,
                agent,
                ok: true,
                ..
            },
        ) if spawn == open => Some(H::Replaced {
            by: agent.clone(),
            old_closed: false,
        }),
        (
            H::Requested { spawn: open, .. },
            I::Result {
                spawn,
                ok: false,
                error,
                at,
                ..
            },
        ) if spawn == open => Some(H::Failed {
            spawn: spawn.clone(),
            why: error.clone().unwrap_or_else(|| "spawn failed".into()),
            at: *at,
        }),
        (
            H::Replaced {
                by,
                old_closed: false,
            },
            I::OldClosed,
        ) => Some(H::Replaced {
            by: by.clone(),
            old_closed: true,
        }),
        // The spawn machine lets one attempt's failure be corrected to up: the replacement
        // exists. Another attempt's result is refused.
        (
            H::Failed { spawn: failed, .. },
            I::Result {
                spawn,
                agent,
                ok: true,
                ..
            },
        ) if spawn == failed => Some(H::Replaced {
            by: agent.clone(),
            old_closed: false,
        }),
        // A direct suggestion (stuck actions off) starts from None; one after a failed
        // automatic handoff starts from Failed. A newer ask refreshes Suggested, so a later
        // compaction is visible while a late older ask is refused.
        (H::None | H::Failed { .. }, I::Suggest { at }) => Some(H::Suggested { at: *at }),
        (H::Suggested { at: since }, I::Suggest { at }) if at > since => {
            Some(H::Suggested { at: *at })
        }
        _ => None,
    }
}

/// Whether `why` may request this incarnation's replacement now: the table asked with a
/// placeholder request id (the guard does not inspect it).
pub fn may_request(state: &Handoff, why: Why) -> bool {
    next(
        state,
        &Input::Request {
            spawn: String::new(),
            to: String::new(),
            why,
            at: Utc::now(),
        },
    )
    .is_some()
}

/// Whether this state names `spawn` as the open replacement request.
pub fn requests(state: &Handoff, spawn: &str) -> bool {
    matches!(state, Handoff::Requested { spawn: open, .. } if open == spawn)
}

#[cfg(test)]
mod tests {
    use super::{Handoff, Input, Why, next};
    use chrono::{Duration, Utc};

    fn at() -> chrono::DateTime<Utc> {
        Utc::now()
    }

    fn request(spawn: &str, why: Why) -> Input {
        Input::Request {
            spawn: spawn.into(),
            to: "cl".into(),
            why,
            at: at(),
        }
    }

    #[test]
    fn the_table_lists_every_legal_move_and_refuses_the_rest() {
        let t = at();
        let states = [
            Handoff::None,
            Handoff::Requested {
                spawn: "sp1".into(),
                to: "cl".into(),
                why: Why::Quota,
                at: t,
            },
            Handoff::Replaced {
                by: "agent:h/s/n".into(),
                old_closed: false,
            },
            Handoff::Replaced {
                by: "agent:h/s/n".into(),
                old_closed: true,
            },
            Handoff::Failed {
                spawn: "sp1".into(),
                why: "x".into(),
                at: t,
            },
            Handoff::Suggested { at: t },
        ];
        let inputs = [
            request("sp1", Why::Quota),
            request("sp1", Why::Manual),
            Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/n".into(),
                ok: true,
                error: None,
                at: t,
            },
            Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/n".into(),
                ok: false,
                error: Some("x".into()),
                at: t,
            },
            Input::OldClosed,
            Input::Suggest { at: t },
        ];
        let legal = [
            (0, 0),
            (0, 1),
            (4, 0),
            (4, 1),
            (4, 2),
            (5, 1),
            (1, 2),
            (1, 3),
            (2, 4),
            (0, 5),
            (4, 5),
        ];
        for (si, s) in states.iter().enumerate() {
            for (ii, i) in inputs.iter().enumerate() {
                // The manual retry from Suggested is input 0 only when its why is Manual;
                // input 0 here is Quota, so the legal list needs no special case.
                assert_eq!(
                    next(s, i).is_some(),
                    legal.contains(&(si, ii)),
                    "state {si} input {ii}"
                );
            }
        }
    }

    #[test]
    fn a_second_request_while_one_is_open_or_done_is_refused() {
        let first = next(&Handoff::None, &request("sp1", Why::Worn)).unwrap();
        assert!(next(&first, &request("sp2", Why::Quota)).is_none());
        let done = next(
            &first,
            &Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/new".into(),
                ok: true,
                error: None,
                at: at(),
            },
        )
        .unwrap();
        assert!(next(&done, &request("sp2", Why::Manual)).is_none());
    }

    #[test]
    fn a_result_for_another_spawn_is_refused() {
        let open = next(&Handoff::None, &request("sp1", Why::Quota)).unwrap();
        for ok in [true, false] {
            assert!(
                next(
                    &open,
                    &Input::Result {
                        spawn: "sp2".into(),
                        agent: "agent:h/s/new".into(),
                        ok,
                        error: None,
                        at: at(),
                    },
                )
                .is_none()
            );
        }
    }

    #[test]
    fn a_failed_handoff_accepts_a_retry_but_a_suggested_one_only_a_manual_one() {
        let open = next(&Handoff::None, &request("sp1", Why::Worn)).unwrap();
        let failed = next(
            &open,
            &Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/new".into(),
                ok: false,
                error: Some("expired".into()),
                at: at(),
            },
        )
        .unwrap();
        assert!(next(&failed, &request("sp2", Why::Quota)).is_some());

        let suggested = next(&failed, &Input::Suggest { at: at() }).unwrap();
        assert!(next(&suggested, &request("sp2", Why::Quota)).is_none());
        assert!(next(&suggested, &request("sp2", Why::Manual)).is_some());
    }

    #[test]
    fn an_older_suggestion_does_not_refresh_a_newer_one() {
        let now = at();
        let newer = next(&Handoff::None, &Input::Suggest { at: now }).unwrap();
        assert!(
            next(
                &newer,
                &Input::Suggest {
                    at: now - Duration::minutes(1)
                }
            )
            .is_none()
        );
        assert!(
            next(
                &newer,
                &Input::Suggest {
                    at: now + Duration::minutes(1)
                }
            )
            .is_some()
        );
    }
}
