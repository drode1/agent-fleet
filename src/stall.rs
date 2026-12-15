//! Explicit state machines for the stall push/escalation ladder and the never-started
//! lifecycle, folded per up agent and guarded by its `agent.up` session (#659).
//!
//! - `Ladder`: `None -> Classified -> Pushed -> Escalated`, back to `None` (retaining a floor
//!   timestamp so a late `agent.stuck` cannot resurrect an ended episode) on clear, work, or
//!   state change, and dropped on `agent.down` or a new incarnation. `next_ladder` is the only
//!   transition table.
//! - `NeverStarted`: `Waiting -> QuotaTold | RequesterTold | LeadTold -> Reported`, or terminal
//!   `Started` once the agent reaches `Working`. `next_never_started` is the only transition
//!   table.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::event::StuckCause;

/// Whether an event naming `got` matches the standing `cur` session: an older writer that
/// names none matches; a wrong session is refused.
fn same_session(cur: &str, got: Option<&str>) -> bool {
    got.is_none_or(|s| s == cur)
}

// ---------- stall push / escalation ladder ----------

/// One up agent's stall push/escalation ladder for its current episode.
///
/// Absent from `State.stalls` is `Ladder::None { session: "", floor: None }`. When an episode
/// ends by clear or state change, `Ladder::None` retains `floor` so a late `agent.stuck` from
/// before that reset is refused. Every writer goes through `next_ladder`, which refuses
/// unlisted moves, events of an older session, stale-timestamp events from an older episode
/// in the same session, a second push in one episode, a second escalation to a lead already
/// told in this episode, and a late delivery of an older episode's message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum Ladder {
    None {
        #[serde(default, skip_serializing_if = "String::is_empty")]
        session: String,
        /// When the last episode in this incarnation ended; a `Classify` at or before this
        /// instant in the same session is refused as late.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        floor: Option<DateTime<Utc>>,
    },
    /// `agent.stuck` classified `cause`; eligible to push `HUNG`/`STALLED` on a later pass.
    Classified {
        /// The `agent.up` session id this episode belongs to.
        #[serde(default)]
        session: String,
        cause: StuckCause,
        since: DateTime<Utc>,
    },
    /// `HUNG` or `STALLED` pushed to `to`; `delivered` records the recipient host's first
    /// `msg.delivered` for `msg_id`.
    Pushed {
        #[serde(default)]
        session: String,
        cause: StuckCause,
        since: DateTime<Utc>,
        to: String,
        at: DateTime<Utc>,
        msg_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delivered: Option<DateTime<Utc>>,
    },
    /// `ESCALATED` pushed to `to`; `told` lists every lead already paged in this episode
    /// (the initial push recipient plus every escalation recipient, `to` included).
    Escalated {
        #[serde(default)]
        session: String,
        cause: StuckCause,
        since: DateTime<Utc>,
        to: String,
        at: DateTime<Utc>,
        msg_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delivered: Option<DateTime<Utc>>,
        #[serde(default)]
        told: BTreeSet<String>,
    },
}

impl Default for Ladder {
    fn default() -> Self {
        Self::empty()
    }
}

impl Ladder {
    pub fn empty() -> Self {
        Self::None {
            session: String::new(),
            floor: None,
        }
    }

    /// Whether an active episode (`Classified`, `Pushed`, or `Escalated`) stands.
    pub fn is_active(&self) -> bool {
        !matches!(self, Self::None { .. })
    }

    /// Whether `lead` has already been paged (`HUNG`/`STALLED`/`ESCALATED`) in this episode.
    pub fn already_told(&self, lead: &str) -> bool {
        match self {
            Self::None { .. } | Self::Classified { .. } => false,
            Self::Pushed { to, .. } => to == lead,
            Self::Escalated { to, told, .. } => to == lead || told.contains(lead),
        }
    }

    /// The current rung's recipient and first delivery timestamp, once delivered.
    pub fn current_delivery(&self) -> Option<(&str, DateTime<Utc>)> {
        match self {
            Self::Pushed {
                to,
                delivered: Some(at),
                ..
            }
            | Self::Escalated {
                to,
                delivered: Some(at),
                ..
            } => Some((to.as_str(), *at)),
            _ => None,
        }
    }

    /// The `msg.sent` id of the standing push or escalation, if any.
    pub fn current_msg_id(&self) -> Option<&str> {
        match self {
            Self::Pushed { msg_id, .. } | Self::Escalated { msg_id, .. } => Some(msg_id.as_str()),
            Self::None { .. } | Self::Classified { .. } => None,
        }
    }
}

/// One event's bearing on the stall ladder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LadderInput {
    /// `agent.stuck` with `cause: Some(cause)`.
    Classify {
        session: String,
        cause: StuckCause,
        at: DateTime<Utc>,
    },
    /// `agent.stuck` with `cause: None`.
    Clear {
        session: Option<String>,
        at: DateTime<Utc>,
    },
    /// Host `msg.sent` of kind `HUNG` or `STALLED`.
    Push {
        session: Option<String>,
        to: String,
        at: DateTime<Utc>,
        msg_id: String,
    },
    /// Host `msg.sent` of kind `ESCALATED`.
    Escalate {
        session: Option<String>,
        to: String,
        at: DateTime<Utc>,
        msg_id: String,
    },
    /// Recipient host's `msg.delivered` for `msg_id`.
    Delivered {
        msg_id: String,
        to: String,
        at: DateTime<Utc>,
    },
    /// Re-`agent.up` of the same incarnation (host restart): keeps the ladder, updates `session`.
    ReUp { session: String },
    /// Agent worked or changed state inside the same incarnation: ends the episode and records
    /// a floor at `at` so a late `agent.stuck` cannot resurrect it.
    Reset { at: DateTime<Utc> },
    /// Agent went down or started a new incarnation: drops the ladder and its floor.
    Gone,
}

/// The stall-ladder transition table. `None` refuses the move and changes nothing.
pub fn next_ladder(from: &Ladder, input: &LadderInput) -> Option<Ladder> {
    use Ladder as S;
    use LadderInput as I;
    match (from, input) {
        (
            S::None {
                session: cur,
                floor,
            },
            I::Classify { session, cause, at },
        ) if (cur.is_empty() || cur == session) && floor.is_none_or(|f| *at > f) => {
            Some(S::Classified {
                session: session.clone(),
                cause: *cause,
                since: *at,
            })
        }
        (
            S::Classified {
                session: cur,
                since,
                ..
            },
            I::Classify { session, cause, at },
        ) if session == cur && at >= since => Some(S::Classified {
            session: cur.clone(),
            cause: *cause,
            since: *at,
        }),
        (
            S::Classified {
                session: cur,
                cause,
                since,
            },
            I::Push {
                session,
                to,
                at,
                msg_id,
            },
        ) if same_session(cur, session.as_deref()) && at >= since => Some(S::Pushed {
            session: cur.clone(),
            cause: *cause,
            since: *since,
            to: to.clone(),
            at: *at,
            msg_id: msg_id.clone(),
            delivered: None,
        }),
        (
            S::Pushed {
                session: cur,
                cause,
                since,
                to: pushed_to,
                at: pushed_at,
                ..
            },
            I::Escalate {
                session,
                to,
                at,
                msg_id,
            },
        ) if same_session(cur, session.as_deref()) && to != pushed_to && at >= pushed_at => {
            Some(S::Escalated {
                session: cur.clone(),
                cause: *cause,
                since: *since,
                to: to.clone(),
                at: *at,
                msg_id: msg_id.clone(),
                delivered: None,
                told: BTreeSet::from([pushed_to.clone(), to.clone()]),
            })
        }
        (
            S::Escalated {
                session: cur,
                cause,
                since,
                to: cur_to,
                at: cur_at,
                told,
                ..
            },
            I::Escalate {
                session,
                to,
                at,
                msg_id,
            },
        ) if same_session(cur, session.as_deref())
            && to != cur_to
            && !told.contains(to)
            && at >= cur_at =>
        {
            let mut next_told = told.clone();
            next_told.insert(cur_to.clone());
            next_told.insert(to.clone());
            Some(S::Escalated {
                session: cur.clone(),
                cause: *cause,
                since: *since,
                to: to.clone(),
                at: *at,
                msg_id: msg_id.clone(),
                delivered: None,
                told: next_told,
            })
        }
        (
            S::Pushed {
                session,
                cause,
                since,
                to: cur_to,
                at: sent_at,
                msg_id: cur_id,
                delivered: None,
            },
            I::Delivered { msg_id, to, at },
        ) if msg_id == cur_id && to == cur_to => Some(S::Pushed {
            session: session.clone(),
            cause: *cause,
            since: *since,
            to: cur_to.clone(),
            at: *sent_at,
            msg_id: cur_id.clone(),
            delivered: Some(*at),
        }),
        (
            S::Escalated {
                session,
                cause,
                since,
                to: cur_to,
                at: sent_at,
                msg_id: cur_id,
                delivered: None,
                told,
            },
            I::Delivered { msg_id, to, at },
        ) if msg_id == cur_id && to == cur_to => Some(S::Escalated {
            session: session.clone(),
            cause: *cause,
            since: *since,
            to: cur_to.clone(),
            at: *sent_at,
            msg_id: cur_id.clone(),
            delivered: Some(*at),
            told: told.clone(),
        }),
        (
            S::Classified {
                session: cur,
                since: latest,
                ..
            }
            | S::Pushed {
                session: cur,
                at: latest,
                ..
            }
            | S::Escalated {
                session: cur,
                at: latest,
                ..
            },
            I::Clear { session, at },
        ) if same_session(cur, session.as_deref()) && at >= latest => Some(S::None {
            session: cur.clone(),
            floor: Some(*at),
        }),
        (S::None { floor: Some(f), .. }, I::ReUp { session }) => Some(S::None {
            session: session.clone(),
            floor: Some(*f),
        }),
        (S::Classified { cause, since, .. }, I::ReUp { session }) => Some(S::Classified {
            session: session.clone(),
            cause: *cause,
            since: *since,
        }),
        (
            S::Pushed {
                cause,
                since,
                to,
                at,
                msg_id,
                delivered,
                ..
            },
            I::ReUp { session },
        ) => Some(S::Pushed {
            session: session.clone(),
            cause: *cause,
            since: *since,
            to: to.clone(),
            at: *at,
            msg_id: msg_id.clone(),
            delivered: *delivered,
        }),
        (
            S::Escalated {
                cause,
                since,
                to,
                at,
                msg_id,
                delivered,
                told,
                ..
            },
            I::ReUp { session },
        ) => Some(S::Escalated {
            session: session.clone(),
            cause: *cause,
            since: *since,
            to: to.clone(),
            at: *at,
            msg_id: msg_id.clone(),
            delivered: *delivered,
            told: told.clone(),
        }),
        (
            S::Classified {
                session: cur,
                since: latest,
                ..
            }
            | S::Pushed {
                session: cur,
                at: latest,
                ..
            }
            | S::Escalated {
                session: cur,
                at: latest,
                ..
            },
            I::Reset { at },
        ) => Some(S::None {
            session: cur.clone(),
            floor: Some((*at).max(*latest)),
        }),
        (
            S::None {
                session: cur,
                floor: Some(f),
            },
            I::Reset { at },
        ) if at > f => Some(S::None {
            session: cur.clone(),
            floor: Some(*at),
        }),
        (S::None { floor: None, .. }, I::Gone) => None,
        (_, I::Gone) => Some(S::empty()),
        _ => None,
    }
}

// ---------- never-started lifecycle ----------

/// One notice sent for a never-started agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Notice {
    pub to: String,
    pub at: DateTime<Utc>,
    pub msg_id: String,
}

/// One up agent's never-started lifecycle for its current incarnation.
///
/// `Waiting` opens on a non-working `agent.up`; reaching `Working` moves to terminal
/// `Started`. Notices move `Waiting` through `QuotaTold`, `RequesterTold`, `LeadTold`, and
/// `Reported`, refusing duplicates, older sessions, and any notice after `Started`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum NeverStarted {
    /// Up, never reached `Working`, no never-started notice sent.
    Waiting {
        #[serde(default)]
        session: String,
    },
    /// Up, never reached `Working`; `QUOTA` sent to its lead. If the quota outage lifts
    /// while it still never starts, `SPAWN-FAILED` / `NEVER_STARTED` may still follow.
    QuotaTold {
        #[serde(default)]
        session: String,
        notice: Notice,
    },
    /// Up, never reached `Working`; `SPAWN-FAILED` sent to its requester.
    RequesterTold {
        #[serde(default)]
        session: String,
        requester: Notice,
    },
    /// Up, never reached `Working`; `NEVER_STARTED` sent to its lead.
    LeadTold {
        #[serde(default)]
        session: String,
        lead: Notice,
    },
    /// Up, never reached `Working`; both requester (`SPAWN-FAILED`) and lead (`NEVER_STARTED`)
    /// have been told.
    Reported {
        #[serde(default)]
        session: String,
        requester: Notice,
        lead: Notice,
    },
    /// Reached `Working` in this incarnation: terminal, never reported as never-started.
    Started {
        #[serde(default)]
        session: String,
    },
}

impl NeverStarted {
    pub fn session(&self) -> &str {
        match self {
            Self::Waiting { session }
            | Self::QuotaTold { session, .. }
            | Self::RequesterTold { session, .. }
            | Self::LeadTold { session, .. }
            | Self::Reported { session, .. }
            | Self::Started { session } => session.as_str(),
        }
    }

    pub fn has_started(&self) -> bool {
        matches!(self, Self::Started { .. })
    }

    pub fn quota_told(&self) -> bool {
        matches!(
            self,
            Self::QuotaTold { .. }
                | Self::RequesterTold { .. }
                | Self::LeadTold { .. }
                | Self::Reported { .. }
        )
    }

    pub fn requester_told(&self) -> bool {
        matches!(self, Self::RequesterTold { .. } | Self::Reported { .. })
    }

    pub fn lead_told(&self) -> bool {
        matches!(self, Self::LeadTold { .. } | Self::Reported { .. })
    }
}

/// One event's bearing on the never-started lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NeverStartedInput {
    /// New incarnation came up (`agent.up`).
    Up { session: String, working: bool },
    /// Re-`agent.up` of the same incarnation (host restart): keeps state, updates `session`.
    ReUp { session: String, working: bool },
    /// Agent reached `Working` (`agent.state` or `agent.seen`).
    Worked { session: Option<String> },
    /// Host `msg.sent` of kind `QUOTA` for this never-started agent.
    QuotaTold {
        session: Option<String>,
        notice: Notice,
    },
    /// Host `msg.sent` of kind `SPAWN-FAILED` for this never-started agent.
    RequesterTold {
        session: Option<String>,
        notice: Notice,
    },
    /// Host `msg.sent` of kind `NEVER_STARTED` for this never-started agent.
    LeadTold {
        session: Option<String>,
        notice: Notice,
    },
    /// `agent.down`: ends the incarnation.
    Gone,
}

/// The never-started transition table. `None` refuses the move; `Some(None)` drops the row.
pub fn next_never_started(
    from: Option<&NeverStarted>,
    input: &NeverStartedInput,
) -> Option<Option<NeverStarted>> {
    use NeverStarted as S;
    use NeverStartedInput as I;
    match (from, input) {
        (_, I::Up { session, working }) => Some(Some(if *working {
            S::Started {
                session: session.clone(),
            }
        } else {
            S::Waiting {
                session: session.clone(),
            }
        })),
        (Some(_), I::Gone) => Some(None),
        (
            Some(_),
            I::ReUp {
                session,
                working: true,
            },
        ) => Some(Some(S::Started {
            session: session.clone(),
        })),
        (
            Some(cur),
            I::ReUp {
                session,
                working: false,
            },
        ) => Some(Some(match cur {
            S::Waiting { .. } => S::Waiting {
                session: session.clone(),
            },
            S::QuotaTold { notice, .. } => S::QuotaTold {
                session: session.clone(),
                notice: notice.clone(),
            },
            S::RequesterTold { requester, .. } => S::RequesterTold {
                session: session.clone(),
                requester: requester.clone(),
            },
            S::LeadTold { lead, .. } => S::LeadTold {
                session: session.clone(),
                lead: lead.clone(),
            },
            S::Reported {
                requester, lead, ..
            } => S::Reported {
                session: session.clone(),
                requester: requester.clone(),
                lead: lead.clone(),
            },
            S::Started { .. } => S::Started {
                session: session.clone(),
            },
        })),
        (Some(S::Started { .. }), I::Worked { .. }) => None,
        (Some(cur), I::Worked { session }) if same_session(cur.session(), session.as_deref()) => {
            Some(Some(S::Started {
                session: cur.session().to_string(),
            }))
        }
        (Some(S::Waiting { session: cur }), I::QuotaTold { session, notice })
            if same_session(cur, session.as_deref()) =>
        {
            Some(Some(S::QuotaTold {
                session: cur.clone(),
                notice: notice.clone(),
            }))
        }
        (
            Some(S::Waiting { session: cur } | S::QuotaTold { session: cur, .. }),
            I::RequesterTold { session, notice },
        ) if same_session(cur, session.as_deref()) => Some(Some(S::RequesterTold {
            session: cur.clone(),
            requester: notice.clone(),
        })),
        (
            Some(S::Waiting { session: cur } | S::QuotaTold { session: cur, .. }),
            I::LeadTold { session, notice },
        ) if same_session(cur, session.as_deref()) => Some(Some(S::LeadTold {
            session: cur.clone(),
            lead: notice.clone(),
        })),
        (
            Some(S::RequesterTold {
                session: cur,
                requester,
            }),
            I::LeadTold { session, notice },
        ) if same_session(cur, session.as_deref()) => Some(Some(S::Reported {
            session: cur.clone(),
            requester: requester.clone(),
            lead: notice.clone(),
        })),
        (Some(S::LeadTold { session: cur, lead }), I::RequesterTold { session, notice })
            if same_session(cur, session.as_deref()) =>
        {
            Some(Some(S::Reported {
                session: cur.clone(),
                requester: notice.clone(),
                lead: lead.clone(),
            }))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn t(mins: i64) -> DateTime<Utc> {
        "2026-12-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + Duration::minutes(mins)
    }

    #[test]
    fn ladder_transition_matrix() {
        let s1 = "01S1".to_string();
        let s0 = "01S0".to_string();
        let s2 = "01S2".to_string();
        let l1 = "agent:h/s/l1".to_string();
        let l2 = "agent:h/s/l2".to_string();
        let root = "agent:h/s/root".to_string();

        let empty = Ladder::empty();
        let floored = Ladder::None {
            session: s1.clone(),
            floor: Some(t(10)),
        };
        let classified = Ladder::Classified {
            session: s1.clone(),
            cause: StuckCause::Waiting,
            since: t(10),
        };
        let pushed = |session: &str, delivered: Option<DateTime<Utc>>| Ladder::Pushed {
            session: session.to_string(),
            cause: StuckCause::Waiting,
            since: t(10),
            to: l1.clone(),
            at: t(20),
            msg_id: "m1".into(),
            delivered,
        };
        let escalated = |session: &str, delivered: Option<DateTime<Utc>>| Ladder::Escalated {
            session: session.to_string(),
            cause: StuckCause::Waiting,
            since: t(10),
            to: l2.clone(),
            at: t(36),
            msg_id: "m2".into(),
            delivered,
            told: BTreeSet::from([l1.clone(), l2.clone()]),
        };
        let pushed_undel = pushed(&s1, None);
        let pushed_del = pushed(&s1, Some(t(21)));
        let esc_undel = escalated(&s1, None);
        let esc_del = escalated(&s1, Some(t(37)));

        let states = [
            empty.clone(),
            floored.clone(),
            classified.clone(),
            pushed_undel.clone(),
            pushed_del.clone(),
            esc_undel.clone(),
            esc_del.clone(),
        ];

        let ev_classify_same = LadderInput::Classify {
            session: s1.clone(),
            cause: StuckCause::Permission,
            at: t(15),
        };
        let ev_classify_stale_ts = LadderInput::Classify {
            session: s1.clone(),
            cause: StuckCause::Permission,
            at: t(5),
        };
        let ev_classify_old_session = LadderInput::Classify {
            session: s0.clone(),
            cause: StuckCause::Permission,
            at: t(15),
        };
        let ev_push_same = LadderInput::Push {
            session: Some(s1.clone()),
            to: l1.clone(),
            at: t(20),
            msg_id: "m1".into(),
        };
        let ev_push_stale_ts = LadderInput::Push {
            session: Some(s1.clone()),
            to: l1.clone(),
            at: t(5),
            msg_id: "m_stale".into(),
        };
        let ev_push_old_session = LadderInput::Push {
            session: Some(s0.clone()),
            to: l1.clone(),
            at: t(20),
            msg_id: "m1".into(),
        };
        let ev_esc_l1 = LadderInput::Escalate {
            session: Some(s1.clone()),
            to: l1.clone(),
            at: t(36),
            msg_id: "m_dup".into(),
        };
        let ev_esc_l2 = LadderInput::Escalate {
            session: Some(s1.clone()),
            to: l2.clone(),
            at: t(36),
            msg_id: "m2".into(),
        };
        let ev_esc_stale_ts = LadderInput::Escalate {
            session: Some(s1.clone()),
            to: root.clone(),
            at: t(15),
            msg_id: "m_stale_esc".into(),
        };
        let ev_esc_root = LadderInput::Escalate {
            session: Some(s1.clone()),
            to: root.clone(),
            at: t(52),
            msg_id: "m3".into(),
        };
        let ev_esc_old_session = LadderInput::Escalate {
            session: Some(s0.clone()),
            to: root.clone(),
            at: t(52),
            msg_id: "m3".into(),
        };
        let ev_del_m1 = LadderInput::Delivered {
            msg_id: "m1".into(),
            to: l1.clone(),
            at: t(21),
        };
        let ev_del_m2 = LadderInput::Delivered {
            msg_id: "m2".into(),
            to: l2.clone(),
            at: t(37),
        };
        let ev_del_old_msg = LadderInput::Delivered {
            msg_id: "m_old".into(),
            to: l1.clone(),
            at: t(21),
        };
        let ev_clear_now = LadderInput::Clear {
            session: Some(s1.clone()),
            at: t(40),
        };
        let ev_clear_early = LadderInput::Clear {
            session: Some(s1.clone()),
            at: t(5),
        };
        let ev_clear_old_session = LadderInput::Clear {
            session: Some(s0.clone()),
            at: t(40),
        };
        let ev_reup = LadderInput::ReUp {
            session: s2.clone(),
        };
        let ev_reset = LadderInput::Reset { at: t(40) };
        let ev_gone = LadderInput::Gone;

        let events = [
            ev_classify_same.clone(),
            ev_classify_stale_ts.clone(),
            ev_classify_old_session.clone(),
            ev_push_same.clone(),
            ev_push_stale_ts.clone(),
            ev_push_old_session.clone(),
            ev_esc_l1.clone(),
            ev_esc_l2.clone(),
            ev_esc_stale_ts.clone(),
            ev_esc_root.clone(),
            ev_esc_old_session.clone(),
            ev_del_m1.clone(),
            ev_del_m2.clone(),
            ev_del_old_msg.clone(),
            ev_clear_now.clone(),
            ev_clear_early.clone(),
            ev_clear_old_session.clone(),
            ev_reup.clone(),
            ev_reset.clone(),
            ev_gone.clone(),
        ];

        let classified_perm = Ladder::Classified {
            session: s1.clone(),
            cause: StuckCause::Permission,
            since: t(15),
        };
        let cleared_40 = Ladder::None {
            session: s1.clone(),
            floor: Some(t(40)),
        };
        let esc_root_from_pushed = Ladder::Escalated {
            session: s1.clone(),
            cause: StuckCause::Waiting,
            since: t(10),
            to: root.clone(),
            at: t(52),
            msg_id: "m3".into(),
            delivered: None,
            told: BTreeSet::from([l1.clone(), root.clone()]),
        };
        let esc_root_from_esc = Ladder::Escalated {
            session: s1.clone(),
            cause: StuckCause::Waiting,
            since: t(10),
            to: root.clone(),
            at: t(52),
            msg_id: "m3".into(),
            delivered: None,
            told: BTreeSet::from([l1.clone(), l2.clone(), root.clone()]),
        };

        let legal: Vec<(Ladder, LadderInput, Ladder)> = vec![
            // From None (empty)
            (
                empty.clone(),
                ev_classify_same.clone(),
                classified_perm.clone(),
            ),
            (
                empty.clone(),
                ev_classify_stale_ts.clone(),
                Ladder::Classified {
                    session: s1.clone(),
                    cause: StuckCause::Permission,
                    since: t(5),
                },
            ),
            (
                empty.clone(),
                ev_classify_old_session.clone(),
                Ladder::Classified {
                    session: s0.clone(),
                    cause: StuckCause::Permission,
                    since: t(15),
                },
            ),
            // From None (floored at t(10) in s1): stale t(5) and wrong session s0 are both
            // refused; only same-session s1 strictly after t(10) is accepted.
            (
                floored.clone(),
                ev_classify_same.clone(),
                classified_perm.clone(),
            ),
            (
                floored.clone(),
                ev_reup.clone(),
                Ladder::None {
                    session: s2.clone(),
                    floor: Some(t(10)),
                },
            ),
            (floored.clone(), ev_reset.clone(), cleared_40.clone()),
            (floored.clone(), ev_gone.clone(), empty.clone()),
            // From Classified
            (
                classified.clone(),
                ev_classify_same.clone(),
                classified_perm.clone(),
            ),
            (
                classified.clone(),
                ev_push_same.clone(),
                pushed_undel.clone(),
            ),
            (classified.clone(), ev_clear_now.clone(), cleared_40.clone()),
            (
                classified.clone(),
                ev_reup.clone(),
                Ladder::Classified {
                    session: s2.clone(),
                    cause: StuckCause::Waiting,
                    since: t(10),
                },
            ),
            (classified.clone(), ev_reset.clone(), cleared_40.clone()),
            (classified.clone(), ev_gone.clone(), empty.clone()),
            // From Pushed (undelivered)
            (pushed_undel.clone(), ev_esc_l2.clone(), esc_undel.clone()),
            (
                pushed_undel.clone(),
                ev_esc_root.clone(),
                esc_root_from_pushed.clone(),
            ),
            (pushed_undel.clone(), ev_del_m1.clone(), pushed_del.clone()),
            (
                pushed_undel.clone(),
                ev_clear_now.clone(),
                cleared_40.clone(),
            ),
            (pushed_undel.clone(), ev_reup.clone(), pushed(&s2, None)),
            (pushed_undel.clone(), ev_reset.clone(), cleared_40.clone()),
            (pushed_undel.clone(), ev_gone.clone(), empty.clone()),
            // From Pushed (delivered)
            (pushed_del.clone(), ev_esc_l2.clone(), esc_undel.clone()),
            (
                pushed_del.clone(),
                ev_esc_root.clone(),
                esc_root_from_pushed.clone(),
            ),
            (pushed_del.clone(), ev_clear_now.clone(), cleared_40.clone()),
            (
                pushed_del.clone(),
                ev_reup.clone(),
                pushed(&s2, Some(t(21))),
            ),
            (pushed_del.clone(), ev_reset.clone(), cleared_40.clone()),
            (pushed_del.clone(), ev_gone.clone(), empty.clone()),
            // From Escalated (undelivered)
            (
                esc_undel.clone(),
                ev_esc_root.clone(),
                esc_root_from_esc.clone(),
            ),
            (esc_undel.clone(), ev_del_m2.clone(), esc_del.clone()),
            (esc_undel.clone(), ev_clear_now.clone(), cleared_40.clone()),
            (esc_undel.clone(), ev_reup.clone(), escalated(&s2, None)),
            (esc_undel.clone(), ev_reset.clone(), cleared_40.clone()),
            (esc_undel.clone(), ev_gone.clone(), empty.clone()),
            // From Escalated (delivered)
            (
                esc_del.clone(),
                ev_esc_root.clone(),
                esc_root_from_esc.clone(),
            ),
            (esc_del.clone(), ev_clear_now.clone(), cleared_40.clone()),
            (
                esc_del.clone(),
                ev_reup.clone(),
                escalated(&s2, Some(t(37))),
            ),
            (esc_del.clone(), ev_reset.clone(), cleared_40.clone()),
            (esc_del.clone(), ev_gone.clone(), empty.clone()),
        ];

        for state in &states {
            for event in &events {
                let want = legal
                    .iter()
                    .find(|(from, e, _)| from == state && e == event)
                    .map(|(_, _, to)| to.clone());
                assert_eq!(
                    next_ladder(state, event),
                    want,
                    "state={state:?}\nevent={event:?}"
                );
            }
        }
    }

    #[test]
    fn ladder_refuses_late_session_older_episode_and_older_delivery() {
        let s1 = "01S1".to_string();
        let s2 = "01S2".to_string();
        let classified = Ladder::Classified {
            session: s2.clone(),
            cause: StuckCause::Waiting,
            since: t(10),
        };
        // Late push from s1 is refused even though the pair (Classified, Push) looks legal.
        assert_eq!(
            next_ladder(
                &classified,
                &LadderInput::Push {
                    session: Some(s1.clone()),
                    to: "agent:h/s/l1".into(),
                    at: t(20),
                    msg_id: "m1".into(),
                }
            ),
            None
        );
        // Late push from an earlier episode in the SAME session (at < since) is refused.
        assert_eq!(
            next_ladder(
                &classified,
                &LadderInput::Push {
                    session: Some(s2.clone()),
                    to: "agent:h/s/l1".into(),
                    at: t(9),
                    msg_id: "m_old_ep".into(),
                }
            ),
            None
        );
        // Push from s2 succeeds; then late delivery of an older episode's msg_id is refused.
        let pushed = next_ladder(
            &classified,
            &LadderInput::Push {
                session: Some(s2.clone()),
                to: "agent:h/s/l1".into(),
                at: t(20),
                msg_id: "m2".into(),
            },
        )
        .unwrap();
        assert_eq!(
            next_ladder(
                &pushed,
                &LadderInput::Delivered {
                    msg_id: "m1".into(),
                    to: "agent:h/s/l1".into(),
                    at: t(21),
                }
            ),
            None
        );
        // Late escalation from an earlier episode in the SAME session (at < pushed_at) is refused.
        assert_eq!(
            next_ladder(
                &pushed,
                &LadderInput::Escalate {
                    session: Some(s2.clone()),
                    to: "agent:h/s/l2".into(),
                    at: t(19),
                    msg_id: "m_old_esc".into(),
                }
            ),
            None
        );
        // Late clear from before the push timestamp is refused too.
        assert_eq!(
            next_ladder(
                &pushed,
                &LadderInput::Clear {
                    session: Some(s2.clone()),
                    at: t(15),
                }
            ),
            None
        );
        // After Clear at t(25), a late Classify at t(20) or t(25) cannot resurrect the episode;
        // only a strictly newer Classify at t(26) opens a new episode.
        let cleared = next_ladder(
            &pushed,
            &LadderInput::Clear {
                session: Some(s2.clone()),
                at: t(25),
            },
        )
        .unwrap();
        assert_eq!(
            next_ladder(
                &cleared,
                &LadderInput::Classify {
                    session: s2.clone(),
                    cause: StuckCause::Waiting,
                    at: t(25),
                }
            ),
            None
        );
        // An older session's Classify (even with a newer timestamp) is refused on floored None.
        assert_eq!(
            next_ladder(
                &cleared,
                &LadderInput::Classify {
                    session: s1,
                    cause: StuckCause::Waiting,
                    at: t(26),
                }
            ),
            None
        );
        assert!(matches!(
            next_ladder(
                &cleared,
                &LadderInput::Classify {
                    session: s2,
                    cause: StuckCause::Waiting,
                    at: t(26),
                }
            ),
            Some(Ladder::Classified { .. })
        ));
    }

    #[test]
    fn never_started_transition_matrix() {
        let s1 = "01S1".to_string();
        let s0 = "01S0".to_string();
        let s2 = "01S2".to_string();
        let qn = Notice {
            to: "agent:h/s/lead".into(),
            at: t(5),
            msg_id: "mq".into(),
        };
        let rn = Notice {
            to: "agent:h/s/req".into(),
            at: t(6),
            msg_id: "mr".into(),
        };
        let ln = Notice {
            to: "agent:h/s/lead".into(),
            at: t(7),
            msg_id: "ml".into(),
        };

        let waiting = NeverStarted::Waiting {
            session: s1.clone(),
        };
        let quota_told = NeverStarted::QuotaTold {
            session: s1.clone(),
            notice: qn.clone(),
        };
        let req_told = NeverStarted::RequesterTold {
            session: s1.clone(),
            requester: rn.clone(),
        };
        let lead_told = NeverStarted::LeadTold {
            session: s1.clone(),
            lead: ln.clone(),
        };
        let reported = NeverStarted::Reported {
            session: s1.clone(),
            requester: rn.clone(),
            lead: ln.clone(),
        };
        let started = NeverStarted::Started {
            session: s1.clone(),
        };

        let states: Vec<Option<NeverStarted>> = vec![
            None,
            Some(waiting.clone()),
            Some(quota_told.clone()),
            Some(req_told.clone()),
            Some(lead_told.clone()),
            Some(reported.clone()),
            Some(started.clone()),
        ];

        let ev_up_idle = NeverStartedInput::Up {
            session: s2.clone(),
            working: false,
        };
        let ev_up_work = NeverStartedInput::Up {
            session: s2.clone(),
            working: true,
        };
        let ev_reup_idle = NeverStartedInput::ReUp {
            session: s2.clone(),
            working: false,
        };
        let ev_reup_work = NeverStartedInput::ReUp {
            session: s2.clone(),
            working: true,
        };
        let ev_worked_same = NeverStartedInput::Worked {
            session: Some(s1.clone()),
        };
        let ev_worked_old = NeverStartedInput::Worked {
            session: Some(s0.clone()),
        };
        let ev_quota_same = NeverStartedInput::QuotaTold {
            session: Some(s1.clone()),
            notice: qn.clone(),
        };
        let ev_quota_old = NeverStartedInput::QuotaTold {
            session: Some(s0.clone()),
            notice: qn.clone(),
        };
        let ev_req_same = NeverStartedInput::RequesterTold {
            session: Some(s1.clone()),
            notice: rn.clone(),
        };
        let ev_req_old = NeverStartedInput::RequesterTold {
            session: Some(s0.clone()),
            notice: rn.clone(),
        };
        let ev_lead_same = NeverStartedInput::LeadTold {
            session: Some(s1.clone()),
            notice: ln.clone(),
        };
        let ev_lead_old = NeverStartedInput::LeadTold {
            session: Some(s0.clone()),
            notice: ln.clone(),
        };
        let ev_gone = NeverStartedInput::Gone;

        let events = [
            ev_up_idle.clone(),
            ev_up_work.clone(),
            ev_reup_idle.clone(),
            ev_reup_work.clone(),
            ev_worked_same.clone(),
            ev_worked_old.clone(),
            ev_quota_same.clone(),
            ev_quota_old.clone(),
            ev_req_same.clone(),
            ev_req_old.clone(),
            ev_lead_same.clone(),
            ev_lead_old.clone(),
            ev_gone.clone(),
        ];

        let up_waiting = Some(NeverStarted::Waiting {
            session: s2.clone(),
        });
        let up_started = Some(NeverStarted::Started {
            session: s2.clone(),
        });

        let mut legal: Vec<(
            Option<NeverStarted>,
            NeverStartedInput,
            Option<NeverStarted>,
        )> = Vec::new();
        // Up resets from any state (including None).
        for st in &states {
            legal.push((st.clone(), ev_up_idle.clone(), up_waiting.clone()));
            legal.push((st.clone(), ev_up_work.clone(), up_started.clone()));
        }
        // Gone drops any Some(_).
        for st in states.iter().flatten() {
            legal.push((Some(st.clone()), ev_gone.clone(), None));
        }
        // ReUp updates session (or moves to Started when working).
        for (st, reup_idle) in [
            (
                waiting.clone(),
                NeverStarted::Waiting {
                    session: s2.clone(),
                },
            ),
            (
                quota_told.clone(),
                NeverStarted::QuotaTold {
                    session: s2.clone(),
                    notice: qn.clone(),
                },
            ),
            (
                req_told.clone(),
                NeverStarted::RequesterTold {
                    session: s2.clone(),
                    requester: rn.clone(),
                },
            ),
            (
                lead_told.clone(),
                NeverStarted::LeadTold {
                    session: s2.clone(),
                    lead: ln.clone(),
                },
            ),
            (
                reported.clone(),
                NeverStarted::Reported {
                    session: s2.clone(),
                    requester: rn.clone(),
                    lead: ln.clone(),
                },
            ),
            (
                started.clone(),
                NeverStarted::Started {
                    session: s2.clone(),
                },
            ),
        ] {
            legal.push((Some(st.clone()), ev_reup_idle.clone(), Some(reup_idle)));
            legal.push((Some(st), ev_reup_work.clone(), up_started.clone()));
        }
        // Worked moves any non-Started state (with matching session) to Started.
        for st in [&waiting, &quota_told, &req_told, &lead_told, &reported] {
            legal.push((
                Some(st.clone()),
                ev_worked_same.clone(),
                Some(started.clone()),
            ));
        }
        // Notification ladder:
        legal.push((
            Some(waiting.clone()),
            ev_quota_same.clone(),
            Some(quota_told.clone()),
        ));
        legal.push((
            Some(waiting.clone()),
            ev_req_same.clone(),
            Some(req_told.clone()),
        ));
        legal.push((
            Some(waiting.clone()),
            ev_lead_same.clone(),
            Some(lead_told.clone()),
        ));
        legal.push((
            Some(quota_told.clone()),
            ev_req_same.clone(),
            Some(req_told.clone()),
        ));
        legal.push((
            Some(quota_told.clone()),
            ev_lead_same.clone(),
            Some(lead_told.clone()),
        ));
        legal.push((
            Some(req_told.clone()),
            ev_lead_same.clone(),
            Some(reported.clone()),
        ));
        legal.push((
            Some(lead_told.clone()),
            ev_req_same.clone(),
            Some(reported.clone()),
        ));

        for state in &states {
            for event in &events {
                let want = legal
                    .iter()
                    .find(|(from, e, _)| from == state && e == event)
                    .map(|(_, _, to)| to.clone());
                assert_eq!(
                    next_never_started(state.as_ref(), event),
                    want,
                    "state={state:?}\nevent={event:?}"
                );
            }
        }
    }
}
