//! A tell's two state machines (#504; docs/STATE-MACHINES.md). `MailState` is where the fold
//! has a tell; `Delivery` is where the recipient's host is with ringing it. Each has one table,
//! `next`, and one writer, `apply`.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::event::MsgDelivered;
use crate::state::Msg;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Mail {
    #[serde(flatten)]
    pub msg: Msg,
    mail: MailState,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum MailState {
    /// Queued, not rung yet.
    Sent,
    /// Rung and not read: retransmitted from `at` (the last ring). `rings`: those `to` has had;
    /// `to`: the agent rung, none once its program left.
    Delivered {
        at: DateTime<Utc>,
        rings: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<String>,
    },
    /// The coordinator digest `digest` stands for it.
    Digested { digest: String },
    /// `by`: the agent that read it.
    Read { by: String, at: DateTime<Utc> },
    /// Handed to the coordinator by the dead letter `letter`.
    DeadLettered { letter: String, at: DateTime<Utc> },
    /// Closed unrung, or by a ring that asked for no `msg.read`.
    Dropped { at: DateTime<Utc> },
}

/// What happens to a tell in the log. The guards it cannot check alone come in as flags.
#[derive(Debug, Clone, Copy)]
pub enum MailEvent<'a> {
    /// `msg.delivered`; `from_host`: written by the recipient's host.
    Ring {
        at: DateTime<Utc>,
        shown: bool,
        from_host: bool,
        to: &'a str,
    },
    /// The program of the agent it was rung to left.
    Left,
    Digest {
        digest: &'a str,
    },
    /// `msg.read` of the tell, or of the digest holding it, by its recipient.
    Read {
        by: &'a str,
        at: DateTime<Utc>,
    },
    DeadLetter {
        letter: &'a str,
        at: DateTime<Utc>,
    },
}

/// The transition table of the fold: a pair it does not list is refused.
pub fn next(state: &MailState, event: &MailEvent) -> Option<MailState> {
    use MailEvent as E;
    use MailState as S;
    Some(match (state, *event) {
        (
            S::Sent,
            E::Ring {
                at,
                shown,
                from_host: true,
                to,
            },
        ) if shown => S::Delivered {
            at,
            rings: 1,
            to: Some(to.into()),
        },
        (
            S::Sent,
            E::Ring {
                at,
                from_host: true,
                ..
            },
        ) => S::Dropped { at },
        (
            S::Delivered { rings, to: had, .. },
            E::Ring {
                at,
                shown: true,
                from_host: true,
                to,
            },
        ) => S::Delivered {
            at,
            rings: if had.as_deref() == Some(to) {
                rings + 1
            } else {
                1
            },
            to: Some(to.into()),
        },
        (S::Delivered { at, .. }, E::Left) => S::Delivered {
            at: *at,
            rings: 0,
            to: None,
        },
        (S::Sent | S::Delivered { .. }, E::Digest { digest }) => S::Digested {
            digest: digest.into(),
        },
        (S::Sent | S::Delivered { .. } | S::Digested { .. }, E::Read { by, at }) => {
            S::Read { by: by.into(), at }
        }
        (S::Sent | S::Delivered { .. } | S::Digested { .. }, E::DeadLetter { letter, at }) => {
            S::DeadLettered {
                letter: letter.into(),
                at,
            }
        }
        _ => return None,
    })
}

impl Mail {
    pub fn sent(msg: Msg) -> Self {
        Mail {
            msg,
            mail: MailState::Sent,
        }
    }

    #[cfg(test)]
    pub fn delivered(msg: Msg, at: DateTime<Utc>, rings: u32) -> Self {
        Mail {
            msg,
            mail: MailState::Delivered {
                at,
                rings,
                to: None,
            },
        }
    }

    pub fn state(&self) -> &MailState {
        &self.mail
    }

    /// Moves, or changes nothing and returns `false`.
    pub fn apply(&mut self, event: MailEvent) -> bool {
        match next(&self.mail, &event) {
            Some(state) => {
                self.mail = state;
                true
            }
            None => false,
        }
    }

    /// Still on its way to its recipient: not rung, or rung and not read.
    pub fn queued(&self) -> bool {
        matches!(self.mail, MailState::Sent | MailState::Delivered { .. })
    }

    /// When it ended, for the states nothing leaves.
    pub fn ended(&self) -> Option<DateTime<Utc>> {
        match self.mail {
            MailState::Read { at, .. }
            | MailState::DeadLettered { at, .. }
            | MailState::Dropped { at } => Some(at),
            _ => None,
        }
    }
}

/// Which recipient a ring attempt was made against: the agent and its program's session
/// (`agent_session`; empty for legacy senders). An attempt on another key is an older one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Key {
    pub to: String,
    pub session: String,
    /// The hub's agent.up ID. Missing in legacy intents and therefore never assumed different.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    /// How many times the agent left its pane or changed session while this host ran. Not saved:
    /// a restarted host counts from zero again.
    #[serde(skip)]
    pub life: u64,
}

impl Key {
    /// Whether an attempt on `other` is this one. An unknown session (not yet observed)
    /// matches any: resetting on it would type a ring twice.
    pub fn same(&self, other: &Key) -> bool {
        self.to == other.to
            && self.life == other.life
            && (self.session == other.session
                || self.session.is_empty()
                || other.session.is_empty())
            && (self.generation == other.generation
                || self.generation.is_none()
                || other.generation.is_none())
    }
}

/// Where this host is with ringing one tell. `cycle`: the fold's ring count the attempt answers,
/// `None` for the first ring.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Delivery {
    #[default]
    Pending,
    /// Typed into a busy pane and not seen there: never typed into this session again.
    Unseen { key: Key, cycle: Option<u32> },
    /// A definite rejection, waiting before a safe retry.
    Retry { key: Key, cycle: Option<u32> },
    /// It reached the recipient. `ring` is the `msg.delivered` owed until the fold shows it;
    /// `written`: when it was last written.
    Delivered {
        key: Key,
        cycle: Option<u32>,
        ring: MsgDelivered,
        written: Option<std::time::Instant>,
    },
    /// Handed to the coordinator in a digest the fold does not show yet.
    Handed,
}

#[derive(Debug, Clone)]
pub enum Move {
    Unsee {
        key: Key,
        cycle: Option<u32>,
    },
    /// The server definitely did not accept the input.
    Rejected,
    /// OpenCode confirmed delivery for this attempt.
    Deliver {
        key: Key,
        cycle: Option<u32>,
        ring: MsgDelivered,
    },
    /// This pass resolves the tell to `key` and `cycle`: an attempt on others starts over.
    Aim {
        key: Key,
        cycle: Option<u32>,
    },
    /// The `msg.delivered` owed was written now.
    Written(std::time::Instant),
    Hand,
}

/// The transition table of the host: a pair it does not list is refused. A ring is never
/// typed again from `Unseen` or `Delivered` for the same key and cycle.
pub fn next_delivery(state: &Delivery, event: &Move) -> Option<Delivery> {
    use Delivery as S;
    use Move as E;
    Some(match (state, event.clone()) {
        (S::Pending, E::Unsee { key, cycle }) => S::Unseen { key, cycle },
        (S::Retry { key: k, cycle: c }, E::Unsee { key, cycle }) if k.same(&key) && *c == cycle => {
            S::Unseen { key, cycle }
        }
        (S::Unseen { key, cycle }, E::Rejected) => S::Retry {
            key: key.clone(),
            cycle: *cycle,
        },
        (S::Pending, E::Deliver { key, cycle, ring }) => S::Delivered {
            key,
            cycle,
            ring,
            written: None,
        },
        (
            S::Unseen { key: k, cycle: c } | S::Retry { key: k, cycle: c },
            E::Deliver { key, cycle, ring },
        ) if k.same(&key) && *c == cycle => S::Delivered {
            key,
            cycle,
            ring,
            written: None,
        },
        (
            S::Unseen { key: k, cycle: c }
            | S::Retry { key: k, cycle: c }
            | S::Delivered {
                key: k, cycle: c, ..
            },
            E::Aim { key, cycle },
        ) if !k.same(&key) || *c != cycle => S::Pending,
        // the session ID is now known: the attempt is that session's from now on.
        (
            S::Unseen { key: k, cycle: c }
            | S::Retry { key: k, cycle: c }
            | S::Delivered {
                key: k, cycle: c, ..
            },
            E::Aim { key, cycle },
        ) if k.same(&key) && *c == cycle && k.session.is_empty() && !key.session.is_empty() => {
            let mut next = state.clone();
            if let S::Unseen { key: k, .. }
            | S::Retry { key: k, .. }
            | S::Delivered { key: k, .. } = &mut next
            {
                let generation = k.generation.clone();
                *k = key;
                k.generation = generation;
            }
            next
        }
        (
            S::Delivered {
                key, cycle, ring, ..
            },
            E::Written(now),
        ) => S::Delivered {
            key: key.clone(),
            cycle: *cycle,
            ring: ring.clone(),
            written: Some(now),
        },
        (S::Handed, _) => return None,
        (_, E::Hand) => S::Handed,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(n: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(n, 0).unwrap()
    }

    #[test]
    fn the_fold_allows_only_the_listed_moves() {
        use MailState as S;
        let delivered = S::Delivered {
            at: at(1),
            rings: 1,
            to: Some("b".into()),
        };
        let digested = S::Digested { digest: "g".into() };
        let finals = [
            S::Read {
                by: "b".into(),
                at: at(1),
            },
            S::DeadLettered {
                letter: "l".into(),
                at: at(1),
            },
            S::Dropped { at: at(1) },
        ];
        let ring = |shown, from_host| MailEvent::Ring {
            at: at(2),
            shown,
            from_host,
            to: "b",
        };
        let events = [
            ring(true, true),
            ring(false, true),
            ring(true, false),
            ring(false, false),
            MailEvent::Digest { digest: "g" },
            MailEvent::Read { by: "b", at: at(2) },
            MailEvent::DeadLetter {
                letter: "l",
                at: at(2),
            },
            MailEvent::Left,
        ];
        // Which events (by index) each state accepts.
        let legal = [
            (S::Sent, vec![0, 1, 4, 5, 6]),
            (delivered, vec![0, 4, 5, 6, 7]),
            (digested, vec![5, 6]),
        ]
        .into_iter()
        .chain(finals.into_iter().map(|s| (s, Vec::new())));
        for (state, ok) in legal {
            for (i, e) in events.iter().enumerate() {
                assert_eq!(
                    next(&state, e).is_some(),
                    ok.contains(&i),
                    "{state:?} {e:?}"
                );
            }
        }
    }

    #[test]
    fn the_host_allows_only_the_listed_moves_and_refuses_an_older_attempt() {
        use Delivery as S;
        let key = |s: &str| Key {
            to: "a".into(),
            session: s.into(),
            generation: None,
            life: 0,
        };
        let ring = MsgDelivered {
            to: "a".into(),
            observed: crate::event::AgentState::Working,
            rung: None,
            attempts: Some(1),
            ack: true,
            session: None,
        };
        let unsee = Move::Unsee {
            key: key("1"),
            cycle: None,
        };
        let deliver = |s| Move::Deliver {
            key: key(s),
            cycle: None,
            ring: ring.clone(),
        };
        let aim = |s, cycle| Move::Aim { key: key(s), cycle };
        let now = std::time::Instant::now();
        let unseen = next_delivery(&S::Pending, &unsee).unwrap();
        let delivered = next_delivery(&S::Pending, &deliver("1")).unwrap();
        let events = [
            unsee,              // 0
            deliver("1"),       // 1
            deliver("2"),       // 2: another session's
            aim("1", None),     // 3: the same attempt
            aim("2", None),     // 4
            aim("1", Some(1)),  // 5
            Move::Written(now), // 6
            Move::Hand,         // 7
        ];
        let legal = [
            (S::Pending, vec![0, 1, 2, 7]),
            (unseen, vec![1, 4, 5, 7]),
            (delivered, vec![4, 5, 6, 7]),
            (S::Handed, vec![]),
        ];
        // An unknown session ID is not a new attempt.
        assert!(next_delivery(&legal[1].0, &aim("", None)).is_none());
        // An attempt made before the session ID was known takes the first observed ID, and only that.
        let early = next_delivery(
            &S::Pending,
            &Move::Unsee {
                key: key(""),
                cycle: None,
            },
        )
        .unwrap();
        let named = next_delivery(&early, &aim("1", None)).unwrap();
        assert!(matches!(&named, S::Unseen { key: k, .. } if k.session == "1"));
        assert_eq!(next_delivery(&named, &aim("2", None)), Some(S::Pending));
        // The same session after the agent left its pane is another attempt.
        let again = Key {
            life: 1,
            ..key("1")
        };
        assert!(!again.same(&key("1")));
        for (state, ok) in legal {
            for (i, e) in events.iter().enumerate() {
                assert_eq!(
                    next_delivery(&state, e).is_some(),
                    ok.contains(&i),
                    "{state:?} event {i}"
                );
            }
        }
    }
}
