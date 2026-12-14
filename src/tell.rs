//! A tell's state in the fold (#504; docs/STATE-MACHINES.md): `MailState`, one transition table,
//! `next`, and one writer, `apply`.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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
    /// Rung and not read: retransmitted from `at` (the last ring).
    Delivered { at: DateTime<Utc>, rings: u32 },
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
    },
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
            },
        ) if shown => S::Delivered { at, rings: 1 },
        (
            S::Sent,
            E::Ring {
                at,
                from_host: true,
                ..
            },
        ) => S::Dropped { at },
        (
            S::Delivered { rings, .. },
            E::Ring {
                at,
                shown: true,
                from_host: true,
            },
        ) => S::Delivered {
            at,
            rings: rings + 1,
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
            mail: MailState::Delivered { at, rings },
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
        ];
        // Which events (by index) each state accepts.
        let legal = [
            (S::Sent, vec![0, 1, 4, 5, 6]),
            (delivered, vec![0, 4, 5, 6]),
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
}
