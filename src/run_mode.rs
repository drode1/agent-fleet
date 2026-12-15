//! The host's run mode while a self-update replaces its binary: one explicit state, with the
//! work a restart would cut short kept behind the same mutex.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

/// Whether this host serves new work, drains for a replaced binary, or is on its way out.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Mode {
    Serving {
        behind_since: Option<DateTime<Utc>>,
    },
    Draining {
        behind_since: Option<DateTime<Utc>>,
        since: DateTime<Utc>,
        deadline: tokio::time::Instant,
        for_commit: String,
    },
    Exiting,
}

/// The only inputs that may move `Mode`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ModeEvent {
    Ahead {
        at: DateTime<Utc>,
    },
    CaughtUp,
    Replaced {
        at: DateTime<Utc>,
        deadline: tokio::time::Instant,
        for_commit: String,
    },
    BusyEmpty,
    Deadline,
}

impl Mode {
    /// The one transition table. It is pure: the caller starts no work and exits no process here.
    fn next(&self, event: &ModeEvent) -> Option<Self> {
        match (self, event) {
            (Self::Serving { behind_since }, ModeEvent::Ahead { at }) => Some(Self::Serving {
                behind_since: Some(behind_since.unwrap_or(*at)),
            }),
            (Self::Serving { .. }, ModeEvent::CaughtUp) => {
                Some(Self::Serving { behind_since: None })
            }
            (
                Self::Serving { behind_since },
                ModeEvent::Replaced {
                    at,
                    deadline,
                    for_commit,
                },
            ) => Some(Self::Draining {
                behind_since: *behind_since,
                since: *at,
                deadline: *deadline,
                for_commit: for_commit.clone(),
            }),
            (Self::Draining { .. }, ModeEvent::BusyEmpty | ModeEvent::Deadline) => {
                Some(Self::Exiting)
            }
            _ => None,
        }
    }
}

/// `Mode` plus the in-flight work, behind the one lock a host uses for both. `next_id` staying
/// inside this value makes a dropped guard's id impossible to confuse with a later one's.
#[derive(Debug)]
pub(crate) struct Run {
    mode: Mode,
    busy: BTreeMap<u64, String>,
    next_id: u64,
}

impl Default for Run {
    fn default() -> Self {
        Self {
            mode: Mode::Serving { behind_since: None },
            busy: BTreeMap::new(),
            next_id: 0,
        }
    }
}

impl Run {
    /// Start guarded work only in `Serving`. This check and the registration are one locked
    /// write, so a drain cannot slip between them.
    pub(crate) fn guard(&mut self, what: String) -> Option<u64> {
        if !matches!(self.mode, Mode::Serving { .. }) {
            return None;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.busy.insert(id, what);
        Some(id)
    }

    pub(crate) fn unguard(&mut self, id: u64) {
        self.busy.remove(&id);
    }

    pub(crate) fn busy(&self) -> bool {
        !self.busy.is_empty()
    }

    pub(crate) fn busy_work(&self) -> Vec<String> {
        self.busy.values().cloned().collect()
    }

    /// Apply a mode event through the table. A refused move changes nothing and answers false.
    pub(crate) fn apply(&mut self, event: ModeEvent) -> bool {
        let Some(to) = self.mode.next(&event) else {
            return false;
        };
        self.mode = to;
        true
    }

    pub(crate) fn serving(&self) -> bool {
        matches!(self.mode, Mode::Serving { .. })
    }

    pub(crate) fn behind_since(&self) -> Option<DateTime<Utc>> {
        match self.mode {
            Mode::Serving { behind_since } | Mode::Draining { behind_since, .. } => behind_since,
            Mode::Exiting => None,
        }
    }

    /// Finish draining when the busy list is empty or the deadline has passed.
    pub(crate) fn finish_drain(&mut self, now: tokio::time::Instant) -> bool {
        let event = match self.mode {
            Mode::Draining { deadline, .. } if now >= deadline => ModeEvent::Deadline,
            Mode::Draining { .. } if self.busy.is_empty() => ModeEvent::BusyEmpty,
            _ => return false,
        };
        self.apply(event)
    }

    #[cfg(test)]
    fn mode(&self) -> &Mode {
        &self.mode
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn serving() -> Mode {
        Mode::Serving { behind_since: None }
    }

    fn draining() -> Mode {
        Mode::Draining {
            behind_since: None,
            since: Utc::now(),
            deadline: tokio::time::Instant::now(),
            for_commit: "abc".into(),
        }
    }

    #[test]
    fn every_mode_event_pair_is_the_written_table() {
        let at = Utc::now();
        let deadline = tokio::time::Instant::now();
        let states = [
            ("serving", serving()),
            ("draining", draining()),
            ("exiting", Mode::Exiting),
        ];
        let events = [
            ("ahead", ModeEvent::Ahead { at }),
            ("caught-up", ModeEvent::CaughtUp),
            (
                "replaced",
                ModeEvent::Replaced {
                    at,
                    deadline,
                    for_commit: "abc".into(),
                },
            ),
            ("busy-empty", ModeEvent::BusyEmpty),
            ("deadline", ModeEvent::Deadline),
        ];
        let legal = [
            ("serving", "ahead"),
            ("serving", "caught-up"),
            ("serving", "replaced"),
            ("draining", "busy-empty"),
            ("draining", "deadline"),
        ];
        for (sn, state) in &states {
            for (en, event) in &events {
                assert_eq!(
                    state.next(event).is_some(),
                    legal.contains(&(*sn, *en)),
                    "{sn} + {en}"
                );
            }
        }
    }

    #[test]
    fn the_first_ahead_keeps_the_first_seen_clock_and_draining_never_returns() {
        let first = Utc::now();
        let later = first + chrono::Duration::minutes(5);
        let mut run = Run::default();
        run.apply(ModeEvent::Ahead { at: first });
        run.apply(ModeEvent::Ahead { at: later });
        assert_eq!(run.behind_since(), Some(first));
        assert!(run.apply(ModeEvent::Replaced {
            at: later,
            deadline: tokio::time::Instant::now(),
            for_commit: "abc".into(),
        }));
        assert!(
            !run.apply(ModeEvent::CaughtUp),
            "draining cannot serve again"
        );
        assert_eq!(run.behind_since(), Some(first), "kept for host.health");
        assert!(matches!(run.mode(), Mode::Draining { .. }));
    }

    #[test]
    fn guards_are_registered_atomically_with_the_mode_and_close_the_drain() {
        let mut run = Run::default();
        let a = run.guard("a".into()).unwrap();
        assert!(run.busy());
        assert!(
            !run.finish_drain(tokio::time::Instant::now()),
            "not draining"
        );
        assert!(run.apply(ModeEvent::Replaced {
            at: Utc::now(),
            deadline: tokio::time::Instant::now() + Duration::from_secs(60),
            for_commit: "abc".into(),
        }));
        assert!(run.guard("late".into()).is_none());
        assert!(
            !run.finish_drain(tokio::time::Instant::now()),
            "a is in flight"
        );
        run.unguard(a);
        assert!(run.finish_drain(tokio::time::Instant::now()));
        assert_eq!(run.mode(), &Mode::Exiting);
    }
}
