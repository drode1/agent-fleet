//! Legacy-named local presence records. V2 keys live agents by OpenCode session ID; closure
//! records prevent stale reports from reviving a session. `next` is the transition table.
//! `PaneStore` hands out one ordered write permit at a time; `PaneWrite` is the only writer (#535).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use crate::event::AgentState;

/// An agent in a locally observed session.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Local {
    pub(crate) agent: String,
    pub(crate) state: AgentState,
    /// How many times this host has logged the agent turning `working`.
    pub(crate) working: u64,
    /// Bumped each time an agent is (re)detected in the pane. A watcher serves one generation.
    pub(crate) epoch: u64,
    /// The `agent.up` id this generation opened or was answered: what its `agent.state` and
    /// `agent.down` carry, whether or not the fold took it.
    pub(crate) session: String,
    /// Legacy display name, if known.
    pub(crate) name: Option<String>,
    /// The report sequence that detected this generation. An inventory's rows share one
    /// sequence: a detection after the list was asked for is newer than every row in it.
    pub(crate) seen: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Pane {
    Agent(Local),
    /// Legacy terminal state: the program exited and its shell remains.
    Left {
        /// The generation that exited: an older detection does not bring it back.
        epoch: u64,
        name: Option<String>,
        agent: String,
        seen: u64,
    },
    /// The pane or its workspace closed: kept so an older report cannot bring it back.
    Closed {
        seen: u64,
    },
}

#[derive(Debug)]
pub(crate) enum PaneMove {
    Detected(Local),
    Status {
        epoch: u64,
        state: AgentState,
        logged: bool,
        /// The status report's sequence.
        seen: u64,
    },
    Left {
        epoch: u64,
        /// The exit report's sequence.
        seen: u64,
    },
    /// The pane or its workspace closed; `seen` is the close report's sequence.
    Closed {
        seen: u64,
    },
}

impl Pane {
    pub(crate) fn seen(&self) -> u64 {
        match self {
            Pane::Agent(l) => l.seen,
            Pane::Left { seen, .. } => *seen,
            Pane::Closed { seen } => *seen,
        }
    }
}

/// The transition table: `None` refuses the move, `Some(None)` forgets the pane.
pub(crate) fn next(now: Option<&Pane>, m: &PaneMove) -> Option<Option<Pane>> {
    use Pane::{Agent, Closed, Left};
    use PaneMove as M;
    Some(match (now, m) {
        // A report older than the newest one the pane holds is late.
        (Some(p), M::Detected(l)) if l.seen <= p.seen() => return None,
        (_, M::Detected(l)) => Some(Agent(l.clone())),
        (
            Some(Agent(l)),
            M::Status {
                epoch,
                state,
                logged,
                seen,
            },
        ) if l.epoch == *epoch && l.seen < *seen => Some(Agent(Local {
            state: *state,
            working: l.working + u64::from(*logged && *state == AgentState::Working),
            ..l.clone()
        })),
        (Some(Agent(l)), M::Left { epoch, seen }) if l.epoch == *epoch && l.seen < *seen => {
            Some(Left {
                epoch: l.epoch,
                name: l.name.clone(),
                agent: l.agent.clone(),
                seen: *seen,
            })
        }
        (p, M::Closed { seen }) if p.is_none_or(|p| p.seen() < *seen) => {
            Some(Closed { seen: *seen })
        }
        _ => return None,
    })
}

/// Legacy-named presence map: session or older pane ID → local state.
#[derive(Debug, Default)]
pub(crate) struct Panes(HashMap<String, Pane>);

impl Panes {
    /// Moves, or changes nothing and says so.
    fn apply(&mut self, pane: &str, m: PaneMove) -> bool {
        let Some(to) = next(self.0.get(pane), &m) else {
            return false;
        };
        match to {
            Some(p) => self.0.insert(pane.to_string(), p),
            None => self.0.remove(pane),
        };
        true
    }

    pub(crate) fn get(&self, pane: &str) -> Option<&Pane> {
        self.0.get(pane)
    }

    /// The agent running in `pane`.
    pub(crate) fn running(&self, pane: &str) -> Option<&Local> {
        match self.0.get(pane) {
            Some(Pane::Agent(l)) => Some(l),
            _ => None,
        }
    }

    /// Every running agent, with its pane.
    pub(crate) fn agents(&self) -> impl Iterator<Item = (&String, &Local)> {
        self.0.iter().filter_map(|(id, p)| match p {
            Pane::Agent(l) => Some((id, l)),
            _ => None,
        })
    }

    #[cfg(test)]
    pub(crate) fn remove(&mut self, pane: &str) -> Option<Pane> {
        self.0.remove(pane)
    }
}

/// The ordered pane writer. The async permit is the order: a report that holds it is applied
/// whole, however long its publications take, before the next report moves a pane.
pub(crate) struct PaneStore {
    panes: Mutex<Panes>,
    write: tokio::sync::Mutex<()>,
}

impl Default for PaneStore {
    fn default() -> Self {
        Self {
            panes: Mutex::default(),
            write: tokio::sync::Mutex::new(()),
        }
    }
}

impl PaneStore {
    /// Takes the one write permit. Readers can still inspect the state; only writers are ordered.
    pub(crate) async fn write(&self) -> PaneWrite<'_> {
        PaneWrite {
            _permit: self.write.lock().await,
            store: self,
        }
    }

    /// Reads the values. The guard is never held across an await.
    pub(crate) fn read(&self) -> MutexGuard<'_, Panes> {
        self.panes.lock().unwrap()
    }

    /// Tests inspect and seed the state through the same value type.
    #[cfg(test)]
    pub(crate) fn lock(&self) -> std::sync::LockResult<MutexGuard<'_, Panes>> {
        self.panes.lock()
    }
}

/// One ordered report in flight. Its snapshots cannot be made stale by another writer.
pub(crate) struct PaneWrite<'a> {
    _permit: tokio::sync::MutexGuard<'a, ()>,
    store: &'a PaneStore,
}

impl PaneWrite<'_> {
    pub(crate) fn apply(&mut self, pane: &str, m: PaneMove) -> bool {
        self.store.panes.lock().unwrap().apply(pane, m)
    }

    pub(crate) fn get(&self, pane: &str) -> Option<Pane> {
        self.store.panes.lock().unwrap().get(pane).cloned()
    }

    pub(crate) fn running(&self, pane: &str) -> Option<Local> {
        self.store.panes.lock().unwrap().running(pane).cloned()
    }
}

#[cfg(test)]
impl std::ops::Index<&str> for Panes {
    type Output = Pane;

    fn index(&self, pane: &str) -> &Self::Output {
        &self.0[pane]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(epoch: u64) -> Local {
        Local {
            agent: "a".into(),
            state: AgentState::Idle,
            working: 0,
            epoch,
            session: String::new(),
            name: Some("n".into()),
            seen: epoch,
        }
    }

    /// Every pane state with every move, against the list of the legal ones.
    #[test]
    fn only_the_listed_moves_are_legal() {
        let left = Pane::Left {
            epoch: 2,
            name: None,
            agent: "a".into(),
            seen: 2,
        };
        let states = [
            None,
            Some(Pane::Agent(local(2))),
            Some(left),
            Some(Pane::Closed { seen: 2 }),
        ];
        let moves = || {
            let status = |epoch| PaneMove::Status {
                epoch,
                state: AgentState::Working,
                logged: true,
                seen: 3,
            };
            [
                ("detected", PaneMove::Detected(local(3))),
                ("detected late", PaneMove::Detected(local(1))),
                ("status old", status(1)),
                ("status", status(2)),
                ("left old", PaneMove::Left { epoch: 1, seen: 3 }),
                ("left", PaneMove::Left { epoch: 2, seen: 3 }),
                ("closed", PaneMove::Closed { seen: 3 }),
            ]
        };
        let legal: [&[&str]; 4] = [
            &["detected", "detected late", "closed"],
            &["detected", "status", "left", "closed"],
            &["detected", "closed"],
            &["detected", "closed"],
        ];
        for (state, want) in states.iter().zip(legal) {
            let got: Vec<&str> = moves()
                .into_iter()
                .filter(|(_, m)| next(state.as_ref(), m).is_some())
                .map(|(n, _)| n)
                .collect();
            assert_eq!(got, want, "from {state:?}");
        }
    }

    /// Every move of an older report is refused by every state that saw a newer one.
    #[test]
    fn a_late_report_moves_nothing() {
        let states = [
            Pane::Agent(local(5)),
            Pane::Left {
                epoch: 5,
                name: None,
                agent: "a".into(),
                seen: 5,
            },
            Pane::Closed { seen: 5 },
        ];
        for state in states {
            let late = [
                PaneMove::Detected(local(4)),
                PaneMove::Status {
                    epoch: 5,
                    state: AgentState::Working,
                    logged: true,
                    seen: 4,
                },
                PaneMove::Left { epoch: 5, seen: 4 },
                PaneMove::Closed { seen: 4 },
            ];
            for m in late {
                assert_eq!(next(Some(&state), &m), None, "{state:?} took {m:?}");
            }
        }
    }

    #[test]
    fn same_sequence_detection_status_and_close_are_refused() {
        let state = Pane::Agent(local(5));
        for m in [
            PaneMove::Detected(local(5)),
            PaneMove::Status {
                epoch: 5,
                state: AgentState::Working,
                logged: true,
                seen: 5,
            },
            PaneMove::Left { epoch: 5, seen: 5 },
            PaneMove::Closed { seen: 5 },
        ] {
            assert_eq!(next(Some(&state), &m), None, "{m:?}");
        }
    }

    #[test]
    fn only_logged_working_status_increments_working_count() {
        let mut panes = Panes::default();
        assert!(panes.apply("ses_a", PaneMove::Detected(local(2))));
        for (state, logged, expected) in [
            (AgentState::Working, false, 0),
            (AgentState::Idle, true, 0),
            (AgentState::Working, true, 1),
        ] {
            assert!(panes.apply(
                "ses_a",
                PaneMove::Status {
                    epoch: 2,
                    state,
                    logged,
                    seen: 3
                }
            ));
            assert_eq!(panes.running("ses_a").unwrap().working, expected);
        }
    }

    #[test]
    fn the_main_moves_land_on_the_right_value() {
        let mut panes = Panes::default();
        panes.apply("w:1", PaneMove::Detected(local(2)));
        panes.apply("w:1", PaneMove::Left { epoch: 2, seen: 3 });
        assert!(matches!(panes["w:1"], Pane::Left { seen: 3, .. }));
        panes.apply("w:1", PaneMove::Closed { seen: 5 });
        assert_eq!(panes["w:1"], Pane::Closed { seen: 5 });
    }
}
