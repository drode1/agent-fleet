//! What this host knows of each herdr pane, as one value per pane; no entry is a pane that
//! never held an agent, or closed before the last inventory. `next` is the transition table. `PaneStore` reads the values
//! and hands out one ordered write permit at a time; `PaneWrite` is the only writer (#535).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use crate::event::AgentState;

/// An agent running in a pane.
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
    /// herdr's name for the pane.
    pub(crate) name: Option<String>,
    /// The report sequence that detected this generation. An inventory's rows share one
    /// sequence: a detection after the list was asked for is newer than every row in it.
    pub(crate) seen: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Pane {
    Agent(Local),
    /// The program exited and the shell is alive. herdr forgets the name when an agent restarts
    /// in the pane (#201): the next one there gets it back.
    Left {
        /// The generation that exited: an older detection does not bring it back.
        epoch: u64,
        name: Option<String>,
        agent: String,
        seen: u64,
    },
    /// herdr restored the pane without its program (#402).
    AtShell {
        name: Option<String>,
        agent: String,
        /// The report to the agent's lead was written; else the next inventory retries it.
        reported: bool,
        /// The report that found the shell.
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
    /// The session the hub holds the agent in is this pane's after all.
    Adopted {
        epoch: u64,
        session: String,
        /// The report adopting that session.
        seen: u64,
    },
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
    /// herdr no longer lists an agent in it; `listed` when it still lists the pane. `seen` is
    /// the list's report sequence, so the list cannot remove a newer detection.
    Unlisted {
        listed: bool,
        seen: u64,
    },
    ShellOwed {
        agent: String,
        /// The report that found the shell.
        seen: u64,
    },
    ShellReported {
        agent: String,
    },
}

impl Pane {
    #[cfg(test)]
    pub(crate) fn agent(&self) -> &str {
        match self {
            Pane::Agent(l) => &l.agent,
            Pane::Left { agent, .. } | Pane::AtShell { agent, .. } => agent,
            Pane::Closed { .. } => "",
        }
    }

    #[cfg(test)]
    pub(crate) fn epoch(&self) -> u64 {
        match self {
            Pane::Agent(l) => l.epoch,
            Pane::Left { epoch, .. } => *epoch,
            Pane::AtShell { .. } | Pane::Closed { .. } => 0,
        }
    }

    pub(crate) fn name(&self) -> Option<&str> {
        match self {
            Pane::Agent(l) => l.name.as_deref(),
            Pane::Left { name, .. } | Pane::AtShell { name, .. } => name.as_deref(),
            Pane::Closed { .. } => None,
        }
    }

    pub(crate) fn seen(&self) -> u64 {
        match self {
            Pane::Agent(l) => l.seen,
            Pane::Left { seen, .. } => *seen,
            Pane::AtShell { seen, .. } | Pane::Closed { seen } => *seen,
        }
    }
}

/// The transition table: `None` refuses the move, `Some(None)` forgets the pane.
pub(crate) fn next(now: Option<&Pane>, m: &PaneMove) -> Option<Option<Pane>> {
    use Pane::{Agent, AtShell, Closed, Left};
    use PaneMove as M;
    let kept = || now.and_then(Pane::name).map(str::to_string);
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
        (
            Some(Agent(l)),
            M::Adopted {
                epoch,
                session,
                seen,
            },
        ) if l.epoch == *epoch && l.seen <= *seen => Some(Agent(Local {
            session: session.clone(),
            seen: *seen,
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
        (Some(p), M::Unlisted { listed, seen }) if p.seen() <= *seen => match (p, listed) {
            (Agent(l), true) => Some(Left {
                epoch: l.epoch,
                name: l.name.clone(),
                agent: l.agent.clone(),
                seen: *seen,
            }),
            (Agent(_), false) => None,
            (Left { .. } | AtShell { .. } | Closed { .. }, true) => Some(p.clone()),
            (Left { .. } | AtShell { .. } | Closed { .. }, false) => None,
        },
        (Some(_), M::Unlisted { .. }) => return None,
        (
            None | Some(Left { .. } | AtShell { .. } | Closed { .. }),
            M::ShellOwed { agent, seen },
        ) if now.is_none_or(|p| p.seen() <= *seen) => Some(AtShell {
            name: kept(),
            agent: agent.clone(),
            reported: false,
            seen: *seen,
        }),
        (Some(AtShell { agent: a, seen, .. }), M::ShellReported { agent }) if a == agent => {
            Some(AtShell {
                name: kept(),
                agent: agent.clone(),
                reported: true,
                seen: *seen,
            })
        }
        _ => return None,
    })
}

/// herdr pane id → what is in it.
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

    /// `agent` runs in a pane other than `but`.
    pub(crate) fn runs_elsewhere(&self, agent: &str, but: &str) -> bool {
        self.agents().any(|(p, l)| p != but && l.agent == agent)
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// herdr's names, by pane.
    pub(crate) fn names(&self) -> HashMap<String, String> {
        self.0
            .iter()
            .filter_map(|(p, v)| Some((p.clone(), v.name()?.to_string())))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, pane: &str) -> bool {
        self.0
            .get(pane)
            .is_some_and(|p| !matches!(p, Pane::Closed { .. }))
    }

    #[cfg(test)]
    pub(crate) fn remove(&mut self, pane: &str) -> Option<Pane> {
        self.0.remove(pane)
    }

    #[cfg(test)]
    pub(crate) fn set_name(&mut self, pane: &str, name: &str) {
        self.0.insert(
            pane.to_string(),
            Pane::AtShell {
                name: Some(name.to_string()),
                agent: String::new(),
                reported: true,
                seen: 0,
            },
        );
    }

    #[cfg(test)]
    pub(crate) fn keys(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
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

    pub(crate) fn agents(&self) -> Vec<(String, Local)> {
        self.store
            .panes
            .lock()
            .unwrap()
            .agents()
            .map(|(p, l)| (p.clone(), l.clone()))
            .collect()
    }

    pub(crate) fn ids(&self) -> Vec<String> {
        self.store.panes.lock().unwrap().ids().cloned().collect()
    }

    pub(crate) fn runs_elsewhere(&self, agent: &str, but: &str) -> bool {
        self.store.panes.lock().unwrap().runs_elsewhere(agent, but)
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

    #[test]
    fn an_older_inventory_does_not_remove_a_newer_detection() {
        let mut panes = Panes::default();
        panes.apply("w:1", PaneMove::Detected(local(8)));
        let stale = PaneMove::Unlisted {
            listed: false,
            seen: 4,
        };
        assert!(!panes.apply("w:1", stale));
        assert_eq!(panes.running("w:1").unwrap().agent, "a");
    }

    #[test]
    fn an_inventory_removes_the_detection_it_saw() {
        let mut panes = Panes::default();
        panes.apply("w:1", PaneMove::Detected(local(4)));
        let unlisted = PaneMove::Unlisted {
            listed: false,
            seen: 8,
        };
        assert!(panes.apply("w:1", unlisted));
        assert!(panes.running("w:1").is_none());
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
        let at_shell = Pane::AtShell {
            name: None,
            agent: "a".into(),
            reported: false,
            seen: 2,
        };
        let states = [
            None,
            Some(Pane::Agent(local(2))),
            Some(left),
            Some(at_shell),
            Some(Pane::Closed { seen: 2 }),
        ];
        let moves = || {
            let status = |epoch| PaneMove::Status {
                epoch,
                state: AgentState::Working,
                logged: true,
                seen: 3,
            };
            let a = || "a".to_string();
            [
                ("detected", PaneMove::Detected(local(3))),
                ("detected late", PaneMove::Detected(local(1))),
                ("status old", status(1)),
                ("status", status(2)),
                (
                    "adopted",
                    PaneMove::Adopted {
                        epoch: 2,
                        session: "s".into(),
                        seen: 3,
                    },
                ),
                ("left old", PaneMove::Left { epoch: 1, seen: 3 }),
                ("left", PaneMove::Left { epoch: 2, seen: 3 }),
                ("closed", PaneMove::Closed { seen: 3 }),
                (
                    "unlisted",
                    PaneMove::Unlisted {
                        listed: false,
                        seen: 3,
                    },
                ),
                (
                    "at shell",
                    PaneMove::Unlisted {
                        listed: true,
                        seen: 3,
                    },
                ),
                (
                    "owed",
                    PaneMove::ShellOwed {
                        agent: a(),
                        seen: 3,
                    },
                ),
                ("reported", PaneMove::ShellReported { agent: a() }),
                ("reported b", PaneMove::ShellReported { agent: "b".into() }),
            ]
        };
        let legal: [&[&str]; 5] = [
            &["detected", "detected late", "closed", "owed"],
            &[
                "detected", "status", "adopted", "left", "closed", "unlisted", "at shell",
            ],
            &["detected", "closed", "unlisted", "at shell", "owed"],
            &[
                "detected", "closed", "unlisted", "at shell", "owed", "reported",
            ],
            &["detected", "closed", "unlisted", "at shell", "owed"],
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
            Pane::AtShell {
                name: None,
                agent: "a".into(),
                reported: false,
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
                PaneMove::Adopted {
                    epoch: 5,
                    session: "s".into(),
                    seen: 4,
                },
                PaneMove::Left { epoch: 5, seen: 4 },
                PaneMove::Closed { seen: 4 },
                PaneMove::Unlisted {
                    listed: false,
                    seen: 4,
                },
                PaneMove::ShellOwed {
                    agent: "a".into(),
                    seen: 4,
                },
            ];
            for m in late {
                assert_eq!(next(Some(&state), &m), None, "{state:?} took {m:?}");
            }
        }
    }

    #[test]
    fn the_main_moves_land_on_the_right_value() {
        let mut panes = Panes::default();
        panes.apply("w:1", PaneMove::Detected(local(2)));
        panes.apply("w:1", PaneMove::Left { epoch: 2, seen: 3 });
        assert!(matches!(panes["w:1"], Pane::Left { seen: 3, .. }));
        panes.apply(
            "w:1",
            PaneMove::ShellOwed {
                agent: "a".into(),
                seen: 4,
            },
        );
        panes.apply("w:1", PaneMove::ShellReported { agent: "a".into() });
        assert!(matches!(panes["w:1"], Pane::AtShell { reported: true, .. }));
        panes.apply("w:1", PaneMove::Closed { seen: 5 });
        assert_eq!(panes["w:1"], Pane::Closed { seen: 5 });
    }
}
