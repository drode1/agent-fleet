//! What this host knows of each herdr pane, as one value per pane; no entry is a pane that
//! closed or never held an agent. `next` is the transition table and `Panes::apply` its only
//! writer (#502).

use std::collections::HashMap;

use crate::event::AgentState;

/// An agent running in a pane.
#[derive(Debug, Clone, PartialEq)]
pub struct Local {
    pub agent: String,
    pub state: AgentState,
    /// How many times this host has logged the agent turning `working`.
    pub working: u64,
    /// Bumped each time an agent is (re)detected in the pane. A watcher serves one generation.
    pub epoch: u64,
    /// The `agent.up` id this generation opened or was answered: what its `agent.state` and
    /// `agent.down` carry, whether or not the fold took it.
    pub session: String,
    /// herdr's name for the pane.
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pane {
    Agent(Local),
    /// The program exited and the shell is alive. herdr forgets the name when an agent restarts
    /// in the pane (#201): the next one there gets it back.
    Left {
        /// The generation that exited: an older detection does not bring it back.
        epoch: u64,
        name: Option<String>,
        agent: String,
    },
    /// herdr restored the pane without its program (#402).
    AtShell {
        name: Option<String>,
        agent: String,
        /// The report to the agent's lead was written; else the next inventory retries it.
        reported: bool,
    },
}

#[derive(Debug)]
pub enum PaneMove {
    Detected(Local),
    /// The session the hub holds the agent in is this pane's after all.
    Adopted {
        epoch: u64,
        session: String,
    },
    Status {
        epoch: u64,
        state: AgentState,
        logged: bool,
    },
    Left {
        epoch: u64,
    },
    /// The pane or its workspace closed.
    Closed,
    /// herdr no longer lists an agent in it; `listed` when it still lists the pane.
    Unlisted {
        listed: bool,
    },
    ShellOwed {
        agent: String,
    },
    ShellReported {
        agent: String,
    },
}

impl Pane {
    #[cfg(test)]
    pub fn agent(&self) -> &str {
        match self {
            Pane::Agent(l) => &l.agent,
            Pane::Left { agent, .. } | Pane::AtShell { agent, .. } => agent,
        }
    }

    pub fn name(&self) -> Option<&str> {
        match self {
            Pane::Agent(l) => l.name.as_deref(),
            Pane::Left { name, .. } | Pane::AtShell { name, .. } => name.as_deref(),
        }
    }
}

/// The transition table: `None` refuses the move, `Some(None)` forgets the pane.
pub fn next(now: Option<&Pane>, m: &PaneMove) -> Option<Option<Pane>> {
    use Pane::{Agent, AtShell, Left};
    use PaneMove as M;
    let kept = || now.and_then(Pane::name).map(str::to_string);
    Some(match (now, m) {
        // A detection older than the one the pane holds, or saw exit, is late.
        (Some(Agent(Local { epoch, .. }) | Left { epoch, .. }), M::Detected(l))
            if l.epoch <= *epoch =>
        {
            return None;
        }
        (_, M::Detected(l)) => Some(Agent(l.clone())),
        (
            Some(Agent(l)),
            M::Status {
                epoch,
                state,
                logged,
            },
        ) if l.epoch == *epoch => Some(Agent(Local {
            state: *state,
            working: l.working + u64::from(*logged && *state == AgentState::Working),
            ..l.clone()
        })),
        (Some(Agent(l)), M::Adopted { epoch, session }) if l.epoch == *epoch => {
            Some(Agent(Local {
                session: session.clone(),
                ..l.clone()
            }))
        }
        (Some(Agent(l)), M::Left { epoch }) if l.epoch == *epoch => Some(Left {
            epoch: l.epoch,
            name: l.name.clone(),
            agent: l.agent.clone(),
        }),
        (Some(_), M::Closed) => None,
        (Some(Agent(l)), M::Unlisted { listed: true }) => Some(Left {
            epoch: l.epoch,
            name: l.name.clone(),
            agent: l.agent.clone(),
        }),
        (Some(_), M::Unlisted { listed: false }) => None,
        (None | Some(Left { .. } | AtShell { .. }), M::ShellOwed { agent }) => Some(AtShell {
            name: kept(),
            agent: agent.clone(),
            reported: false,
        }),
        (Some(AtShell { agent: a, .. }), M::ShellReported { agent }) if a == agent => {
            Some(AtShell {
                name: kept(),
                agent: agent.clone(),
                reported: true,
            })
        }
        _ => return None,
    })
}

/// herdr pane id → what is in it.
#[derive(Debug, Default)]
pub struct Panes(HashMap<String, Pane>);

impl Panes {
    /// Moves, or changes nothing and says so.
    pub fn apply(&mut self, pane: &str, m: PaneMove) -> bool {
        let Some(to) = next(self.0.get(pane), &m) else {
            return false;
        };
        match to {
            Some(p) => self.0.insert(pane.to_string(), p),
            None => self.0.remove(pane),
        };
        true
    }

    pub fn get(&self, pane: &str) -> Option<&Pane> {
        self.0.get(pane)
    }

    /// The agent running in `pane`.
    pub fn running(&self, pane: &str) -> Option<&Local> {
        match self.0.get(pane) {
            Some(Pane::Agent(l)) => Some(l),
            _ => None,
        }
    }

    /// Every running agent, with its pane.
    pub fn agents(&self) -> impl Iterator<Item = (&String, &Local)> {
        self.0.iter().filter_map(|(id, p)| match p {
            Pane::Agent(l) => Some((id, l)),
            _ => None,
        })
    }

    /// `agent` runs in a pane other than `but`.
    pub fn runs_elsewhere(&self, agent: &str, but: &str) -> bool {
        self.agents().any(|(p, l)| p != but && l.agent == agent)
    }

    pub fn ids(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// herdr's names, by pane.
    pub fn names(&self) -> HashMap<String, String> {
        self.0
            .iter()
            .filter_map(|(p, v)| Some((p.clone(), v.name()?.to_string())))
            .collect()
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
        }
    }

    /// Every pane state with every move, against the list of the legal ones.
    #[test]
    fn a_detection_elsewhere_leaves_the_other_panes_session() {
        let mut panes = Panes::default();
        let with = |epoch, session: &str| Local {
            session: session.into(),
            ..local(epoch)
        };
        panes.apply("w:1", PaneMove::Detected(with(1, "one")));
        panes.apply("w:2", PaneMove::Detected(with(2, "two")));
        assert_eq!(panes.running("w:1").unwrap().session, "one");
    }

    #[test]
    fn only_the_listed_moves_are_legal() {
        let left = Pane::Left {
            epoch: 2,
            name: None,
            agent: "a".into(),
        };
        let at_shell = Pane::AtShell {
            name: None,
            agent: "a".into(),
            reported: false,
        };
        let states = [
            None,
            Some(Pane::Agent(local(2))),
            Some(left),
            Some(at_shell),
        ];
        let moves = || {
            let status = |epoch| PaneMove::Status {
                epoch,
                state: AgentState::Working,
                logged: true,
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
                    },
                ),
                ("left old", PaneMove::Left { epoch: 1 }),
                ("left", PaneMove::Left { epoch: 2 }),
                ("closed", PaneMove::Closed),
                ("unlisted", PaneMove::Unlisted { listed: false }),
                ("at shell", PaneMove::Unlisted { listed: true }),
                ("owed", PaneMove::ShellOwed { agent: a() }),
                ("reported", PaneMove::ShellReported { agent: a() }),
                ("reported b", PaneMove::ShellReported { agent: "b".into() }),
            ]
        };
        let legal: [&[&str]; 4] = [
            &["detected", "detected late", "owed"],
            &[
                "detected", "status", "adopted", "left", "closed", "unlisted", "at shell",
            ],
            &["detected", "closed", "unlisted", "owed"],
            &[
                "detected",
                "detected late",
                "closed",
                "unlisted",
                "owed",
                "reported",
            ],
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
}
