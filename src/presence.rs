//! An agent's presence as one value: up in a session, or away; absent is never seen or
//! forgotten. `next` is the transition table and `Agents::apply` its only writer (#502).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::event::AgentState;
use crate::state::{Agent, State, Usage};

/// How long an agent is down before it counts as gone: until then it may be back (a herdr
/// restart, a pane at its shell).
const DOWN_FOR: chrono::Duration = chrono::Duration::hours(1);

/// Where an agent is in its life, judged against its latest spawn. Derived here and only here:
/// callers match on it (#502).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Life {
    Unknown,
    /// Not up, and a spawn under its id is not answered yet.
    Requested {
        at: DateTime<Utc>,
    },
    Up,
    /// Down under `DOWN_FOR`: it may return.
    Down,
    Gone,
    /// Retired since its latest spawn.
    Retired,
}

impl State {
    pub fn life(&self, agent: &str, now: DateTime<Utc>) -> Life {
        if self.agents.contains_key(agent) {
            return Life::Up;
        }
        let spawn = crate::spawn::find_spawn(self, agent);
        if let Some(sp) = spawn
            && sp.result.is_none()
        {
            return Life::Requested { at: sp.since };
        }
        let retired = self.retires.values().any(|r| {
            r.request.agent == agent
                && r.result.as_ref().is_some_and(|x| x.ok)
                && spawn.is_none_or(|sp| r.since >= sp.since)
        });
        if retired {
            return Life::Retired;
        }
        match self.agents.away_since(agent) {
            Some(at) if now - at >= DOWN_FOR => Life::Gone,
            Some(_) => Life::Down,
            None => Life::Unknown,
        }
    }
}

/// How long an away agent is remembered.
const AWAY_KEPT: chrono::Duration = chrono::Duration::hours(24);

#[derive(Debug, Clone, PartialEq)]
pub enum Presence {
    Up(Agent),
    Away {
        since: DateTime<Utc>,
        /// It left its pane and may return to it: its spawn record is kept.
        returning: bool,
        /// The session that ended: an older `agent.up` is refused. Empty when unknown.
        last_session: String,
    },
}

#[derive(Debug)]
pub enum Move<'a> {
    /// `session` is the id of the `agent.up`.
    Up {
        host: &'a str,
        kind: Option<&'a str>,
        pane: Option<&'a str>,
        state: AgentState,
        session: &'a str,
        at: DateTime<Utc>,
    },
    /// `agent.state` and `agent.seen`.
    Run {
        session: Option<&'a str>,
        state: AgentState,
        at: DateTime<Utc>,
    },
    Usage {
        session: Option<&'a str>,
        usage: Usage,
    },
    Down {
        session: Option<&'a str>,
        left: bool,
        at: DateTime<Utc>,
    },
    Expire {
        now: DateTime<Utc>,
    },
}

/// Whether an event naming `session` is about the session `a` is up in: one that names none (an
/// older writer) is (#455).
fn same(a: &Agent, session: Option<&str>) -> bool {
    session.is_none_or(|s| s == a.session)
}

/// Whether `session` was opened before `last`. Ids are ULIDs (either case) from the one host
/// that opens an agent's sessions, issued in order (`event::new_id`). An id that is no ULID is
/// never older.
fn older(session: &str, last: &str) -> bool {
    let id = ulid::Ulid::from_string;
    matches!((id(session), id(last)), (Ok(s), Ok(l)) if s < l)
}

/// The transition table: `None` refuses the move, `Some(None)` forgets the agent.
pub fn next(now: Option<&Presence>, m: &Move) -> Option<Option<Presence>> {
    use Presence::{Away, Up};
    Some(match (now, m) {
        (
            now,
            Move::Up {
                host,
                kind,
                pane,
                state,
                session,
                at,
            },
        ) => {
            let (old, last) = match now {
                Some(Up(a)) => (Some(a), a.session.as_str()),
                Some(Away { last_session, .. }) => (None, last_session.as_str()),
                None => (None, ""),
            };
            if older(session, last) {
                return None;
            }
            // A re-up (host or herdr restart) keeps what the entry already knows.
            let working = *state == AgentState::Working;
            Some(Up(Agent {
                host: host.to_string(),
                kind: kind
                    .map(str::to_string)
                    .or_else(|| old.and_then(|a| a.kind.clone())),
                pane: pane.map(str::to_string),
                state: *state,
                since: match old {
                    Some(a) if a.state == *state => a.since,
                    _ => *at,
                },
                worked: working
                    .then_some(*at)
                    .or_else(|| old.and_then(|a| a.worked)),
                finished: (!working)
                    .then(|| {
                        (*state == AgentState::Done)
                            .then_some(*at)
                            .or_else(|| old.and_then(|a| a.finished))
                    })
                    .flatten(),
                usage: old.and_then(|a| a.usage.clone()),
                session: session.to_string(),
            }))
        }
        (Some(Up(a)), Move::Run { session, state, at }) if same(a, *session) => {
            let mut a = a.clone();
            match state {
                AgentState::Working => {
                    a.worked = Some(*at);
                    a.finished = None;
                }
                AgentState::Done => a.finished = Some(*at),
                _ => {}
            }
            if a.state != *state {
                a.state = *state;
                a.since = *at;
            }
            Some(Up(a))
        }
        (Some(Up(a)), Move::Usage { session, usage }) if same(a, *session) => Some(Up(Agent {
            usage: Some(usage.clone()),
            ..a.clone()
        })),
        (Some(Up(a)), Move::Down { session, left, at }) if same(a, *session) => Some(Away {
            since: *at,
            returning: *left,
            last_session: a.session.clone(),
        }),
        (Some(Away { since, .. }), Move::Expire { now }) if *now - *since > AWAY_KEPT => None,
        _ => return None,
    })
}

/// Every agent's presence. The map-like readers see the agents that are up; `away_since` and
/// `returning` read the others.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "Wire", into = "Wire")]
pub struct Agents(BTreeMap<String, Presence>);

/// What `/state` shows: three maps, as before presence was one value.
#[derive(Default, Serialize, Deserialize, JsonSchema)]
pub struct Wire {
    #[serde(default)]
    agents: BTreeMap<String, Agent>,
    /// When each agent that is not up went down (`agent.down`), kept 24 h: a tell to it goes to
    /// the coordinator `GONE_AFTER` later, never on a listing flap.
    #[serde(default)]
    gone: BTreeMap<String, DateTime<Utc>>,
    /// The away agents that left their pane and may return.
    #[serde(default)]
    left_pane: BTreeMap<String, DateTime<Utc>>,
}

impl From<Wire> for Agents {
    fn from(w: Wire) -> Self {
        let mut map = BTreeMap::new();
        for (id, since) in w.gone {
            let away = Presence::Away {
                since,
                returning: w.left_pane.contains_key(&id),
                last_session: String::new(),
            };
            map.insert(id, away);
        }
        map.extend(w.agents.into_iter().map(|(id, a)| (id, Presence::Up(a))));
        Agents(map)
    }
}

impl From<Agents> for Wire {
    fn from(a: Agents) -> Self {
        let mut w = Wire::default();
        for (id, p) in a.0 {
            match p {
                Presence::Up(a) => {
                    w.agents.insert(id, a);
                }
                Presence::Away {
                    since, returning, ..
                } => {
                    if returning {
                        w.left_pane.insert(id.clone(), since);
                    }
                    w.gone.insert(id, since);
                }
            }
        }
        w
    }
}

type Entry<'a> = (&'a String, &'a Presence);

/// The up agents, in id order.
pub type Iter<'a> = std::iter::FilterMap<
    std::collections::btree_map::Iter<'a, String, Presence>,
    fn(Entry<'a>) -> Option<(&'a String, &'a Agent)>,
>;

fn up<'a>((id, p): Entry<'a>) -> Option<(&'a String, &'a Agent)> {
    match p {
        Presence::Up(a) => Some((id, a)),
        Presence::Away { .. } => None,
    }
}

impl Agents {
    /// Moves, or changes nothing and says so.
    pub(crate) fn apply(&mut self, id: &str, m: Move) -> bool {
        match next(self.0.get(id), &m) {
            Some(Some(p)) => {
                self.0.insert(id.to_string(), p);
                true
            }
            Some(None) => {
                self.0.remove(id);
                true
            }
            None => false,
        }
    }

    pub(crate) fn expire(&mut self, now: DateTime<Utc>) {
        self.0
            .retain(|_, p| next(Some(p), &Move::Expire { now }) != Some(None));
    }

    pub fn get(&self, id: &str) -> Option<&Agent> {
        match self.0.get(id) {
            Some(Presence::Up(a)) => Some(a),
            _ => None,
        }
    }

    pub fn contains_key(&self, id: &str) -> bool {
        self.get(id).is_some()
    }

    pub fn iter(&self) -> Iter<'_> {
        self.0.iter().filter_map(up)
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.iter().map(|(id, _)| id)
    }

    pub fn values(&self) -> impl Iterator<Item = &Agent> {
        self.iter().map(|(_, a)| a)
    }

    pub fn len(&self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    /// When an agent that is not up went down.
    pub fn away_since(&self, id: &str) -> Option<DateTime<Utc>> {
        match self.0.get(id) {
            Some(Presence::Away { since, .. }) => Some(*since),
            _ => None,
        }
    }

    pub fn away_ids(&self) -> impl Iterator<Item = &String> {
        self.0
            .iter()
            .filter(|(_, p)| matches!(p, Presence::Away { .. }))
            .map(|(id, _)| id)
    }

    pub fn returning(&self, id: &str) -> bool {
        matches!(
            self.0.get(id),
            Some(Presence::Away {
                returning: true,
                ..
            })
        )
    }
}

impl std::ops::Index<&str> for Agents {
    type Output = Agent;
    fn index(&self, id: &str) -> &Agent {
        self.get(id).expect("agent is up")
    }
}

impl<'a> IntoIterator for &'a Agents {
    type Item = (&'a String, &'a Agent);
    type IntoIter = Iter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Fixtures only: the product writes through `apply`.
#[cfg(test)]
impl Agents {
    pub(crate) fn insert(&mut self, id: String, a: Agent) {
        self.0.insert(id, Presence::Up(a));
    }

    pub(crate) fn insert_away(&mut self, id: String, since: DateTime<Utc>) {
        self.0.insert(
            id,
            Presence::Away {
                since,
                returning: false,
                last_session: String::new(),
            },
        );
    }

    pub(crate) fn get_mut(&mut self, id: &str) -> Option<&mut Agent> {
        match self.0.get_mut(id) {
            Some(Presence::Up(a)) => Some(a),
            _ => None,
        }
    }

    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut Agent> {
        self.0.values_mut().filter_map(|p| match p {
            Presence::Up(a) => Some(a),
            Presence::Away { .. } => None,
        })
    }

    pub(crate) fn remove(&mut self, id: &str) -> Option<Agent> {
        match self.0.remove(id) {
            Some(Presence::Up(a)) => Some(a),
            _ => None,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_000_000 + s, 0).unwrap()
    }

    #[test]
    fn a_respawn_is_requested_not_dead_and_an_old_retire_is_not_this_lifes() {
        let now = t(100_000);
        let a = "agent:h/s/a";
        let mut s = State::default();
        let spawn = |since, result: Option<serde_json::Value>| {
            serde_json::from_value::<crate::state::Spawn>(serde_json::json!({
                "request": {
                    "name": "a", "agent": a, "host": "h", "session": "s", "repo": "r",
                    "branch": "b", "profile": "p", "brief": "x", "why": "t"
                },
                "by": "human:x", "project": "p", "since": since, "result": result
            }))
            .unwrap()
        };
        assert_eq!(s.life(a, now), Life::Unknown);
        s.agents
            .insert_away(a.into(), now - chrono::Duration::minutes(5));
        assert_eq!(s.life(a, now), Life::Down);
        s.agents.insert_away(a.into(), now - DOWN_FOR);
        assert_eq!(s.life(a, now), Life::Gone);
        s.spawns.insert("sp".into(), spawn(t(50), None));
        assert_eq!(s.life(a, now), Life::Requested { at: t(50) });
        s.spawns.insert("sp".into(), spawn(now, None));
        assert_eq!(crate::sweep::dead_for(&s, a, now), None);
        assert_eq!(crate::doctor::escalate(&s, a), None);
    }

    #[test]
    fn the_earlier_of_two_births_in_one_millisecond_is_older() {
        let id = || crate::event::new_id();
        let ids: Vec<String> = (0..50).map(|_| id()).collect();
        assert!(ids.is_sorted(), "ids are issued in order");
        let now = after(None, up("01BBBBBBBBBB0000000000000B"));
        let late = up("01BBBBBBBBBB0000000000000A");
        assert!(next(now.as_ref(), &late).is_none());
    }

    #[test]
    fn a_lowercase_older_id_is_still_older() {
        let now = after(None, up("01BBBBBBBBBBBBBBBBBBBBBBBB"));
        let late = up("01aaaaaaaaaaaaaaaaaaaaaaaa");
        assert!(next(now.as_ref(), &late).is_none());
    }

    #[test]
    fn an_older_open_request_does_not_make_a_newer_answered_one_requested() {
        let a = "agent:h/s/a";
        let mut s = State::default();
        let spawn = |since, result: Option<serde_json::Value>| {
            serde_json::from_value::<crate::state::Spawn>(serde_json::json!({
                "request": {
                    "name": "a", "agent": a, "host": "h", "session": "s", "repo": "r",
                    "branch": "b", "profile": "p", "brief": "x", "why": "t"
                },
                "by": "human:x", "project": "p", "since": since, "result": result
            }))
            .unwrap()
        };
        s.spawns.insert("old".into(), spawn(t(1), None));
        let failed = serde_json::json!({ "agent": a, "ok": false });
        s.spawns.insert("new".into(), spawn(t(2), Some(failed)));
        assert_eq!(s.life(a, t(3)), Life::Unknown);
        // Its caches and trees stay in use while the older request is open.
        assert!(crate::cache::in_use(&s, a));
        assert_eq!(crate::sweep::dead_for(&s, a, t(3)), None);
    }

    fn up(session: &str) -> Move<'_> {
        Move::Up {
            host: "h",
            kind: None,
            pane: None,
            state: AgentState::Idle,
            session,
            at: t(0),
        }
    }

    fn after(from: Option<&Presence>, m: Move) -> Option<Presence> {
        next(from, &m).expect("legal").filter(|_| true)
    }

    /// ULIDs, oldest first.
    const A: &str = "01AAAAAAAAAAAAAAAAAAAAAAAA";
    const B: &str = "01BBBBBBBBBBBBBBBBBBBBBBBB";
    const C: &str = "01CCCCCCCCCCCCCCCCCCCCCCCC";

    /// Every presence with every move, against the list of the legal ones.
    #[test]
    fn only_the_listed_moves_are_legal() {
        let is_up = after(None, up(B));
        let away = after(
            is_up.as_ref(),
            Move::Down {
                session: None,
                left: false,
                at: t(1),
            },
        );
        let states = [None, is_up, away];
        let usage = Usage {
            rss_kb: None,
            cpu_pct: None,
            procs: None,
            cwd: None,
            ts: t(2),
        };
        let moves = || {
            let mut all = Vec::new();
            for (name, session) in [("A", A), ("B", B), ("C", C)] {
                all.push((format!("up {name}"), up(session)));
            }
            for (name, session) in [("none", None), ("A", Some(A)), ("B", Some(B))] {
                all.push((
                    format!("run {name}"),
                    Move::Run {
                        session,
                        state: AgentState::Working,
                        at: t(2),
                    },
                ));
                all.push((
                    format!("usage {name}"),
                    Move::Usage {
                        session,
                        usage: usage.clone(),
                    },
                ));
                all.push((
                    format!("down {name}"),
                    Move::Down {
                        session,
                        left: true,
                        at: t(2),
                    },
                ));
            }
            all.push(("expire early".into(), Move::Expire { now: t(3) }));
            all.push(("expire late".into(), Move::Expire { now: t(90_000) }));
            all
        };
        let legal: &[&[&str]] = &[
            &["up A", "up B", "up C"],
            &[
                "up B",
                "up C",
                "run none",
                "usage none",
                "down none",
                "run B",
                "usage B",
                "down B",
            ],
            &["up B", "up C", "expire late"],
        ];
        for (state, want) in states.iter().zip(legal) {
            let got: Vec<String> = moves()
                .into_iter()
                .filter(|(_, m)| next(state.as_ref(), m).is_some())
                .map(|(n, _)| n)
                .collect();
            assert_eq!(&got, want, "from {state:?}");
        }
    }

    #[test]
    fn a_re_up_keeps_the_stretch_and_the_last_work() {
        let a = after(None, up("A"));
        let a = after(
            a.as_ref(),
            Move::Run {
                session: None,
                state: AgentState::Working,
                at: t(1),
            },
        );
        let Some(Presence::Up(a)) = after(
            a.as_ref(),
            Move::Up {
                host: "h",
                kind: None,
                pane: None,
                state: AgentState::Working,
                session: "B",
                at: t(9),
            },
        ) else {
            panic!("up");
        };
        assert_eq!(
            (a.since, a.worked, a.session.as_str()),
            (t(1), Some(t(9)), "B")
        );
    }
}
