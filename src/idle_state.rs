//! What one up agent's idle episode has already said to its lead (#642).
//!
//! `Ring`: `Quiet -> Idle | Held{n}`, back to `Quiet` when the agent works, changes state or
//! goes down (`Episode` itself is dropped with the incarnation). Asking to retire is not kept
//! here: it is the `Retire` of `retire_state`. `finished` is derived, not stored.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "ring", rename_all = "snake_case")]
pub enum Ring {
    #[default]
    Quiet,
    Idle {
        at: DateTime<Utc>,
    },
    /// The same `HELD` text rung `n` times in a row: the host backs off.
    Held {
        text: String,
        n: u32,
        at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, Copy)]
pub enum RingEvent<'a> {
    HostIdle {
        at: DateTime<Utc>,
    },
    HostHeld {
        at: DateTime<Utc>,
        text: &'a str,
    },
    /// The agent works or changes state.
    Reset,
}

impl Ring {
    /// The transition table; `None`: not a legal move, nothing changes. Whether the host's ring
    /// is about this stretch of an up agent is the writer's guard (`State::apply`).
    pub fn next(&self, e: RingEvent) -> Option<Ring> {
        match (self, e) {
            (_, RingEvent::HostIdle { at }) => Some(Ring::Idle { at }),
            (Ring::Held { text: t, n, .. }, RingEvent::HostHeld { at, text }) if t == text => {
                Some(Ring::Held {
                    text: t.clone(),
                    n: n.saturating_add(1),
                    at,
                })
            }
            (_, RingEvent::HostHeld { at, text }) => Some(Ring::Held {
                text: text.into(),
                n: 1,
                at,
            }),
            (Ring::Idle { .. } | Ring::Held { .. }, RingEvent::Reset) => Some(Ring::Quiet),
            (Ring::Quiet, RingEvent::Reset) => None,
        }
    }

    /// When the host last rang, if the ring still stands.
    pub fn at(&self) -> Option<DateTime<Utc>> {
        match self {
            Ring::Quiet => None,
            Ring::Idle { at } | Ring::Held { at, .. } => Some(*at),
        }
    }
}

/// One incarnation of an agent: gone with `agent.down` or a new one.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Episode {
    #[serde(default)]
    ring: Ring,
    /// Rung `IDLE` since it came up: a standing lead is asked once.
    #[serde(default)]
    pub asked_once: bool,
    /// When the host said it runs with no spawn record; said once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmanaged: Option<DateTime<Utc>>,
}

impl Episode {
    pub fn ring(&self) -> &Ring {
        &self.ring
    }

    /// The only writer of the ring. A standing lead (`lead`) already asked is not rung `IDLE`.
    pub fn apply(&mut self, e: RingEvent, lead: bool) -> bool {
        let idle = matches!(e, RingEvent::HostIdle { .. });
        if idle && lead && self.asked_once {
            return false;
        }
        let Some(next) = self.ring.next(e) else {
            return false;
        };
        self.ring = next;
        self.asked_once |= idle;
        true
    }
}

/// Suffix of the `idle_rung` key of an `UNMANAGED` ring.
const UNMANAGED_KEY: &str = "#unmanaged";

// `State.idle` on the wire, phase one of two (#642): the old three fields are written, so an
// older peer and a rollback read them; `idle` is read and not written yet. `//`, not `///`:
// flattened, a doc comment here would describe the whole `/state`.
#[derive(Default, Serialize, Deserialize, JsonSchema)]
pub struct Wire {
    /// When the host last rang an agent's lead `IDLE`/`HELD` (key: the agent id) or `UNMANAGED`
    /// (key: the id + `#unmanaged`).
    #[serde(default)]
    idle_rung: BTreeMap<String, DateTime<Utc>>,
    /// Agents rung `IDLE` since they came up.
    #[serde(default)]
    lead_idled: BTreeSet<String>,
    /// The last `HELD` text rung per agent and how many times in a row.
    #[serde(default)]
    held_streak: BTreeMap<String, (String, u32)>,
    #[serde(default, skip_serializing)]
    idle: Option<BTreeMap<String, Episode>>,
}

pub mod wire {
    use super::*;

    pub fn serialize<S: Serializer>(
        idle: &BTreeMap<String, Episode>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        let mut w = Wire::default();
        for (id, e) in idle {
            if let Some(at) = e.ring.at() {
                w.idle_rung.insert(id.clone(), at);
            }
            if let Ring::Held { text, n, .. } = &e.ring {
                w.held_streak.insert(id.clone(), (text.clone(), *n));
            }
            if e.asked_once {
                w.lead_idled.insert(id.clone());
            }
            if let Some(at) = e.unmanaged {
                w.idle_rung.insert(format!("{id}{UNMANAGED_KEY}"), at);
            }
        }
        w.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<String, Episode>, D::Error> {
        let mut w = Wire::deserialize(d)?;
        if let Some(idle) = w.idle {
            return Ok(idle);
        }
        let mut out: BTreeMap<String, Episode> = BTreeMap::new();
        for (key, at) in w.idle_rung {
            if let Some(id) = key.strip_suffix(UNMANAGED_KEY) {
                out.entry(id.into()).or_default().unmanaged = Some(at);
                continue;
            }
            let ring = match w.held_streak.remove(&key) {
                Some((text, n)) => Ring::Held { text, n, at },
                None => Ring::Idle { at },
            };
            out.entry(key).or_default().ring = ring;
        }
        for id in w.lead_idled {
            out.entry(id).or_default().asked_once = true;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_old_wire_shape_is_read_and_written_and_the_new_one_read() {
        #[derive(Serialize, Deserialize)]
        struct Holder {
            #[serde(flatten, with = "wire")]
            idle: BTreeMap<String, Episode>,
        }
        let old = serde_json::json!({
            "idle_rung": {
                "a": "2026-11-22T10:00:00Z",
                "b": "2026-11-22T10:00:00Z",
                "a#unmanaged": "2026-11-22T09:00:00Z",
            },
            "lead_idled": ["b", "c"],
            "held_streak": {"a": ["a: held: x", 3]},
        });
        let h: Holder = serde_json::from_value(old.clone()).unwrap();
        assert!(matches!(h.idle["a"].ring, Ring::Held { n: 3, .. }));
        assert!(h.idle["a"].unmanaged.is_some() && !h.idle["a"].asked_once);
        assert!(matches!(h.idle["b"].ring, Ring::Idle { .. }) && h.idle["b"].asked_once);
        assert_eq!(h.idle["c"].ring, Ring::Quiet);
        assert_eq!(serde_json::to_value(&h).unwrap(), old);
        let new: Holder = serde_json::from_value(serde_json::json!({
            "idle": {"a": {"ring": {"ring": "idle", "at": "2026-11-22T10:00:00Z"}}},
        }))
        .unwrap();
        assert!(matches!(new.idle["a"].ring, Ring::Idle { .. }));
    }

    #[test]
    fn the_table() {
        let t: DateTime<Utc> = "2026-11-22T10:00:00Z".parse().unwrap();
        let held = |text: &str, n| Ring::Held {
            text: text.into(),
            n,
            at: t,
        };
        let states = [Ring::Quiet, Ring::Idle { at: t }, held("x", 2)];
        let events = [
            RingEvent::HostIdle { at: t },
            RingEvent::HostHeld { at: t, text: "x" },
            RingEvent::HostHeld { at: t, text: "y" },
            RingEvent::Reset,
        ];
        let got: Vec<Vec<Option<Ring>>> = states
            .iter()
            .map(|s| events.iter().map(|e| s.next(*e)).collect())
            .collect();
        let idle = Some(Ring::Idle { at: t });
        let quiet = Some(Ring::Quiet);
        assert_eq!(
            got,
            [
                [idle.clone(), Some(held("x", 1)), Some(held("y", 1)), None],
                [
                    idle.clone(),
                    Some(held("x", 1)),
                    Some(held("y", 1)),
                    quiet.clone()
                ],
                [idle, Some(held("x", 3)), Some(held("y", 1)), quiet],
            ]
        );
    }

    #[test]
    fn a_lead_is_rung_idle_once_per_incarnation() {
        let at = Utc::now();
        let mut e = Episode::default();
        assert!(e.apply(RingEvent::HostIdle { at }, true));
        assert!(e.apply(RingEvent::Reset, true));
        assert!(!e.apply(RingEvent::HostIdle { at }, true), "already asked");
        assert_eq!(*e.ring(), Ring::Quiet);
        assert!(e.apply(RingEvent::HostHeld { at, text: "w" }, true));
    }
}
