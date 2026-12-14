//! Idle agents are rung, not just listed: `[idle]` in fleet.toml. The decisions are pure
//! (`due`); `spawn::idle` runs them against the log.

/// `retire.requested.rule` of a retire the idle policy asks for.
pub const AUTO_RETIRE_RULE: &str = "idle.auto_retire";

use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;

use crate::doctor::{escalate, held, worktree_of};
use crate::event::{AgentState, Level};
use crate::spawn::short;
use crate::state::{State, UNMANAGED_KEY};
use crate::ui::ago;

/// `[idle]` in fleet.toml.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// Minutes an agent may sit not working before its lead is rung `IDLE`/`HELD`; rung again
    /// every twice that while it stays so (`HELD` with unchanged text backs off, see `HELD_CAP`).
    pub stale_min: u64,
    /// Retire an agent that reported MERGED (or whose tasks all ended) and idled `RETIRE_AFTER`.
    pub auto_retire: bool,
    /// Agents never rung or retired: a name, or the basename of the worktree they work in.
    pub exempt: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            stale_min: 20,
            auto_retire: false,
            exempt: Vec::new(),
        }
    }
}

/// A finished agent idle this long is retired when `auto_retire` is on.
pub const RETIRE_AFTER: Duration = Duration::minutes(10);

/// The longest gap between two identical `HELD` rings (never below the plain `2 x stale_min`).
pub const HELD_CAP: Duration = Duration::hours(8);

#[derive(Debug, Clone, PartialEq)]
pub enum Act {
    /// A tell to `to`: `IDLE`, `HELD` or `UNMANAGED`.
    Ring {
        to: String,
        kind: &'static str,
        text: String,
    },
    /// `retire.requested` for the agent.
    Retire,
}

/// Whether its lead told it something it has not reported on since.
pub fn told_unanswered(s: &State, id: &str, a: &crate::state::Agent) -> bool {
    s.told
        .get(id)
        .is_some_and(|t| *t > s.reports.get(id).map_or(a.since, |r| r.since))
}

/// What this host owes now, as `(agent, act)`. `cfg` gives an agent's config (its repo's
/// `[idle]`, else the default).
pub fn due(
    s: &State,
    host: &str,
    now: DateTime<Utc>,
    cfg: &dyn Fn(&str) -> Config,
) -> Vec<(String, Act)> {
    let mut out = Vec::new();
    for (id, a) in &s.agents {
        if a.host != host || a.state == AgentState::Working {
            continue;
        }
        let c = cfg(id);
        let wt = worktree_of(s, a)
            .map(|(_, w)| w.state.path.clone())
            .or_else(|| s.first_cwd.get(id).cloned());
        let base = wt
            .as_deref()
            .and_then(|p| p.trim_end_matches('/').rsplit('/').next());
        if c.exempt
            .iter()
            .any(|e| e == short(id) || Some(e.as_str()) == base)
        {
            continue;
        }
        let lead = escalate(s, id).map(str::to_string);
        let sp = crate::spawn::find_spawn(s, id);
        if sp.is_none()
            && let Some(to) = &lead
            && !s.idle_rung.contains_key(&format!("{id}{UNMANAGED_KEY}"))
        {
            let wt = wt.clone().unwrap_or_else(|| "?".into());
            out.push((
                id.clone(),
                Act::Ring {
                    to: to.clone(),
                    kind: "UNMANAGED",
                    text: format!("{} runs with no spawn record, in {wt}", short(id)),
                },
            ));
        }
        let idle = now - a.since;
        let level = s.roles.get(id).map(|r| r.level);
        let is_lead = matches!(level, Some(Level::DomainLead | Level::RootCoordinator));
        // A lead is not finished while anyone it leads is up; a standing lead never is (#201, #288).
        let leads_live = !s.reports(id).is_empty();
        let report = s
            .reports
            .get(id)
            .filter(|r| a.worked.is_none_or(|w| r.since >= w));
        let mine: Vec<_> = s
            .tasks
            .values()
            .filter(|t| t.owner.as_deref() == Some(id))
            .collect();
        // Every task it owns ended, or it reported MERGED since it last worked. A DONE alone is
        // not enough: agents send it for one step of a job (#352). A tell from its lead since
        // then is new work: the report no longer stands.
        let since = a.worked.or(report.map(|r| r.since)).unwrap_or(a.since);
        // Only the agent's own next report answers a tell, not its working again: the unfiltered
        // last report (the agent's last `msg.sent`), else when it came up.
        let told = told_unanswered(s, id, a);
        let finished = !told
            && (report.is_some_and(|r| r.kind == "MERGED")
                || (!mine.is_empty() && mine.iter().all(|t| t.state.is_terminal())));
        // A retire is asked once per stretch since it last worked, not per state flip.
        if c.auto_retire
            && finished
            && !is_lead
            && !leads_live
            && idle >= RETIRE_AFTER
            && sp.is_some()
        {
            let asked: Vec<_> = s
                .retires
                .values()
                .filter(|r| r.request.agent == *id && r.since >= since)
                .collect();
            // Asked once per idle stretch; while it still runs, ring nobody either.
            if asked.is_empty() {
                out.push((id.clone(), Act::Retire));
            }
            if asked.is_empty() || asked.iter().any(|r| r.open()) {
                continue;
            }
        }
        // ponytail: 0 would ring every tick; 1 min is the floor.
        let stale = Duration::minutes(c.stale_min.clamp(1, 1_000_000) as i64);
        let Some(to) = lead else { continue };
        if idle < stale {
            continue;
        }
        let name = short(id);
        let held = held(s, id);
        // An IDLE nobody can act on is not sent: a lead whose report is working waits on it
        // (#239), and a pane the fleet neither spawned nor gave a role is a person's own session
        // (#229; UNMANAGED above names it once). A declared wait still rings HELD.
        let leads_working = s.reports(id).into_iter().any(|r| {
            s.agents
                .get(r.as_str())
                .is_some_and(|b| b.state == AgentState::Working)
        });
        if held.is_none() && (leads_working || (sp.is_none() && level.is_none())) {
            continue;
        }
        // An agent stopped on its account waits on a login, not on work: never "retire?"
        // (#460). A declared wait still rings HELD: its stuck cause is `Held`, so no ACCOUNT.
        if held.is_none() && s.stopped_on_account(id) {
            continue;
        }
        // A standing lead idles on purpose: asked once since it came up, and never "retire?".
        if is_lead && held.is_none() && s.lead_idled.contains(id) {
            continue;
        }
        // A wait that does not change is not news: the same HELD text backs off, 2x, 4x, 8x the
        // base gap, up to `HELD_CAP`. New text, or the agent working, starts over.
        let gap = match (&held, s.held_streak.get(id)) {
            (Some(h), Some((t, n))) if *t == format!("{name}: {h}") => {
                (stale * 2 * 2i32.saturating_pow(n.saturating_sub(1).min(16)))
                    .min(HELD_CAP.max(stale * 2))
            }
            _ => stale * 2,
        };
        if s.idle_rung.get(id).is_some_and(|t| now - *t < gap) {
            continue;
        }
        let (kind, text) = match held {
            Some(h) => ("HELD", format!("{name}: {h}")),
            None => {
                let what = report.map_or_else(
                    || {
                        s.tasks
                            .values()
                            .find(|t| t.owner.as_deref() == Some(id) && !t.state.is_terminal())
                            .map_or("no report".to_string(), |t| t.title.clone())
                    },
                    |r| format!("{} {}", r.kind, r.text),
                );
                (
                    "IDLE",
                    if is_lead {
                        format!("{name} {}: {what}", ago(now, a.since))
                    } else {
                        format!("{name} {}: {what} — retire?", ago(now, a.since))
                    },
                )
            }
        };
        // An earlier ring still queued or unread already says it: no identical copy that would
        // expire into its own DEADLETTER (#269). A HELD with new text is news.
        let pending = s
            .msgs()
            .values()
            .chain(s.unread().values().map(|u| &u.msg))
            .any(|m| {
                m.to == to
                    && m.kind == kind
                    && m.reference == *id
                    && (kind == "IDLE" || m.text == text)
            });
        if pending {
            continue;
        }
        out.push((id.clone(), Act::Ring { to, kind, text }));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{Agent, Report};

    fn t0() -> DateTime<Utc> {
        "2026-11-22T10:00:00Z".parse().unwrap()
    }

    fn state() -> State {
        let mut s = State::default();
        for id in ["agent:h/s/a", "agent:h/s/lead"] {
            s.agents.insert(
                id.into(),
                Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                    since: t0(),
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        }
        s.roles.insert(
            "agent:h/s/a".into(),
            crate::state::Role {
                level: crate::event::Level::Implementer,
                lead: Some("agent:h/s/lead".into()),
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        s
    }

    fn spawned(s: &mut State, id: &str) {
        let req: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": id, "host": "h", "session": "s", "repo": "o/r",
            "branch": "b", "profile": "p", "brief": "", "why": "t"
        }))
        .unwrap();
        s.spawns.insert(
            "sp".into(),
            crate::state::Spawn {
                request: req,
                by: "agent:h/s/lead".into(),
                project: "p".into(),
                result: None,
                since: t0(),
                answered: None,
            },
        );
    }

    fn acts(s: &State, mins: i64, c: Config) -> Vec<(String, Act)> {
        due(s, "h", t0() + Duration::minutes(mins), &|_| c.clone())
            .into_iter()
            .filter(|(id, _)| id == "agent:h/s/a")
            .collect()
    }

    #[test]
    fn an_agent_idle_past_stale_min_rings_its_lead_then_every_twice_that() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        assert!(acts(&s, 19, Config::default()).is_empty());
        let got = acts(&s, 20, Config::default());
        let Act::Ring { to, kind, text } = &got[0].1 else {
            panic!("{got:?}")
        };
        assert_eq!((to.as_str(), *kind), ("agent:h/s/lead", "IDLE"));
        assert!(text.contains("retire?") && text.starts_with("a "), "{text}");
        // rung at +20: not again until +60
        s.idle_rung
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(20));
        assert!(acts(&s, 59, Config::default()).is_empty());
        assert_eq!(acts(&s, 60, Config::default()).len(), 1);
    }

    /// #460: an agent stopped by a login or billing problem is not finished: no "retire?"
    /// while its `account` signal stands; once it works again it is judged as before.
    #[test]
    fn an_agent_stopped_on_its_account_gets_no_idle() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.signals.insert(
            "agent:h/s/a".into(),
            crate::state::Signal {
                signal: "account".into(),
                detail: Some("authentication_failed".into()),
                program: "claude".into(),
                since: t0(),
            },
        );
        assert!(s.stopped_on_account("agent:h/s/a"));
        assert!(acts(&s, 60, Config::default()).is_empty());
        // Worked since the signal: the stop is over.
        s.agents.get_mut("agent:h/s/a").unwrap().worked = Some(t0() + Duration::minutes(1));
        assert!(!s.stopped_on_account("agent:h/s/a"));
        s.signals.get_mut("agent:h/s/a").unwrap().signal = "rate_limit".into();
        s.agents.get_mut("agent:h/s/a").unwrap().worked = None;
        assert!(!s.stopped_on_account("agent:h/s/a"), "another signal");
        assert_eq!(acts(&s, 60, Config::default()).len(), 1);
    }

    #[test]
    fn an_idle_still_queued_is_not_rung_again() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.idle_rung
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(20));
        s.mail.insert(
            "m1".into(),
            crate::tell::Mail::sent(crate::state::Msg {
                from: "host:h".into(),
                to: "agent:h/s/lead".into(),
                kind: "IDLE".into(),
                reference: "agent:h/s/a".into(),
                text: "a 20m: no report".into(),
                since: t0() + Duration::minutes(20),
            }),
        );
        // Twelve hours of gaps, and still only the queued copy (#269).
        assert!(acts(&s, 12 * 60, Config::default()).is_empty());
        s.mail.clear();
        assert_eq!(acts(&s, 12 * 60, Config::default()).len(), 1);
    }

    #[test]
    fn an_idle_about_an_agent_whose_lead_is_gone_goes_up_the_chain() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        let root = "agent:h/s/root";
        let lead = s.agents["agent:h/s/lead"].clone();
        s.agents.remove("agent:h/s/lead");
        s.agents.insert_away("agent:h/s/lead".into(), t0());
        let ring_to = |s: &State| match &acts(s, 30, Config::default())[..] {
            [(_, Act::Ring { to, .. })] => Some(to.clone()),
            [] => None,
            got => panic!("{got:?}"),
        };
        assert_eq!(
            ring_to(&s).as_deref(),
            Some("agent:h/s/lead"),
            "a gone lead and nobody above: still the recorded lead"
        );
        s.agents.insert(root.into(), lead);
        s.roles.insert(
            root.into(),
            crate::state::Role {
                level: Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        assert_eq!(
            ring_to(&s).as_deref(),
            Some(root),
            "the root, not the dead lead"
        );
        // The dead lead's own live lead comes first (#268).
        let mid = "agent:h/s/mid";
        s.agents.insert(mid.into(), s.agents[root].clone());
        s.roles.insert(
            "agent:h/s/lead".into(),
            crate::state::Role {
                level: Level::DomainLead,
                lead: Some(mid.into()),
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        assert_eq!(ring_to(&s).as_deref(), Some(mid));
    }

    #[test]
    fn the_ring_quotes_the_last_report() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "OPEN".into(),
                reference: String::new(),
                text: "PR 7".into(),
                since: t0(),
            },
        );
        let Act::Ring { text, .. } = &acts(&s, 30, Config::default())[0].1 else {
            panic!()
        };
        assert!(text.contains("OPEN PR 7"), "{text}");
    }

    #[test]
    fn a_working_agent_or_one_with_nobody_to_tell_is_not_rung() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.agents.get_mut("agent:h/s/a").unwrap().state = AgentState::Working;
        assert!(acts(&s, 90, Config::default()).is_empty());
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.roles.clear();
        assert!(acts(&s, 90, Config::default()).is_empty());
    }

    #[test]
    fn a_held_agent_is_rung_as_held_with_the_reason() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        let task = |state| crate::state::Task {
            project: "p".into(),
            title: "T".into(),
            url: None,
            state,
            since: t0(),
            owner: Some("agent:h/s/a".into()),
            lead: None,
            assigned_at: None,
            expect: None,
            blocked_by: Default::default(),
            handoffs: vec![],
        };
        s.tasks
            .insert("t1".into(), task(crate::event::TaskState::Working));
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("t1".into()),
                what: "login for the operator".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "x".into(),
                since: t0(),
            },
        );
        let Act::Ring { kind, text, .. } = &acts(&s, 20, Config::default())[0].1 else {
            panic!()
        };
        assert_eq!(*kind, "HELD");
        assert!(text.contains("login for the operator"), "{text}");
        // #460: a held agent that also stopped on its account still rings HELD.
        s.signals.insert(
            "agent:h/s/a".into(),
            crate::state::Signal {
                signal: "account".into(),
                detail: None,
                program: "claude".into(),
                since: t0(),
            },
        );
        let Act::Ring { kind, .. } = &acts(&s, 20, Config::default())[0].1 else {
            panic!()
        };
        assert_eq!(*kind, "HELD");
    }

    #[test]
    fn an_unchanged_held_backs_off_to_the_cap_and_new_text_starts_over() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.tasks.insert(
            "t1".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Working,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        let blocker = |what: &str| crate::state::Blocker {
            task: Some("t1".into()),
            what: what.into(),
            owner: None,
            unblocks_when: None,
            pid: None,
            started: None,
            by: "x".into(),
            since: t0(),
        };
        s.blockers
            .insert("b1".into(), blocker("waits the operator"));
        let held_text = "a: held: waits the operator";
        // Ring n at `at`; the next is due `gap` later, not a minute before.
        let mut at = 20;
        for (n, gap) in [(1, 40), (2, 80), (3, 160), (4, 320), (5, 480), (6, 480)] {
            s.idle_rung
                .insert("agent:h/s/a".into(), t0() + Duration::minutes(at));
            s.held_streak
                .insert("agent:h/s/a".into(), (held_text.into(), n));
            assert!(
                acts(&s, at + gap - 1, Config::default()).is_empty(),
                "n={n}"
            );
            assert_eq!(acts(&s, at + gap, Config::default()).len(), 1, "n={n}");
            at += gap;
        }
        // The blocker text changes: back to the base gap.
        s.blockers.insert("b1".into(), blocker("waits for the key"));
        s.idle_rung
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(at));
        assert_eq!(acts(&s, at + 40, Config::default()).len(), 1);
    }

    #[test]
    fn the_held_cap_never_undercuts_the_plain_gap() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("t1".into()),
                what: "x".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "x".into(),
                since: t0(),
            },
        );
        s.tasks.insert(
            "t1".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Working,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        // stale_min 300: plain gap 600 min > the 8 h cap
        let c = Config {
            stale_min: 300,
            ..Config::default()
        };
        s.idle_rung
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(300));
        s.held_streak
            .insert("agent:h/s/a".into(), ("a: held: x".into(), 5));
        assert!(acts(&s, 300 + 599, c.clone()).is_empty());
        assert_eq!(acts(&s, 300 + 600, c).len(), 1);
    }

    #[test]
    fn a_tell_from_the_lead_after_the_merged_cancels_the_retire() {
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "audit".into(),
                since: t0(),
            },
        );
        // told before the MERGED: still finished
        s.told
            .insert("agent:h/s/a".into(), t0() - Duration::minutes(1));
        assert_eq!(acts(&s, 10, on.clone())[0].1, Act::Retire);
        // told after it (new work): not finished, so no retire; the ring still quotes the MERGED
        s.told
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(2));
        assert!(
            !acts(&s, 30, on.clone())
                .iter()
                .any(|(_, a)| *a == Act::Retire)
        );
        // the same when it finished by its tasks ending, with no report at all
        s.reports.clear();
        s.tasks.insert(
            "t1".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Completed,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        assert!(!acts(&s, 30, on).iter().any(|(_, a)| *a == Act::Retire));
    }

    #[test]
    fn working_after_the_leads_tell_does_not_make_the_agent_finished_again() {
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        s.told
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(2));
        s.agents.get_mut("agent:h/s/a").unwrap().worked = Some(t0() + Duration::minutes(3));
        s.tasks.insert(
            "t1".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Completed,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        assert!(!acts(&s, 30, on).iter().any(|(_, a)| *a == Act::Retire));
    }

    #[test]
    fn a_merged_after_the_leads_tell_answers_it() {
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        // worked, was told, then reported MERGED without being seen working again
        s.agents.get_mut("agent:h/s/a").unwrap().worked = Some(t0() - Duration::minutes(5));
        s.told
            .insert("agent:h/s/a".into(), t0() - Duration::minutes(1));
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        assert_eq!(acts(&s, 10, on)[0].1, Act::Retire);
    }

    #[test]
    fn a_finished_agent_idle_ten_minutes_is_retired_only_when_auto_retire_is_on() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "#5".into(),
                since: t0(),
            },
        );
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        assert!(acts(&s, 9, on.clone()).is_empty());
        assert_eq!(acts(&s, 10, on.clone())[0].1, Act::Retire);
        assert!(!matches!(
            acts(&s, 10, Config::default())[..],
            [(_, Act::Retire)]
        ));
        // it worked again after the report: not finished
        s.agents.get_mut("agent:h/s/a").unwrap().worked = Some(t0() + Duration::minutes(1));
        assert!(
            !acts(&s, 30, on.clone())
                .iter()
                .any(|(_, a)| *a == Act::Retire)
        );
    }

    #[test]
    fn a_done_alone_does_not_finish_an_agent_for_auto_retire() {
        // #352: DONE is free text, sent for one step of a job; only MERGED or every owned task
        // ending finishes the agent.
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        let task = |state| crate::state::Task {
            project: "p".into(),
            title: "T".into(),
            url: None,
            state,
            since: t0(),
            owner: Some("agent:h/s/a".into()),
            lead: None,
            assigned_at: None,
            expect: None,
            blocked_by: Default::default(),
            handoffs: vec![],
        };
        s.tasks
            .insert("t1".into(), task(crate::event::TaskState::Working));
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "DONE".into(),
                reference: String::new(),
                text: "test:pg ran".into(),
                since: t0(),
            },
        );
        // not retired; its lead is rung IDLE instead
        let got = acts(&s, 30, retiring());
        assert!(!is_retire(&got));
        assert!(matches!(&got[..], [(_, Act::Ring { kind: "IDLE", .. })]));
        // MERGED finishes it
        merged(&mut s);
        assert_eq!(acts(&s, 10, retiring())[0].1, Act::Retire);
        // so does every task it owns ending, with no report
        s.reports.clear();
        s.tasks
            .insert("t1".into(), task(crate::event::TaskState::Completed));
        assert_eq!(acts(&s, 10, retiring())[0].1, Act::Retire);
    }

    fn merged(s: &mut State) {
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "#5".into(),
                since: t0(),
            },
        );
    }

    fn retiring() -> Config {
        Config {
            auto_retire: true,
            ..Config::default()
        }
    }

    fn is_retire(got: &[(String, Act)]) -> bool {
        got.iter().any(|(_, a)| *a == Act::Retire)
    }

    #[test]
    fn a_standing_lead_is_never_auto_retired() {
        // #288: a root-coordinator stands too, not only a domain-lead (#201).
        for level in [
            crate::event::Level::DomainLead,
            crate::event::Level::RootCoordinator,
        ] {
            let mut s = state();
            spawned(&mut s, "agent:h/s/a");
            merged(&mut s);
            assert!(is_retire(&acts(&s, 30, retiring())), "control: finished");
            s.roles.get_mut("agent:h/s/a").unwrap().level = level;
            assert!(!is_retire(&acts(&s, 30, retiring())), "{level:?}");
        }
    }

    #[test]
    fn a_done_lead_with_a_completed_task_is_not_retired_when_events_fold() {
        use crate::event::{
            ActorKind, AgentRole, AgentUp, Envelope, Known, MsgSent, SpawnRequested, TaskAssigned,
            TaskStateChanged,
        };
        for (level, retired) in [
            (crate::event::Level::Implementer, true),
            (crate::event::Level::DomainLead, false),
            (crate::event::Level::RootCoordinator, false),
        ] {
            let a = "agent:h/s/a";
            let ev = |mins: i64, kind: ActorKind, actor: &str, body: Known, task: Option<&str>| {
                let mut e = Envelope::new(
                    crate::event::Actor {
                        kind,
                        id: actor.into(),
                    },
                    "p",
                    body,
                );
                if let Some(task) = task {
                    e = e.task(task);
                }
                let mut e = e.into_event();
                e.ts = t0() + Duration::minutes(mins);
                e
            };
            let spawn: SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "a", "agent": a, "host": "h", "session": "s", "repo": "o/r",
                "branch": "b", "profile": "p", "brief": "", "why": "t"
            }))
            .unwrap();
            let events: Vec<crate::event::Event> = [
                ev(
                    0,
                    ActorKind::Host,
                    "host:h",
                    Known::AgentUp(AgentUp {
                        agent: a.into(),
                        host: "h".into(),
                        kind: None,
                        pane: None,
                        state: AgentState::Idle,
                    }),
                    None,
                ),
                ev(
                    0,
                    ActorKind::Agent,
                    "agent:h/s/lead",
                    Known::SpawnRequested(Box::new(spawn)),
                    None,
                ),
                ev(
                    1,
                    ActorKind::Agent,
                    a,
                    Known::AgentRole(AgentRole {
                        agent: a.into(),
                        level: Some(level),
                        lead: (level != crate::event::Level::RootCoordinator)
                            .then(|| "agent:h/s/lead".into()),
                        domain: None,
                    }),
                    None,
                ),
                ev(
                    2,
                    ActorKind::Agent,
                    a,
                    Known::TaskAssigned(TaskAssigned {
                        expect: None,
                        agent: a.into(),
                        lead: None,
                    }),
                    Some("task:p/1"),
                ),
                ev(
                    3,
                    ActorKind::Agent,
                    a,
                    Known::TaskState(TaskStateChanged {
                        state: crate::event::TaskState::Completed,
                    }),
                    Some("task:p/1"),
                ),
                ev(
                    4,
                    ActorKind::Agent,
                    a,
                    Known::MsgSent(MsgSent {
                        to: "agent:h/s/lead".into(),
                        kind: "DONE".into(),
                        reference: "o/r#1".into(),
                        text: "done".into(),
                        closes: Vec::new(),
                        group: None,
                    }),
                    None,
                ),
            ]
            .into();
            let s = State::fold(&events);
            assert_eq!(
                s.tasks["task:p/1"].state,
                crate::event::TaskState::Completed,
                "{level:?}"
            );
            assert_eq!(is_retire(&acts(&s, 30, retiring())), retired, "{level:?}");
        }
    }

    #[test]
    fn a_domain_lead_whose_one_task_ended_long_ago_stays() {
        // #201: a domain-lead owned one task, completed days earlier; all-terminal finished it.
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.roles.get_mut("agent:h/s/a").unwrap().level = crate::event::Level::DomainLead;
        s.tasks.insert(
            "t".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Completed,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        assert!(!is_retire(&acts(&s, 600, retiring())));
    }

    #[test]
    fn an_agent_with_a_live_report_is_not_auto_retired() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        merged(&mut s);
        let mut b = s.agents["agent:h/s/a"].clone();
        b.state = AgentState::Working;
        s.agents.insert("agent:h/s/b".into(), b);
        let mut role = s.roles["agent:h/s/a"].clone();
        role.lead = Some("agent:h/s/a".into());
        s.roles.insert("agent:h/s/b".into(), role);
        assert!(!is_retire(&acts(&s, 30, retiring())));
        // its report is down (the role stays): the lead may go
        s.agents.remove("agent:h/s/b");
        assert!(is_retire(&acts(&s, 30, retiring())));
    }

    #[test]
    fn a_lead_whose_report_works_is_not_rung_idle_but_still_rung_held() {
        // #239: o-creator2 idles on purpose while dv-3876b works for it.
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        let mut b = s.agents["agent:h/s/a"].clone();
        b.state = AgentState::Working;
        s.agents.insert("agent:h/s/b".into(), b);
        let mut role = s.roles["agent:h/s/a"].clone();
        role.lead = Some("agent:h/s/a".into());
        s.roles.insert("agent:h/s/b".into(), role);
        assert!(acts(&s, 90, Config::default()).is_empty());
        // a declared wait is still news: HELD, not IDLE
        s.tasks.insert(
            "t1".into(),
            crate::state::Task {
                project: "p".into(),
                title: "T".into(),
                url: None,
                state: crate::event::TaskState::Working,
                since: t0(),
                owner: Some("agent:h/s/a".into()),
                lead: None,
                assigned_at: None,
                expect: None,
                blocked_by: Default::default(),
                handoffs: vec![],
            },
        );
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("t1".into()),
                what: "book review".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "x".into(),
                since: t0(),
            },
        );
        let got = acts(&s, 90, Config::default());
        let [(_, Act::Ring { kind, .. })] = &got[..] else {
            panic!("{got:?}")
        };
        assert_eq!(*kind, "HELD");
        s.blockers.clear();
        // its report stops working: the lead is idle like anyone
        s.agents.get_mut("agent:h/s/b").unwrap().state = AgentState::Idle;
        let got = acts(&s, 90, Config::default());
        let [(_, Act::Ring { kind, .. })] = &got[..] else {
            panic!("{got:?}")
        };
        assert_eq!(*kind, "IDLE");
    }

    #[test]
    fn a_pane_with_no_spawn_record_and_no_role_is_called_unmanaged_once_and_never_idle() {
        // #229: a person's own Claude session in herdr is not a fleet agent.
        let mut s = state();
        s.first_cwd.insert("agent:h/s/a".into(), "/home/me".into());
        s.roles.clear();
        s.roles.insert(
            "agent:h/s/lead".into(),
            crate::state::Role {
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        let got = acts(&s, 90, Config::default());
        let [(_, Act::Ring { kind, .. })] = &got[..] else {
            panic!("{got:?}")
        };
        assert_eq!(*kind, "UNMANAGED");
        s.idle_rung
            .insert(format!("agent:h/s/a{UNMANAGED_KEY}"), t0());
        assert!(acts(&s, 90, Config::default()).is_empty());
        // hand-started but given a role: it joined the fleet, and is rung IDLE
        s.roles.insert(
            "agent:h/s/a".into(),
            crate::state::Role {
                level: crate::event::Level::Implementer,
                lead: Some("agent:h/s/lead".into()),
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        let got = acts(&s, 90, Config::default());
        let [(_, Act::Ring { kind, .. })] = &got[..] else {
            panic!("{got:?}")
        };
        assert_eq!(*kind, "IDLE");
    }

    #[test]
    fn a_domain_lead_is_asked_about_idle_once_and_not_about_retiring() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.roles.get_mut("agent:h/s/a").unwrap().level = crate::event::Level::DomainLead;
        let got = acts(&s, 20, Config::default());
        let Act::Ring { kind, text, .. } = &got[0].1 else {
            panic!("{got:?}")
        };
        assert_eq!(*kind, "IDLE");
        assert!(!text.contains("retire?"), "{text}");
        // however long it idles, or flips state in between, never again
        s.lead_idled.insert("agent:h/s/a".into());
        assert!(acts(&s, 5000, Config::default()).is_empty());
    }

    #[test]
    fn a_terminal_task_finishes_an_agent_and_a_live_one_does_not() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        let task = |state| crate::state::Task {
            project: "p".into(),
            title: "T".into(),
            url: None,
            state,
            since: t0(),
            owner: Some("agent:h/s/a".into()),
            lead: None,
            assigned_at: None,
            expect: None,
            blocked_by: Default::default(),
            handoffs: vec![],
        };
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        s.tasks
            .insert("t".into(), task(crate::event::TaskState::Working));
        assert!(
            !acts(&s, 30, on.clone())
                .iter()
                .any(|(_, a)| *a == Act::Retire)
        );
        s.tasks
            .insert("t".into(), task(crate::event::TaskState::Completed));
        assert_eq!(acts(&s, 30, on)[0].1, Act::Retire);
    }

    #[test]
    fn an_exempt_name_or_worktree_is_never_rung_retired_or_called_unmanaged() {
        let mut s = state();
        s.first_cwd
            .insert("agent:h/s/a".into(), "/w/asa-ads".into());
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        for e in ["a", "asa-ads"] {
            let c = Config {
                auto_retire: true,
                exempt: vec![e.into()],
                ..Config::default()
            };
            assert!(acts(&s, 90, c).is_empty(), "{e}");
        }
        // hand-started, not exempt: still called out
        let c = Config {
            exempt: vec!["other".into()],
            ..Config::default()
        };
        assert!(!acts(&s, 90, c).is_empty());
        // spawned and exempt by name
        spawned(&mut s, "agent:h/s/a");
        let c = Config {
            auto_retire: true,
            exempt: vec!["a".into()],
            ..Config::default()
        };
        assert!(acts(&s, 90, c).is_empty());
    }

    #[test]
    fn stale_min_zero_is_one_minute_not_a_ring_per_tick() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.idle_rung
            .insert("agent:h/s/a".into(), t0() + Duration::minutes(5));
        let zero = Config {
            stale_min: 0,
            ..Config::default()
        };
        assert!(acts(&s, 5, zero.clone()).is_empty());
        assert_eq!(acts(&s, 7, zero).len(), 1);
    }

    #[test]
    fn a_state_flip_does_not_ask_for_another_retire() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        s.retires.insert(
            "r1".into(),
            crate::state::Retire::requested(
                crate::event::RetireRequested {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                },
                "host:h".into(),
                "p".into(),
                t0() + Duration::minutes(10),
                None,
            )
            .answered(crate::event::RetireOutcome::Refused),
        );
        // idle -> done at +15: a.since moves past the retire, the refusal still stands
        s.agents.get_mut("agent:h/s/a").unwrap().since = t0() + Duration::minutes(15);
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        assert!(!acts(&s, 40, on).iter().any(|(_, a)| *a == Act::Retire));
    }

    #[test]
    fn with_no_lead_the_root_coordinator_is_rung() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.roles.clear();
        s.roles.insert(
            "agent:h/s/lead".into(),
            crate::state::Role {
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "x".into(),
                since: t0(),
            },
        );
        let Act::Ring { to, .. } = &acts(&s, 30, Config::default())[0].1 else {
            panic!()
        };
        assert_eq!(to, "agent:h/s/lead");
    }

    #[test]
    fn a_retire_already_asked_for_this_idle_stretch_is_not_asked_again() {
        let mut s = state();
        spawned(&mut s, "agent:h/s/a");
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        s.retires.insert(
            "r1".into(),
            crate::state::Retire::requested(
                crate::event::RetireRequested {
                    agent: "agent:h/s/a".into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                },
                "host:h".into(),
                "p".into(),
                t0() + Duration::minutes(10),
                None,
            ),
        );
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        assert!(!acts(&s, 30, on).iter().any(|(_, a)| *a == Act::Retire));
    }

    #[test]
    fn an_agent_without_a_spawn_record_rings_unmanaged_once_and_is_never_retired() {
        let mut s = state();
        s.first_cwd.insert("agent:h/s/a".into(), "/w/x".into());
        s.reports.insert(
            "agent:h/s/a".into(),
            Report {
                kind: "MERGED".into(),
                reference: String::new(),
                text: "x".into(),
                since: t0(),
            },
        );
        let on = Config {
            auto_retire: true,
            ..Config::default()
        };
        let got = acts(&s, 12, on.clone());
        assert_eq!(got.len(), 1, "{got:?}");
        let Act::Ring { kind, text, .. } = &got[0].1 else {
            panic!()
        };
        assert_eq!(*kind, "UNMANAGED");
        assert!(text.contains("/w/x"), "{text}");
        s.idle_rung
            .insert(format!("agent:h/s/a{UNMANAGED_KEY}"), t0());
        assert!(acts(&s, 12, on).is_empty());
    }
}
