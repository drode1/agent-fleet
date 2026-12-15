//! Slow work is rung, not just listed: `[slow]` in fleet.toml. A task past its expected time
//! rings owner-first (`due`). A blocked task others wait behind (`chains`) and an ask left
//! open (`asks`) ring the root; a stall only a person can clear raises one ask (`escalations`).
//! Once a day the root gets a digest (`digest`). The decisions
//! are pure; the host runs them against the log.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use serde::Deserialize;

use crate::state::State;

/// `[slow]` in fleet.toml.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// Multipliers of the expected duration at which the owner, its lead and the root are rung.
    pub k: [f64; 3],
    /// Minutes a task is expected to take when neither a flag nor the profile's history says.
    pub default_expect: u64,
    /// Minutes a blocker may hold a task that others wait behind before the root hears.
    pub chain_min: u64,
    /// Minutes an ask may stay open before the root hears.
    pub ask_min: u64,
    /// Minutes a stall only a person can clear may hold before the root's host asks (#567).
    pub escalate_min: u64,
    /// Local time (`HH:MM`) of the root's daily digest.
    pub digest_at: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            k: [1.0, 1.5, 2.0],
            default_expect: 60,
            chain_min: 60,
            ask_min: 120,
            escalate_min: 15,
            digest_at: "08:00".into(),
        }
    }
}

impl Config {
    pub fn digest_time(&self) -> Option<NaiveTime> {
        NaiveTime::parse_from_str(&self.digest_at, "%H:%M").ok()
    }
}

/// A tell due now: `SLOW` (ref: the task), `CHAIN` (the blocker), `DECISION` (the ask) or
/// `DIGEST` (`digest:<date>`).
#[derive(Debug, Clone, PartialEq)]
pub struct Notice {
    pub to: String,
    pub kind: &'static str,
    pub reference: String,
    pub text: String,
}

/// The expected duration a spawn carries. The flag wins; without one, the profile's p90
/// minutes-to-done over 14 days; without that history, the project's default.
pub fn resolve(
    events: &[crate::event::Event],
    now: DateTime<Utc>,
    profile: &str,
    flag: Option<u64>,
    cfg: &Config,
) -> crate::event::Expect {
    use crate::event::{Expect, ExpectSource};
    if let Some(seconds) = flag {
        return Expect {
            seconds,
            source: ExpectSource::Flag,
        };
    }
    let card = crate::scorecard::compute(
        events,
        now,
        chrono::Duration::days(14),
        crate::scorecard::By::Profile,
    );
    if let Some(row) = card.rows.iter().find(|r| r.key == profile)
        && row.to_done_min.n > 0
    {
        return Expect {
            seconds: row.to_done_min.p90.max(1).saturating_mul(60),
            source: ExpectSource::ProfileP90,
        };
    }
    Expect {
        seconds: cfg.default_expect.saturating_mul(60),
        source: ExpectSource::Default,
    }
}

fn source(source: crate::event::ExpectSource) -> &'static str {
    match source {
        crate::event::ExpectSource::Flag => "flag",
        crate::event::ExpectSource::ProfileP90 => "profile p90",
        crate::event::ExpectSource::Default => "default",
    }
}

fn text(
    s: &State,
    owner: &str,
    assigned_at: DateTime<Utc>,
    expect: crate::event::Expect,
    now: DateTime<Utc>,
) -> String {
    let state = s
        .agents
        .get(owner)
        .map(|a| format!("{:?}", a.state).to_lowercase())
        .unwrap_or_else(|| "down".into());
    let report = s.reports.get(owner).map_or_else(
        || "no report yet".to_string(),
        |r| {
            format!(
                "last {} {} ago: {}",
                r.kind,
                crate::ui::ago(now, r.since),
                r.text
            )
        },
    );
    let expected = crate::ui::ago(now, now - chrono::Duration::seconds(expect.seconds as i64));
    format!(
        "open {}; expected {} ({}); owner {} {state}; {report}",
        crate::ui::ago(now, assigned_at),
        expected,
        source(expect.source),
        crate::spawn::short(owner),
    )
}

/// How high up the ladder an assignment has climbed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rung {
    Owner,
    Lead,
    Root,
}

/// The ladder of one assignment, derived from its age: nothing is stored, and a reassignment
/// is a new assignment with a new age, so it starts at `OnTime`. Who was already rung is the
/// log since `assigned_at` (`due`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ladder {
    OnTime,
    Rung(Rung),
}

impl Ladder {
    /// The one transition table: each rung is entered strictly past its multiplier, one step
    /// at a time and never backwards. `None`: no move.
    fn next(self, over: f64, k: &[f64; 3]) -> Option<Ladder> {
        match self {
            Ladder::OnTime if over > k[0] => Some(Ladder::Rung(Rung::Owner)),
            Ladder::Rung(Rung::Owner) if over > k[1] => Some(Ladder::Rung(Rung::Lead)),
            Ladder::Rung(Rung::Lead) if over > k[2] => Some(Ladder::Rung(Rung::Root)),
            _ => None,
        }
    }

    /// The position of an assignment `over` times its expected duration old.
    fn at(over: f64, k: &[f64; 3]) -> Ladder {
        let mut at = Ladder::OnTime;
        while let Some(next) = at.next(over, k) {
            at = next;
        }
        at
    }
}

/// The slow-task notices due now. Pure: no I/O, no clock past the `now` it is given. `cfg`
/// gives a task's project config. Every recipient rung fires at most once per assignment:
/// `unsent` over the log since `assigned_at` is the memory, so a reassigned task starts its
/// ladder again.
pub fn due(
    s: &State,
    events: &[crate::event::Event],
    host: &str,
    now: DateTime<Utc>,
    cfg: &dyn Fn(&str) -> Config,
) -> Vec<Notice> {
    let mut out = Vec::new();
    for (task_id, t) in &s.tasks {
        if t.state().is_terminal() {
            continue;
        }
        let Some(owner) = t.owner() else {
            continue;
        };
        let Some(a) = s.agents.get(owner) else {
            continue;
        };
        if a.host != host {
            continue;
        }
        if matches!(
            s.roles.get(owner).map(|r| r.level),
            Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
        ) {
            continue;
        }
        let Some(assigned_at) = t.assigned_at() else {
            continue;
        };
        let c = cfg(&t.project);
        let expect = t.expect.unwrap_or(crate::event::Expect {
            seconds: c.default_expect.saturating_mul(60),
            source: crate::event::ExpectSource::Default,
        });
        if expect.seconds == 0 {
            continue;
        }
        let age_s = (now - assigned_at).num_seconds().max(0) as f64;
        let over = age_s / expect.seconds as f64;
        let Ladder::Rung(reached) = Ladder::at(over, &c.k) else {
            continue;
        };
        let rung = reached as usize;
        // A role lead goes through `escalate`, which passes a dead one up its chain.
        let lead = lead_of(s, owner, t);
        // An owner — and an escalation — outside the fleet tree is never rung.
        let recipients = [Some(owner), lead, s.coordinator()].map(|o| o.filter(|t| s.in_tree(t)));
        let text = text(s, owner, assigned_at, expect, now);
        let mut seen = std::collections::BTreeSet::new();
        for to in recipients
            .iter()
            .take(rung + 1)
            .flatten()
            .map(|to| to.to_string())
        {
            if !seen.insert(to.clone()) {
                continue;
            }
            if crate::watch::unsent(events, vec![to.clone()], "SLOW", task_id, assigned_at)
                .is_empty()
            {
                continue;
            }
            out.push(Notice {
                to,
                kind: "SLOW",
                reference: task_id.clone(),
                text: text.clone(),
            });
        }
    }
    out
}

/// A task owner's lead: a role lead goes through `escalate`, which passes a dead one up its
/// chain; else the lead the task was assigned with.
fn lead_of<'a>(s: &'a State, owner: &str, t: &'a crate::state::Task) -> Option<&'a str> {
    if s.roles.get(owner).is_some_and(|r| r.lead.is_some()) {
        crate::doctor::escalate(s, owner)
    } else {
        t.lead.as_deref()
    }
}

/// The root, when it runs on `host`: the fleet-wide notices are sent once, from its host.
fn root_here<'a>(s: &'a State, host: &str) -> Option<&'a str> {
    s.coordinator()
        .filter(|r| s.agents.get(r).is_some_and(|a| a.host == host))
}

fn task_name(id: &str) -> &str {
    id.strip_prefix("task:").unwrap_or(id)
}

fn open(s: &State, id: &str) -> bool {
    s.tasks.get(id).is_some_and(|t| !t.state().is_terminal())
}

/// Open tasks that wait, directly or through others, on `head`.
fn behind<'a>(s: &'a State, head: &'a str) -> Vec<&'a str> {
    let mut waits: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
    for (id, t) in &s.tasks {
        if !t.state().is_terminal() {
            for on in &t.blocked_by {
                waits.entry(on.as_str()).or_default().push(id);
            }
        }
    }
    let mut seen = std::collections::BTreeSet::from([head]);
    let mut out: Vec<&str> = Vec::new();
    let mut todo = vec![head];
    while let Some(x) = todo.pop() {
        for id in waits.get(x).into_iter().flatten() {
            if seen.insert(*id) {
                out.push(id);
                todo.push(id);
            }
        }
    }
    out
}

/// One line per blocker that holds an open task others wait behind: the chain.
fn chain_lines(
    s: &State,
    now: DateTime<Utc>,
    min: Duration,
) -> Vec<(String, DateTime<Utc>, String)> {
    let mut out = Vec::new();
    for (id, b) in &s.blockers {
        let Some(head) = b.task.as_deref().filter(|h| open(s, h)) else {
            continue;
        };
        if now - b.since < min {
            continue;
        }
        let waiting = behind(s, head);
        if waiting.is_empty() {
            continue;
        }
        let owner = b
            .owner
            .as_deref()
            .map_or(String::new(), |o| format!(" (owner {o})"));
        let waiting: Vec<&str> = waiting.into_iter().map(task_name).collect();
        out.push((
            id.clone(),
            b.since,
            format!(
                "{} blocked {}: {}{owner}; waiting behind it: {}",
                task_name(head),
                crate::ui::ago(now, b.since),
                b.what,
                waiting.join(", ")
            ),
        ));
    }
    out.sort_by_key(|(_, since, _)| *since);
    out
}

/// `CHAIN` to the root, once per blocker: a blocker older than `chain_min` holds a task that
/// other open tasks wait behind (`task.dep.added`).
pub fn chains(
    s: &State,
    events: &[crate::event::Event],
    host: &str,
    now: DateTime<Utc>,
    cfg: &Config,
) -> Vec<Notice> {
    let Some(root) = root_here(s, host) else {
        return Vec::new();
    };
    chain_lines(s, now, Duration::minutes(cfg.chain_min as i64))
        .into_iter()
        .filter(|(id, _, _)| {
            !crate::watch::unsent(
                events,
                vec![root.to_string()],
                "CHAIN",
                id,
                DateTime::<Utc>::MIN_UTC,
            )
            .is_empty()
        })
        .map(|(id, _, text)| Notice {
            to: root.to_string(),
            kind: "CHAIN",
            reference: id,
            text,
        })
        .collect()
}

/// An ask still worth a decision: a host's escalation (withdrawn when its cause clears), its
/// asker is up, or its task is still open. An ask left by
/// an agent long gone, about nothing open, is not news.
fn live_ask(s: &State, a: &crate::state::Ask) -> bool {
    a.cause.is_some()
        || s.agents.contains_key(&a.by)
        || a.task.as_deref().is_some_and(|t| open(s, t))
}

/// What an ask holds: its own task and every open task with a blocker it owns.
fn ask_line(s: &State, id: &str, a: &crate::state::Ask, now: DateTime<Utc>) -> String {
    let mut holds: Vec<&str> = a
        .task
        .as_deref()
        .filter(|t| open(s, t))
        .into_iter()
        .collect();
    for b in s.blockers.values() {
        if b.owner.as_deref() == Some(id)
            && let Some(t) = b.task.as_deref().filter(|t| open(s, t))
            && !holds.contains(&t)
        {
            holds.push(t);
        }
    }
    let holds = if holds.is_empty() {
        String::new()
    } else {
        let names: Vec<&str> = holds.into_iter().map(task_name).collect();
        format!("; holds {}", names.join(", "))
    };
    let action = a
        .recommendation
        .as_deref()
        .filter(|_| escalation(a))
        .map_or(String::new(), |r| format!("; the one action: {r}"));
    format!(
        "open {}: {} (asked by {}){holds}{action}",
        crate::ui::ago(now, a.since),
        a.question,
        crate::spawn::short(&a.by)
    )
}

/// Why an open ask is likely moot, when it is: its task reached a terminal state, or the
/// `<owner>/<repo>#<n>` its question or context names had its merge lifecycle end
/// (`merge.done` — the PR merged or was found closed).
fn moot(s: &State, a: &crate::state::Ask) -> Option<String> {
    if let Some(id) = a.task.as_deref()
        && let Some(t) = s.tasks.get(id)
        && t.state().is_terminal()
    {
        let state = format!("{:?}", t.state()).to_lowercase();
        return Some(format!("{} is {state}", task_name(id)));
    }
    let context = a.context.as_deref().unwrap_or_default();
    if let Some((slug, n)) = crate::review::pr_of(&a.question, context)
        && s.pr_ended(&State::verdict_key(&slug, n))
    {
        return Some(format!("{slug}#{n} is merged or closed"));
    }
    None
}

/// A host's escalation (#567): rung at once, not after `ask_min`.
fn escalation(a: &crate::state::Ask) -> bool {
    a.by.starts_with("host:") && a.cause.is_some()
}

/// `DECISION` to the root, once per ask open longer than `ask_min`, and once per host
/// escalation at once (a ring lost on the way is sent again on the next pass).
pub fn asks(
    s: &State,
    events: &[crate::event::Event],
    host: &str,
    now: DateTime<Utc>,
    cfg: &Config,
) -> Vec<Notice> {
    let Some(root) = root_here(s, host) else {
        return Vec::new();
    };
    s.asks
        .iter()
        .filter(|(_, a)| {
            live_ask(s, a)
                && (escalation(a) || now - a.since >= Duration::minutes(cfg.ask_min as i64))
        })
        .filter(|(id, _)| {
            !crate::watch::unsent(
                events,
                vec![root.to_string()],
                "DECISION",
                id,
                DateTime::<Utc>::MIN_UTC,
            )
            .is_empty()
        })
        .map(|(id, a)| Notice {
            to: root.to_string(),
            kind: "DECISION",
            reference: id.clone(),
            text: ask_line(s, id, a, now),
        })
        .collect()
}

/// The slow-work digest: per lead, the five open tasks furthest past their expected time;
/// then the blocked chains and the open asks, oldest first.
pub fn digest(s: &State, now: DateTime<Utc>, cfg: &dyn Fn(&str) -> Config) -> String {
    use std::fmt::Write;
    let mut per: std::collections::BTreeMap<String, Vec<(f64, String)>> = Default::default();
    for (id, t) in &s.tasks {
        let (Some(owner), Some(at)) = (t.owner(), t.assigned_at()) else {
            continue;
        };
        if t.state().is_terminal() || !s.agents.contains_key(owner) {
            continue;
        }
        if matches!(
            s.roles.get(owner).map(|r| r.level),
            Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
        ) {
            continue;
        }
        let expect = t
            .expect
            .map_or(cfg(&t.project).default_expect.saturating_mul(60), |e| {
                e.seconds
            })
            .max(1);
        let age = (now - at).num_seconds().max(0);
        let lead = lead_of(s, owner, t).map_or("(no lead)".to_string(), |l| {
            crate::spawn::short(l).to_string()
        });
        per.entry(lead).or_default().push((
            age as f64 / expect as f64,
            format!(
                "{} {} of {} expected ({}): {}",
                task_name(id),
                crate::ui::ago(now, at),
                crate::ui::ago(now, now - Duration::seconds(expect as i64)),
                crate::spawn::short(owner),
                t.title
            ),
        ));
    }
    let mut o = String::new();
    let _ = writeln!(o, "Slow work, by lead (top 5 by age / expected):");
    if per.is_empty() {
        let _ = writeln!(o, "  none open");
    }
    for (lead, mut rows) in per {
        rows.sort_by(|a, b| b.0.total_cmp(&a.0));
        let _ = writeln!(o, "  {lead}:");
        for (ratio, line) in rows.into_iter().take(5) {
            let _ = writeln!(o, "    {ratio:.1}x {line}");
        }
    }
    let chains = chain_lines(s, now, Duration::zero());
    let _ = writeln!(
        o,
        "Blocked chains:{}",
        if chains.is_empty() { " none" } else { "" }
    );
    for (_, _, line) in chains {
        let _ = writeln!(o, "  {line}");
    }
    let mut open_asks: Vec<(&String, &crate::state::Ask)> = Vec::new();
    let mut moot_asks: Vec<(&String, &crate::state::Ask, String)> = Vec::new();
    for (id, a) in s.asks.iter().filter(|(_, a)| live_ask(s, a)) {
        match moot(s, a) {
            Some(why) => moot_asks.push((id, a, why)),
            None => open_asks.push((id, a)),
        }
    }
    open_asks.sort_by_key(|(_, a)| a.since);
    moot_asks.sort_by_key(|(_, a, _)| a.since);
    let _ = writeln!(
        o,
        "Open asks:{}",
        if open_asks.is_empty() { " none" } else { "" }
    );
    for (id, a) in open_asks {
        let _ = writeln!(o, "  {}", ask_line(s, id, a, now));
    }
    let _ = writeln!(
        o,
        "Likely moot asks:{}",
        if moot_asks.is_empty() { " none" } else { "" }
    );
    for (id, a, why) in moot_asks {
        let _ = writeln!(
            o,
            "  {} — {why}; withdraw: agent-fleet ask withdraw {id} --reason \"<why>\"",
            ask_line(s, id, a, now)
        );
    }
    o.trim_end().to_string()
}

#[allow(clippy::too_many_arguments)]
/// `DIGEST` to the root once a day, at or after `digest_at` in the host's local time.
pub fn digest_due(
    s: &State,
    events: &[crate::event::Event],
    host: &str,
    now: DateTime<Utc>,
    today: NaiveDate,
    local: NaiveTime,
    cfg: &Config,
    project: &dyn Fn(&str) -> Config,
) -> Option<Notice> {
    let root = root_here(s, host)?;
    if local < cfg.digest_time()? {
        return None;
    }
    let reference = format!("digest:{today}");
    if crate::watch::unsent(
        events,
        vec![root.to_string()],
        "DIGEST",
        &reference,
        DateTime::<Utc>::MIN_UTC,
    )
    .is_empty()
    {
        return None;
    }
    Some(Notice {
        to: root.to_string(),
        kind: "DIGEST",
        reference,
        text: digest(s, now, project),
    })
}

// ---------- #567: a stall only a person can clear ----------

/// What the root's host does about a stall only a person can clear: raise its one ask (and ring
/// the root `to` as `DECISION` at once), or withdraw the ask once the cause cleared.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Raise {
        to: String,
        cause: String,
        question: String,
        action: String,
    },
    Withdraw {
        ask: String,
        reason: String,
    },
}

/// One spawn or agent a person-only cause holds.
struct Held<'a> {
    agent: &'a str,
    since: DateTime<Utc>,
    repo: Option<&'a str>,
    prs: Vec<String>,
}

/// One card per `<cause>@<host>`: what holds, what clears it, and who waits.
#[derive(Default)]
struct Card<'a> {
    what: String,
    action: String,
    until: Option<DateTime<Utc>>,
    held: Vec<Held<'a>>,
}

/// The dialogs the fleet never answers, by the cause text the spawn or stuck check gives them.
fn dialog(text: &str) -> Option<&'static str> {
    use crate::spawn::{CLAUDE_TRUST_CAUSE, HOOK_REVIEW_CAUSE, SWITCH_PICKER_CAUSE};
    [
        (CLAUDE_TRUST_CAUSE, "claude-trust"),
        (HOOK_REVIEW_CAUSE, "codex-hooks"),
        (SWITCH_PICKER_CAUSE, "codex-picker"),
    ]
    .into_iter()
    .find(|(c, _)| text.contains(c))
    .map(|(_, k)| k)
}

/// The PRs an agent's work names: its spawn's `why` (a reviewer's PR) and its latest report.
fn prs_of(s: &State, agent: &str, why: Option<&str>) -> Vec<String> {
    let report = s.reports.get(agent);
    [
        why.map(|w| (w, "")),
        report.map(|r| (r.reference.as_str(), r.text.as_str())),
    ]
    .into_iter()
    .flatten()
    .filter_map(|(a, b)| crate::review::pr_of(a, b))
    .map(|(slug, n)| format!("{slug}#{n}"))
    .collect()
}

/// Whether host `h`'s latest health, newer than `since`, says Claude Code trusts `repo` there.
fn trusted_since(s: &State, h: &str, repo: &str, since: DateTime<Utc>) -> bool {
    s.hosts.get(h).is_some_and(|x| {
        x.ts > since
            && x.claude_untrusted
                .as_ref()
                .is_some_and(|u| !u.iter().any(|r| r == repo))
    })
}

/// The person-only causes holding now, by `<cause>@<host>`: a spawn that failed on, or an up
/// agent stopped at, a dialog the fleet never answers; an agent logged out; an agent out of
/// quota with no fallback running (raised only while its reset is far: `escalations`).
fn cards(s: &State, now: DateTime<Utc>) -> BTreeMap<String, Card<'_>> {
    use crate::event::StuckCause;
    let mut out: BTreeMap<String, Card> = BTreeMap::new();
    let spawn_of = |agent: &str| {
        s.spawns
            .values()
            .filter(|sp| sp.request.agent == agent)
            .max_by_key(|sp| sp.since)
    };
    for sp in s.spawns.values() {
        let r = &sp.request;
        let Some(kind) = sp
            .result()
            .filter(|x| !x.ok)
            .and_then(|x| x.error.as_deref())
            .and_then(dialog)
        else {
            continue;
        };
        let since = sp.answered().unwrap_or(sp.since);
        // A later spawn that started in the same repository on that host proves it cleared.
        let later_ok = || {
            s.spawns.values().any(|o| {
                o.request.host == r.host
                    && o.request.repo == r.repo
                    && o.since > sp.since
                    && o.result().is_some_and(|x| x.ok)
            })
        };
        if s.agents.contains_key(&r.agent)
            || later_ok()
            || (kind == "claude-trust" && trusted_since(s, &r.host, &r.repo, since))
        {
            continue;
        }
        let held = &mut out.entry(format!("{kind}@{}", r.host)).or_default().held;
        if held.iter().any(|h| h.agent == r.agent) {
            continue;
        }
        held.push(Held {
            agent: &r.agent,
            since,
            repo: Some(&r.repo),
            prs: prs_of(s, &r.agent, Some(&r.why)),
        });
    }
    for (id, st) in &s.episodes {
        let Some(a) = s.agents.get(id) else { continue };
        let program = a.kind.as_deref().unwrap_or("its program");
        // A fallback still starting or running took the work.
        let fallback = || {
            s.spawns.values().any(|sp| {
                sp.request.replaces.as_deref() == Some(id.as_str())
                    && sp.result().is_none_or(|x| x.ok)
            })
        };
        let key = match (st.cause.kind(), dialog(&st.detail)) {
            (StuckCause::Quota, Some(kind)) if !fallback() => kind.to_string(),
            (StuckCause::Permission, Some(kind)) => kind.to_string(),
            (StuckCause::Account, _) => format!("login:{program}"),
            // Held until it lifts or a fallback runs; a near reset only holds back the raise.
            (StuckCause::Quota, None) if !fallback() => format!("quota:{program}"),
            _ => continue,
        };
        let sp = spawn_of(id);
        let card = out.entry(format!("{key}@{}", a.host)).or_default();
        card.until = match (card.until, st.cause.until()) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (x, y) => x.or(y),
        };
        card.held.push(Held {
            agent: id,
            since: st.since,
            repo: sp.map(|sp| sp.request.repo.as_str()),
            prs: prs_of(s, id, sp.map(|sp| sp.request.why.as_str())),
        });
    }
    for (key, card) in &mut out {
        let (kind, host) = key.rsplit_once('@').unwrap_or((key, ""));
        let mut repos: Vec<&str> = card.held.iter().filter_map(|h| h.repo).collect();
        repos.sort();
        repos.dedup();
        let repos = if repos.is_empty() {
            "the repository".to_string()
        } else {
            repos.join(", ")
        };
        let agents: Vec<&str> = card
            .held
            .iter()
            .map(|h| crate::spawn::short(h.agent))
            .collect();
        let agents = agents.join(", ");
        let program = kind.split_once(':').map_or("", |(_, p)| p);
        (card.what, card.action) = match kind.split_once(':').map_or(kind, |(k, _)| k) {
            "claude-trust" => (
                format!("Claude Code asks whether to trust {repos}"),
                format!(
                    "on {host}, start claude once in a worktree of {repos} and accept 'Yes, I trust this folder and its repository'"
                ),
            ),
            "codex-hooks" => (
                format!("codex wants a hook in {repos} reviewed"),
                format!(
                    "on {host}, open codex once in a worktree of {repos} and trust the hook, or remove it"
                ),
            ),
            "codex-picker" => (
                "codex's model-switch picker waits".to_string(),
                format!(
                    "on {host}, answer the picker in the pane of {agents}, or give its profile an on_quota fallback"
                ),
            ),
            "login" => (
                format!("{program} is logged out"),
                format!("on {host}, run `{program}` and sign in again"),
            ),
            _ => (
                format!("{program} is out of quota with no fallback"),
                format!(
                    "give the profile an on_quota fallback with quota, or wait for {program} on {host} to reset at {}",
                    card.until
                        .map_or_else(|| "an unknown time".into(), |u| crate::ui::at(now, u))
                ),
            ),
        };
    }
    out
}

/// What the escalation of `card` asks: the cause, then its cost now.
fn question(key: &str, card: &Card, now: DateTime<Utc>) -> String {
    let host = key.rsplit_once('@').map_or("", |(_, h)| h);
    let mut prs: Vec<&str> = card
        .held
        .iter()
        .flat_map(|h| h.prs.iter().map(String::as_str))
        .collect();
    prs.sort();
    prs.dedup();
    let hours: f64 = card
        .held
        .iter()
        .map(|h| (now - h.since).num_minutes().max(0) as f64 / 60.0)
        .sum();
    let n = card.held.len();
    let agents: Vec<&str> = card
        .held
        .iter()
        .map(|h| crate::spawn::short(h.agent))
        .collect();
    format!(
        "{} on {host}: {n} agent{} blocked ({}), {hours:.1} h in all; PRs waiting: {}",
        card.what,
        if n == 1 { "" } else { "s" },
        agents.join(", "),
        if prs.is_empty() {
            "none".to_string()
        } else {
            prs.join(", ")
        }
    )
}

/// The escalation steps due now, on the root's host only. A cause held for `escalate_min` raises
/// one ask, unless one with that cause is open, or was answered or withdrawn since the cause
/// began: a second PR it blocks adds nothing. An escalation whose cause cleared is withdrawn.
pub fn escalations(s: &State, host: &str, now: DateTime<Utc>, cfg: &Config) -> Vec<Step> {
    let Some(root) = root_here(s, host) else {
        return Vec::new();
    };
    let min = Duration::minutes(cfg.escalate_min as i64);
    let cards = cards(s, now);
    let mut out = Vec::new();
    for (key, card) in &cards {
        let Some(since) = card.held.iter().map(|h| h.since).min() else {
            continue;
        };
        let mine = |a: &crate::state::Ask| {
            a.by.starts_with("host:") && a.cause.as_deref() == Some(key.as_str())
        };
        let settled = s.asks.values().any(mine)
            || s.answers.values().any(|x| mine(&x.ask) && x.at >= since)
            || s.withdrawn.values().any(|x| mine(&x.ask) && x.at >= since);
        let resets_soon = key.starts_with("quota:") && card.until.is_some_and(|u| u - now <= min);
        if now - since < min || settled || resets_soon {
            continue;
        }
        out.push(Step::Raise {
            to: root.to_string(),
            cause: key.clone(),
            question: question(key, card, now),
            action: card.action.clone(),
        });
    }
    for (id, a) in &s.asks {
        if let Some(key) = a.cause.as_deref()
            && a.by.starts_with("host:")
            && !cards.contains_key(key)
        {
            out.push(Step::Withdraw {
                ask: id.clone(),
                reason: format!(
                    "nothing waits on {key} any more: it cleared, or what it held is gone"
                ),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;
    use crate::state::State;
    use chrono::Duration;

    const WORKER: &str = "agent:h/s/worker";
    const LEAD: &str = "agent:h/s/lead";
    const ROOT: &str = "agent:h/s/root";
    const TASK: &str = "task:r/1";

    fn at(mins: i64) -> DateTime<Utc> {
        "2026-12-03T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + Duration::minutes(mins)
    }

    fn actor() -> Actor {
        Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        }
    }

    fn event(id: &str, mins: i64, project: &str, body: Known) -> Event {
        let mut e = Envelope::new(actor(), project, body);
        e.id = id.into();
        e.ts = at(mins);
        e.into_event()
    }

    fn up(id: &str, mins: i64, agent: &str) -> Event {
        event(
            id,
            mins,
            "p",
            Known::AgentUp(AgentUp {
                agent: agent.into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Working,
                pane: None,
            }),
        )
    }

    fn role(id: &str, mins: i64, agent: &str, level: Level, lead: Option<&str>) -> Event {
        event(
            id,
            mins,
            "p",
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: agent.into(),
                level: Some(level),
                lead: lead.map(str::to_string),
                domain: None,
            }),
        )
    }

    fn assigned(mins: i64) -> Event {
        assigned_with_expect(mins, None)
    }

    fn assigned_with_expect(mins: i64, seconds: Option<u64>) -> Event {
        let expect = seconds.map(|seconds| Expect {
            seconds,
            source: ExpectSource::Flag,
        });
        let mut e = Envelope::new(
            actor(),
            "r",
            Known::TaskAssigned(TaskAssigned {
                expect,
                agent: WORKER.into(),
                lead: Some(LEAD.into()),
            }),
        )
        .task(TASK);
        e.id = "assign".into();
        e.ts = at(mins);
        e.into_event()
    }

    fn fixture() -> Vec<Event> {
        vec![
            up("up-worker", 0, WORKER),
            up("up-lead", 0, LEAD),
            up("up-root", 0, ROOT),
            role("role-worker", 0, WORKER, Level::Implementer, Some(LEAD)),
            role("role-lead", 0, LEAD, Level::DomainLead, Some(ROOT)),
            role("role-root", 0, ROOT, Level::RootCoordinator, None),
            assigned(0),
        ]
    }

    fn fold(events: &[Event]) -> State {
        let mut s = State::default();
        for e in events {
            s.apply(e);
        }
        s
    }

    fn due_at(s: &State, events: &[Event], mins: i64) -> Vec<Notice> {
        due(s, events, "h", at(mins), &|_| Config::default())
    }

    fn slow_msg(id: &str, mins: i64, to: &str) -> Event {
        event(
            id,
            mins,
            "r",
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: "SLOW".into(),
                reference: TASK.into(),
                text: "slow".into(),
                closes: Vec::new(),
                group: None,
            }),
        )
    }

    fn report(id: &str, mins: i64, from: &str, kind: &str) -> Event {
        let mut e = event(
            id,
            mins,
            "r",
            Known::MsgSent(MsgSent {
                to: LEAD.into(),
                kind: kind.into(),
                reference: TASK.into(),
                text: "halfway".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        e.actor = Actor {
            kind: ActorKind::Agent,
            id: from.into(),
        };
        e
    }

    fn spawn_with_expect(seconds: u64) -> Event {
        event(
            "spawn",
            0,
            "r",
            Known::SpawnRequested(Box::new(SpawnRequested {
                model_role: None,
                name: "worker".into(),
                agent: WORKER.into(),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: Some(1),
                branch: "b".into(),
                profile: "p".into(),
                brief: "b".into(),
                level: None,
                lead: Some(LEAD.into()),
                worktree: None,
                replaces: None,
                handoff: None,
                in_place: false,
                expect: Some(Expect {
                    seconds,
                    source: ExpectSource::Flag,
                }),
                why: "w".into(),
            })),
        )
    }

    fn fixture_with_spawn(seconds: u64) -> Vec<Event> {
        let mut events = fixture();
        events.pop();
        events.push(spawn_with_expect(seconds));
        events.push(assigned_with_expect(0, Some(seconds)));
        events
    }

    #[test]
    fn escalation_reaches_the_lead_then_the_root_and_never_repeats_a_recipient() {
        let mut events = fixture();
        let s = fold(&events);
        assert_eq!(due_at(&s, &events, 61)[0].to, WORKER);

        events.push(slow_msg("slow-owner", 61, WORKER));
        let s = fold(&events);
        let got = due_at(&s, &events, 91);
        assert_eq!(
            got.iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![LEAD],
            "the owner is already rung; past 1.5x the lead hears"
        );

        events.push(slow_msg("slow-lead", 91, LEAD));
        let s = fold(&events);
        let got = due_at(&s, &events, 121);
        assert_eq!(
            got.iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![ROOT],
            "past 2x only the root rung is left"
        );

        events.push(slow_msg("slow-root", 121, ROOT));
        let s = fold(&events);
        assert!(due_at(&s, &events, 240).is_empty(), "once per assignment");
    }

    #[test]
    fn the_ladder_climbs_one_rung_per_multiplier_and_never_back() {
        let k = [1.0, 1.5, 2.0];
        let at = |over| Ladder::at(over, &k);
        assert_eq!(at(1.0), Ladder::OnTime, "strictly past");
        assert_eq!(at(1.1), Ladder::Rung(Rung::Owner));
        assert_eq!(at(1.6), Ladder::Rung(Rung::Lead));
        assert_eq!(at(2.1), Ladder::Rung(Rung::Root));
        assert_eq!(at(99.0), Ladder::Rung(Rung::Root));
        for from in [
            Ladder::OnTime,
            Ladder::Rung(Rung::Owner),
            Ladder::Rung(Rung::Lead),
            Ladder::Rung(Rung::Root),
        ] {
            assert_eq!(
                from.next(0.0, &k),
                None,
                "a younger age never moves {from:?}"
            );
        }
        assert_eq!(
            Ladder::Rung(Rung::Root).next(99.0, &k),
            None,
            "the top is final"
        );
    }

    #[test]
    fn a_ring_for_an_earlier_assignment_does_not_satisfy_the_next_one() {
        let mut events = fixture();
        for (i, to) in [WORKER, LEAD, ROOT].into_iter().enumerate() {
            events.push(slow_msg(&format!("old-{i}"), 121, to));
        }
        let mut unassign = event(
            "unassign",
            130,
            "r",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        );
        unassign.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        unassign.task = Some(TASK.into());
        unassign.re = Some("assign".into());
        events.push(unassign);
        let mut again = assigned_with_expect(140, None);
        again.id = "assign-again".into();
        events.push(again);
        let s = fold(&events);
        let got = due_at(&s, &events, 140 + 121);
        assert_eq!(
            got.iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![WORKER, LEAD, ROOT],
            "the second assignment rings the whole ladder again"
        );
        let mut sent = events.clone();
        sent.push(slow_msg("new-lead", 140 + 121, LEAD));
        let s = fold(&sent);
        assert_eq!(
            due_at(&s, &sent, 140 + 122)
                .iter()
                .map(|n| n.to.as_str())
                .collect::<Vec<_>>(),
            vec![WORKER, ROOT],
            "a ring of this assignment still dedupes"
        );
    }

    #[test]
    fn only_a_ring_since_the_current_assignment_counts() {
        let mut events = fixture();
        events.push(slow_msg("old-worker", 121, WORKER));
        let mut unassign = event(
            "unassign",
            130,
            "r",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        );
        unassign.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        unassign.task = Some(TASK.into());
        unassign.re = Some("assign".into());
        events.push(unassign);
        events.push(slow_msg("gap-lead", 135, LEAD));
        let mut again = assigned_with_expect(140, None);
        again.id = "assign-again".into();
        events.push(again);
        let all = |events: &[Event]| {
            due_at(&fold(events), events, 140 + 121)
                .iter()
                .map(|n| n.to.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            all(&events),
            vec![WORKER, LEAD, ROOT],
            "a partial earlier ring and one in the gap before the reassignment do not count"
        );
        events.push(slow_msg("at-assign", 140, WORKER));
        assert_eq!(
            all(&events),
            vec![LEAD, ROOT],
            "a ring stamped at the assignment instant counts for it"
        );
    }

    #[test]
    fn age_is_the_current_assignment_not_the_tasks_age() {
        let mut events = fixture();
        let mut unassign = event(
            "unassign",
            30,
            "r",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        );
        unassign.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        unassign.task = Some(TASK.into());
        unassign.re = Some("assign".into());
        events.push(unassign);
        let mut again = assigned_with_expect(40, None);
        again.id = "assign-again".into();
        events.push(again);
        let s = fold(&events);
        assert!(due_at(&s, &events, 100).is_empty(), "strictly past");
        assert_eq!(due_at(&s, &events, 101)[0].to, WORKER);
    }

    #[test]
    fn an_unmanaged_owner_is_never_rung_and_the_notice_starts_at_its_lead() {
        // WORKER is `agent.up` only — no spawn record, no role: a pane someone runs by hand.
        let events: Vec<Event> = fixture()
            .into_iter()
            .filter(|e| e.id != "role-worker")
            .collect();
        let s = fold(&events);
        assert!(
            due_at(&s, &events, 61).is_empty(),
            "rung 0 was the owner alone"
        );
        assert_eq!(
            due_at(&s, &events, 91)
                .iter()
                .map(|n| n.to.as_str())
                .collect::<Vec<_>>(),
            vec![LEAD],
            "its first rung is the lead's"
        );
    }

    #[test]
    fn a_domain_lead_or_root_owner_is_exempt() {
        for level in [Level::DomainLead, Level::RootCoordinator] {
            let mut events = fixture();
            events.push(role("role-again", 1, WORKER, level, Some(LEAD)));
            let s = fold(&events);
            assert!(due_at(&s, &events, 121).is_empty(), "{level:?}");
        }
    }

    #[test]
    fn a_terminal_or_ownerless_task_is_not_slow() {
        let mut events = fixture();
        let mut terminal = Envelope::new(
            actor(),
            "r",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .task(TASK);
        terminal.id = "terminal".into();
        terminal.ts = at(62);
        let mut terminal = terminal.into_event();
        terminal.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        terminal.re = Some("assign".into());
        events.push(terminal);
        let s = fold(&events);
        assert!(due_at(&s, &events, 121).is_empty());

        let mut events = fixture();
        events.push(event(
            "down",
            62,
            "p",
            Known::AgentDown(AgentDown {
                agent: WORKER.into(),
                reason: None,
                session: None,
            }),
        ));
        let s = fold(&events);
        assert!(due_at(&s, &events, 121).is_empty(), "owner not live");
    }

    #[test]
    fn the_project_config_sets_the_default_expect_and_the_rungs() {
        let events = fixture();
        let s = fold(&events);
        let cfg = |_: &str| Config {
            k: [1.0, 2.0, 3.0],
            default_expect: 30,
            ..Config::default()
        };
        let due_at = |mins| due(&s, &events, "h", at(mins), &cfg);
        assert_eq!(due_at(31)[0].to, WORKER);
        assert_eq!(
            due_at(61).iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![WORKER, LEAD],
            "nothing sent yet, so both due rungs are returned"
        );
        assert!(
            due(&s, &events, "h", at(90), &cfg)
                .iter()
                .all(|n| n.to != ROOT)
        );
        assert!(
            due(&s, &events, "h", at(91), &cfg)
                .iter()
                .any(|n| n.to == ROOT)
        );
    }

    #[test]
    fn a_lead_who_is_also_the_root_is_not_rung_twice_in_one_tick() {
        let mut events = fixture();
        events.push(role(
            "worker-to-root",
            1,
            WORKER,
            Level::Implementer,
            Some(ROOT),
        ));
        let s = fold(&events);
        let got = due_at(&s, &events, 121);
        assert_eq!(
            got.iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![WORKER, ROOT],
            "the root hears once, not once as lead and once as root"
        );
    }

    #[test]
    fn another_host_does_not_ring_the_task() {
        let events = fixture();
        let s = fold(&events);
        let got = due(&s, &events, "other", at(121), &|_| Config::default());
        assert!(got.is_empty());
    }

    #[test]
    fn an_unrelated_spawn_does_not_lend_a_manual_assignment_its_expect() {
        let mut events = fixture();
        events.insert(events.len() - 1, spawn_with_expect(30 * 60));
        let s = fold(&events);
        assert!(
            due_at(&s, &events, 31).is_empty(),
            "the spawn was for other work; the manual assignment still defaults to 60m"
        );
    }

    #[test]
    fn an_explicit_expect_is_carried_by_the_assignment_and_explained_in_the_text() {
        let mut events = fixture_with_spawn(30 * 60);
        events.push(report("report", 20, WORKER, "OPEN"));
        let s = fold(&events);
        assert!(due_at(&s, &events, 30).is_empty(), "strictly past");
        let got = due_at(&s, &events, 31);
        assert_eq!(got.len(), 1);
        assert!(got[0].text.contains("open 31m"), "{}", got[0].text);
        assert!(
            got[0].text.contains("expected 30m (flag)"),
            "{}",
            got[0].text
        );
        assert!(
            got[0].text.contains("owner worker working"),
            "{}",
            got[0].text
        );
        assert!(
            got[0].text.contains("last OPEN 11m ago: halfway"),
            "{}",
            got[0].text
        );
    }

    #[test]
    fn an_open_task_past_expect_rings_its_owner_first() {
        let events = fixture();
        let s = fold(&events);
        assert!(due_at(&s, &events, 60).is_empty(), "strictly past, not at");
        let got = due_at(&s, &events, 61);
        assert_eq!(
            got.iter().map(|n| n.to.as_str()).collect::<Vec<_>>(),
            vec![WORKER]
        );
        assert_eq!(got[0].reference, TASK);
    }

    fn json_ev(id: &str, mins: i64, actor: &str, ty: &str, data: serde_json::Value) -> Event {
        let kind = actor.split(':').next().unwrap();
        serde_json::from_value(serde_json::json!({
            "id": id, "v": 1, "ts": at(mins), "project": "p",
            "actor": {"kind": kind, "id": actor},
            "type": ty, "data": data,
        }))
        .unwrap()
    }

    fn finished_profile_run() -> Vec<Event> {
        vec![
            json_ev(
                "h1",
                0,
                "agent:h/s/lead",
                "spawn.requested",
                serde_json::json!({"name": "x", "agent": "agent:h/s/x", "host": "h", "session": "s",
                    "repo": "o/r", "issue": 1, "branch": "x", "profile": "fast",
                    "brief": "b", "why": "w"}),
            ),
            json_ev(
                "h2",
                0,
                "host:h",
                "spawn.result",
                serde_json::json!({"agent": "agent:h/s/x", "ok": true}),
            ),
            json_ev(
                "h3",
                1,
                "host:h",
                "agent.up",
                serde_json::json!({"agent": "agent:h/s/x", "host": "h", "kind": "claude", "state": "working"}),
            ),
            json_ev(
                "h4",
                40,
                "agent:h/s/x",
                "msg.sent",
                serde_json::json!({"to": "coordinator", "kind": "DONE", "ref": "r", "text": "done"}),
            ),
        ]
    }

    #[test]
    fn a_subminute_profile_p90_rounds_up_to_one_minute() {
        let mut events = finished_profile_run();
        events[3].ts = at(0);
        let got = resolve(&events, at(100), "fast", None, &Config::default());
        assert_eq!(got.source, ExpectSource::ProfileP90);
        assert_eq!(got.seconds, 60, "zero would switch the notice off");
    }

    #[test]
    fn expect_resolution_prefers_the_flag_then_profile_p90_then_the_default() {
        let cfg = Config::default();
        let events = finished_profile_run();
        let got = resolve(&events, at(100), "fast", Some(600), &cfg);
        assert_eq!(
            got,
            Expect {
                seconds: 600,
                source: ExpectSource::Flag
            }
        );

        let got = resolve(&events, at(100), "fast", None, &cfg);
        assert_eq!(
            got,
            Expect {
                seconds: 40 * 60,
                source: ExpectSource::ProfileP90
            },
            "the profile's 14-day p90 minutes-to-done"
        );

        let got = resolve(&events, at(100), "never-finished", None, &cfg);
        assert_eq!(
            got,
            Expect {
                seconds: 60 * 60,
                source: ExpectSource::Default
            }
        );
    }

    fn task(id: &str, mins: i64, body: Known) -> Event {
        let mut e = event(id, mins, "r", body);
        e.task = Some(TASK.into());
        e
    }

    fn other_task(id: &str, mins: i64, t: &str, body: Known) -> Event {
        let mut e = event(id, mins, "r", body);
        e.task = Some(t.into());
        e
    }

    fn blocker(mins: i64) -> Event {
        task(
            "blk",
            mins,
            Known::BlockerRaised(BlockerRaised {
                what: "device unlock".into(),
                owner: Some("human".into()),
                unblocks_when: None,
                pid: None,
                started: None,
            }),
        )
    }

    fn queued_behind(id: &str, t: &str, on: &str) -> [Event; 2] {
        [
            other_task(
                &format!("{id}-c"),
                0,
                t,
                Known::TaskCreated(TaskCreated {
                    title: t.into(),
                    url: None,
                }),
            ),
            other_task(
                &format!("{id}-d"),
                0,
                t,
                Known::DepAdded(Dep { on: on.into() }),
            ),
        ]
    }

    #[test]
    fn a_blocked_task_others_wait_behind_rings_the_root_once_with_the_chain() {
        let mut log = fixture();
        log.push(blocker(10));
        let s = fold(&log);
        assert!(
            chains(&s, &log, "h", at(200), &Config::default()).is_empty(),
            "a blocker nobody waits behind is not a chain"
        );
        log.extend(queued_behind("b", "task:r/2", TASK));
        log.extend(queued_behind("c", "task:r/3", "task:r/2"));
        let s = fold(&log);
        assert!(
            chains(&s, &log, "h", at(69), &Config::default()).is_empty(),
            "under chain_min"
        );
        let got = chains(&s, &log, "h", at(70), &Config::default());
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(
            (got[0].to.as_str(), got[0].kind, got[0].reference.as_str()),
            (ROOT, "CHAIN", "blk")
        );
        let t = &got[0].text;
        assert!(
            t.starts_with("r/1 blocked 1h00m: device unlock (owner human)"),
            "{t}"
        );
        assert!(
            t.contains("r/2") && t.contains("r/3"),
            "the whole chain: {t}"
        );
        assert!(
            chains(&s, &log, "other", at(70), &Config::default()).is_empty(),
            "only the root's host"
        );
        log.push(event(
            "sent",
            70,
            "r",
            Known::MsgSent(MsgSent {
                to: ROOT.into(),
                kind: "CHAIN".into(),
                reference: "blk".into(),
                text: String::new(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(
            chains(&s, &log, "h", at(300), &Config::default()).is_empty(),
            "once"
        );
    }

    fn ask(by: &str, mins: i64, t: Option<&str>) -> Event {
        let mut e = event(
            "ask1",
            mins,
            "r",
            Known::AskRaised(AskRaised {
                question: "ship it?".into(),
                options: Vec::new(),
                recommendation: None,
                context: None,
                cause: None,
            }),
        );
        e.task = t.map(str::to_string);
        e.actor = Actor {
            kind: ActorKind::Agent,
            id: by.into(),
        };
        e
    }

    #[test]
    fn an_open_ask_rings_the_root_after_ask_min_unless_nobody_needs_it() {
        let mut log = fixture();
        log.push(ask(WORKER, 5, Some(TASK)));
        let s = fold(&log);
        assert!(asks(&s, &log, "h", at(124), &Config::default()).is_empty());
        let got = asks(&s, &log, "h", at(125), &Config::default());
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(
            (got[0].kind, got[0].reference.as_str()),
            ("DECISION", "ask1")
        );
        assert!(
            got[0].text.contains("ship it?") && got[0].text.contains("holds r/1"),
            "{}",
            got[0].text
        );
        let mut gone = fixture();
        gone.push(ask("agent:h/s/gone", 5, None));
        let s = fold(&gone);
        assert!(
            asks(&s, &gone, "h", at(500), &Config::default()).is_empty(),
            "a gone asker about nothing open"
        );
    }

    #[test]
    fn the_digest_goes_once_a_day_after_digest_at_and_ranks_by_age_over_expected() {
        let log = fixture();
        let s = fold(&log);
        let day: NaiveDate = "2026-12-03".parse().unwrap();
        let t = |hm: &str| NaiveTime::parse_from_str(hm, "%H:%M").unwrap();
        let c = Config::default();
        assert!(
            digest_due(&s, &log, "h", at(90), day, t("07:59"), &c, &|_| {
                Config::default()
            })
            .is_none()
        );
        let n = digest_due(&s, &log, "h", at(90), day, t("08:00"), &c, &|_| {
            Config::default()
        })
        .unwrap();
        assert_eq!(
            (n.to.as_str(), n.kind, n.reference.as_str()),
            (ROOT, "DIGEST", "digest:2026-12-03")
        );
        assert!(
            n.text.contains("1.5x r/1 1h30m of 1h00m expected (worker)"),
            "{}",
            n.text
        );
        assert!(
            n.text.contains("Blocked chains: none") && n.text.contains("Open asks: none"),
            "{}",
            n.text
        );
        let mut sent = log.clone();
        sent.push(event(
            "dg",
            90,
            "r",
            Known::MsgSent(MsgSent {
                to: ROOT.into(),
                kind: "DIGEST".into(),
                reference: "digest:2026-12-03".into(),
                text: String::new(),
                closes: Vec::new(),
                group: None,
            }),
        ));
        assert!(
            digest_due(&s, &sent, "h", at(600), day, t("18:00"), &c, &|_| {
                Config::default()
            })
            .is_none(),
            "once a day"
        );
        assert!(
            digest_due(
                &s,
                &sent,
                "h",
                at(600),
                day.succ_opt().unwrap(),
                t("08:00"),
                &c,
                &|_| Config::default()
            )
            .is_some()
        );
    }

    #[test]
    fn the_digest_marks_an_ask_on_a_finished_task_or_a_done_pr_likely_moot() {
        let mut log = fixture();
        log.push(ask(WORKER, 5, Some(TASK)));
        let mut done = event(
            "done",
            6,
            "r",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Canceled,
            }),
        );
        done.task = Some(TASK.into());
        done.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        done.re = Some("assign".into());
        log.push(done);
        let mut pr_ask = ask(WORKER, 7, None);
        pr_ask.id = "ask2".into();
        if let Body::Known(Known::AskRaised(a)) = &mut pr_ask.body {
            a.question = "merge o/r#7 now?".into();
        }
        log.push(pr_ask);
        log.push(event(
            "md",
            8,
            "r",
            Known::MergeDone(MergeDone {
                repo: "o/r".into(),
                pr: 7,
                sha: "abc".into(),
                commit: None,
                skip_review: None,
            }),
        ));
        let mut live = ask(WORKER, 9, None);
        live.id = "ask3".into();
        if let Body::Known(Known::AskRaised(a)) = &mut live.body {
            a.question = "still needs a human".into();
        }
        log.push(live);
        let s = fold(&log);
        let d = digest(&s, at(120), &|_| Config::default());
        assert!(d.contains("still needs a human"), "{d}");
        let moot = d.split("Likely moot asks:").nth(1).unwrap_or("");
        assert!(
            moot.contains("ship it?") && moot.contains("r/1 is canceled"),
            "{d}"
        );
        assert!(
            moot.contains("merge o/r#7 now?") && moot.contains("o/r#7 is merged or closed"),
            "{d}"
        );
        assert!(
            moot.contains("agent-fleet ask withdraw ask1 --reason")
                && moot.contains("agent-fleet ask withdraw ask2 --reason"),
            "{d}"
        );
        assert!(!moot.contains("still needs a human"), "{d}");
    }

    // ---------- #567: a stall only a person can clear ----------

    const RV: &str = "agent:h/s/rv7";

    fn reviewer_spawn(id: &str, mins: i64, agent: &str, pr: u64) -> Event {
        let mut e = spawn_with_expect(60);
        e.id = id.into();
        e.ts = at(mins);
        if let Body::Known(Known::SpawnRequested(r)) = &mut e.body {
            r.agent = agent.into();
            r.name = agent.rsplit('/').next().unwrap().into();
            r.why = format!("{WORKER} READY o/r#{pr} at 01234567; profile p made \"rv\"");
        }
        e
    }

    fn spawn_failed(req: &str, mins: i64, agent: &str, error: &str) -> Event {
        let mut e = event(
            &format!("{req}-result"),
            mins,
            "r",
            Known::SpawnResult(SpawnResult {
                detail: None,
                agent: agent.into(),
                ok: false,
                pane: None,
                worktree: None,
                error: Some(error.into()),
            }),
        );
        e.re = Some(req.into());
        e
    }

    fn trust_error() -> String {
        format!(
            "{}; the screen:\nAccessing workspace:",
            crate::spawn::CLAUDE_TRUST_CAUSE
        )
    }

    /// The ask a `Step::Raise` becomes once the host publishes it.
    fn raised(id: &str, mins: i64, step: &Step) -> Event {
        let Step::Raise {
            cause,
            question,
            action,
            ..
        } = step
        else {
            panic!("not a raise: {step:?}")
        };
        event(
            id,
            mins,
            "s",
            Known::AskRaised(AskRaised {
                question: question.clone(),
                options: Vec::new(),
                recommendation: Some(action.clone()),
                context: None,
                cause: Some(cause.clone()),
            }),
        )
    }

    fn health(id: &str, mins: i64, untrusted: &[&str]) -> Event {
        let d = serde_json::from_value(serde_json::json!({
            "host": "h", "disk_free": 1, "disk_total": 1, "agents": 0,
            "repos": ["o/r"], "claude_untrusted": untrusted,
        }))
        .unwrap();
        event(id, mins, "s", Known::HostHealth(Box::new(d)))
    }

    #[test]
    fn a_trust_blocked_reviewer_spawn_raises_one_ask_with_its_action_and_cost_then_withdraws() {
        let mut log = fixture();
        log.push(reviewer_spawn("sp7", 0, RV, 7));
        log.push(spawn_failed("sp7", 2, RV, &trust_error()));
        let cfg = Config::default();
        assert_eq!(cfg.escalate_min, 15);
        let s = fold(&log);
        assert!(escalations(&s, "h", at(16), &cfg).is_empty(), "held 14 min");
        assert!(
            escalations(&s, "elsewhere", at(30), &cfg).is_empty(),
            "only the root's host escalates"
        );
        let got = escalations(&s, "h", at(17), &cfg);
        assert_eq!(got.len(), 1, "{got:?}");
        let Step::Raise {
            to,
            cause,
            question,
            action,
        } = &got[0]
        else {
            panic!("{got:?}")
        };
        assert_eq!((to.as_str(), cause.as_str()), (ROOT, "claude-trust@h"));
        assert!(question.contains("o/r#7"), "the PR waiting: {question}");
        assert!(question.contains("1 agent"), "{question}");
        assert!(question.contains("0.2 h"), "15 min held: {question}");
        assert!(
            action.contains("on h") && action.contains("o/r") && action.contains("trust"),
            "{action}"
        );
        // Published, it is the one card: a second PR blocked by the same cause adds nothing.
        log.push(raised("esc1", 17, &got[0]));
        log.push(reviewer_spawn("sp8", 20, "agent:h/s/rv8", 8));
        log.push(spawn_failed("sp8", 21, "agent:h/s/rv8", &trust_error()));
        let s = fold(&log);
        assert!(s.asks["esc1"].cause.is_some());
        assert!(escalations(&s, "h", at(60), &cfg).is_empty());
        // The operator trusts the folder: the host's health stops listing it, and the ask goes.
        log.push(health("hh", 70, &[]));
        let s = fold(&log);
        let got = escalations(&s, "h", at(71), &cfg);
        assert!(
            matches!(&got[..], [Step::Withdraw { ask, .. }] if ask == "esc1"),
            "{got:?}"
        );
    }

    #[test]
    fn a_quota_stop_raises_only_when_no_fallback_runs_and_the_reset_is_far() {
        let quota = |id: &str, agent: &str, until: i64| {
            event(
                id,
                0,
                "s",
                Known::AgentStuck(AgentStuck {
                    agent: agent.into(),
                    cause: Some(StuckCause::Quota),
                    detail: "out of quota".into(),
                    until: Some(at(until)),
                    session: None,
                }),
            )
        };
        let cfg = Config::default();
        let mut log = fixture();
        log.push(quota("q", WORKER, 300));
        let s = fold(&log);
        let got = escalations(&s, "h", at(20), &cfg);
        assert!(
            matches!(&got[..], [Step::Raise { cause, .. }] if cause.starts_with("quota:")),
            "{got:?}"
        );
        // Raised, it stays while the reset nears: only the quota lifting withdraws it.
        let mut asked = log.clone();
        asked.push(raised("esc1", 20, &got[0]));
        assert!(escalations(&fold(&asked), "h", at(290), &cfg).is_empty());
        // The reset is near: it clears itself.
        let mut near = fixture();
        near.push(quota("q", WORKER, 30));
        assert!(escalations(&fold(&near), "h", at(20), &cfg).is_empty());
        // The on_quota fallback took the work: nothing to ask.
        let mut handed = log.clone();
        let mut h = reviewer_spawn("handoff", 1, "agent:h/s/fallback", 1);
        if let Body::Known(Known::SpawnRequested(r)) = &mut h.body {
            r.replaces = Some(WORKER.into());
        }
        handed.push(h);
        assert!(escalations(&fold(&handed), "h", at(20), &cfg).is_empty());
    }

    #[test]
    fn a_host_raised_ask_is_valid_without_a_task_shows_in_the_inbox_and_the_host_withdraws_it() {
        let e = Envelope::new(
            actor(),
            "s",
            Known::AskRaised(AskRaised {
                question: "q".into(),
                options: Vec::new(),
                recommendation: None,
                context: None,
                cause: Some("claude-trust@h".into()),
            }),
        );
        assert!(parse_strict(&serde_json::to_value(&e).unwrap()).is_ok());
        let mut forged = e.clone().task(TASK);
        forged.actor = Actor {
            kind: ActorKind::Agent,
            id: WORKER.into(),
        };
        assert!(
            parse_strict(&serde_json::to_value(&forged).unwrap()).is_err(),
            "only a host sets cause"
        );
        let mut s = State::default();
        s.apply(&e.clone().into_event());
        let inbox = s.inbox();
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].level, Level::RootCoordinator);
        let ask = &s.asks[&e.id];
        assert!(s.may_withdraw("host:other", ask), "the root may move hosts");
        assert!(!s.may_withdraw("agent:h/s/x", ask));
        s.apply(&role("role-root", 0, ROOT, Level::RootCoordinator, None));
        assert!(s.may_withdraw(ROOT, &s.asks[&e.id].clone()));
    }

    const CX: &str = "agent:h/s/cx";

    fn codex_up() -> Event {
        let mut e = up("up-cx", 0, CX);
        if let Body::Known(Known::AgentUp(u)) = &mut e.body {
            u.kind = Some("codex".into());
        }
        e
    }

    fn stuck_on(id: &str, cause: StuckCause, detail: &str) -> Event {
        event(
            id,
            0,
            "s",
            Known::AgentStuck(AgentStuck {
                agent: CX.into(),
                cause: Some(cause),
                detail: detail.into(),
                until: None,
                session: None,
            }),
        )
    }

    fn causes(log: &[Event], mins: i64) -> Vec<String> {
        escalations(&fold(log), "h", at(mins), &Config::default())
            .into_iter()
            .filter_map(|s| match s {
                Step::Raise { cause, .. } => Some(cause),
                Step::Withdraw { .. } => None,
            })
            .collect()
    }

    #[test]
    fn an_agent_stopped_at_a_dialog_or_logged_out_raises_its_cause_and_a_plain_prompt_does_not() {
        use crate::spawn::{HOOK_REVIEW_CAUSE, SWITCH_PICKER_CAUSE};
        let with = |e: Event| {
            let mut log = fixture();
            log.push(codex_up());
            log.push(e);
            log
        };
        let hooks = with(stuck_on("st", StuckCause::Permission, HOOK_REVIEW_CAUSE));
        assert_eq!(causes(&hooks, 15), ["codex-hooks@h"]);
        let login = with(stuck_on("st", StuckCause::Account, "not logged in"));
        assert_eq!(causes(&login, 15), ["login:codex@h"]);
        let mut picker = with(stuck_on("st", StuckCause::Quota, SWITCH_PICKER_CAUSE));
        assert_eq!(causes(&picker, 15), ["codex-picker@h"]);
        // The fleet answers nothing, but a plain permission prompt is the lead's tell, not an ask.
        let plain = with(stuck_on(
            "st",
            StuckCause::Permission,
            "a permission or trust prompt waits",
        ));
        assert!(causes(&plain, 60).is_empty());
        // The picker's on_quota fallback took the work.
        let mut h = reviewer_spawn("handoff", 1, "agent:h/s/fallback", 1);
        if let Body::Known(Known::SpawnRequested(r)) = &mut h.body {
            r.replaces = Some(CX.into());
        }
        picker.push(h);
        assert!(causes(&picker, 15).is_empty());
    }

    #[test]
    fn an_answered_escalation_is_not_raised_again_until_its_cause_clears_and_comes_back() {
        let mut log = fixture();
        log.push(reviewer_spawn("sp7", 0, RV, 7));
        log.push(spawn_failed("sp7", 0, RV, &trust_error()));
        let got = escalations(&fold(&log), "h", at(15), &Config::default());
        log.push(raised("esc1", 15, &got[0]));
        let mut answer = event(
            "ans1",
            20,
            "s",
            Known::AskAnswered(AskAnswered {
                answer: "on it".into(),
                approve: false,
                approves: None,
                msg: "m".into(),
            }),
        );
        answer.re = Some("esc1".into());
        log.push(answer);
        assert!(causes(&log, 60).is_empty(), "answered: not asked again");
        // Cleared and withdrawn, then a new spawn stalls on the same dialog: a new ask.
        log.push(health("hh", 70, &[]));
        let mut w = event(
            "w1",
            71,
            "s",
            Known::AskWithdrawn(AskWithdrawn {
                reason: "cleared".into(),
            }),
        );
        w.re = Some("esc1".into());
        log.push(w);
        log.push(reviewer_spawn("sp9", 80, "agent:h/s/rv9", 9));
        log.push(spawn_failed("sp9", 81, "agent:h/s/rv9", &trust_error()));
        assert!(causes(&log, 95).is_empty(), "held 14 min");
        assert_eq!(causes(&log, 96), ["claude-trust@h"]);
    }

    #[test]
    fn a_host_escalation_rings_the_root_at_once_with_its_action_and_once() {
        let mut log = fixture();
        log.push(reviewer_spawn("sp7", 0, RV, 7));
        log.push(spawn_failed("sp7", 0, RV, &trust_error()));
        let got = escalations(&fold(&log), "h", at(15), &Config::default());
        log.push(raised("esc1", 15, &got[0]));
        let s = fold(&log);
        let rung = asks(&s, &log, "h", at(15), &Config::default());
        assert_eq!(rung.len(), 1, "not after ask_min: {rung:?}");
        assert_eq!(
            (rung[0].kind, rung[0].reference.as_str()),
            ("DECISION", "esc1")
        );
        assert!(
            rung[0].text.contains("the one action: on h"),
            "{}",
            rung[0].text
        );
        let mut sent = event(
            "dec1",
            15,
            "s",
            Known::MsgSent(MsgSent {
                to: ROOT.into(),
                kind: "DECISION".into(),
                reference: "esc1".into(),
                text: rung[0].text.clone(),
                closes: Vec::new(),
                group: None,
            }),
        );
        sent.re = None;
        log.push(sent);
        assert!(asks(&fold(&log), &log, "h", at(16), &Config::default()).is_empty());
    }

    #[test]
    fn a_later_spawn_that_starts_in_the_same_repository_clears_a_dialog_failure() {
        let hooks = format!("{}; the screen:", crate::spawn::HOOK_REVIEW_CAUSE);
        let mut log = fixture();
        log.push(reviewer_spawn("sp7", 0, RV, 7));
        log.push(spawn_failed("sp7", 0, RV, &hooks));
        assert_eq!(causes(&log, 15), ["codex-hooks@h"]);
        let got = escalations(&fold(&log), "h", at(15), &Config::default());
        log.push(raised("esc1", 15, &got[0]));
        log.push(reviewer_spawn("sp8", 30, "agent:h/s/rv8", 8));
        let mut ok = spawn_failed("sp8", 31, "agent:h/s/rv8", "");
        if let Body::Known(Known::SpawnResult(r)) = &mut ok.body {
            (r.ok, r.error) = (true, None);
        }
        log.push(ok);
        let got = escalations(&fold(&log), "h", at(32), &Config::default());
        assert!(
            matches!(&got[..], [Step::Withdraw { ask, .. }] if ask == "esc1"),
            "{got:?}"
        );
    }
}
