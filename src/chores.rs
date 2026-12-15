//! The host's housekeeping, configured per project in fleet.toml `[chores]`: nudges for a
//! stuck agent, a spawn queue that drains while a profile has a free seat, and a periodic
//! sweep command. The decisions are pure (`classify`, `Nudger::step`, `parse_queue`,
//! `pick`); `serve` runs them against herdr and the log.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration as Wait;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::event::{AgentState, Known, MsgSent};
use crate::host::{Host, herdr_call, short};
use crate::state::State;

/// `[chores]` in fleet.toml. Every part is off unless its table is present.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub nudge: Option<NudgeCfg>,
    pub queue: Option<QueueCfg>,
    pub sweep: Option<SweepCfg>,
}

/// `[chores.nudge]`: which agents get the nudges, and what else counts as an unsent prompt.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NudgeCfg {
    /// The programs nudged (`agent.kind`).
    #[serde(default = "default_kinds")]
    pub kinds: Vec<String>,
    /// A line near the bottom of the screen holding one of these means a message sits queued
    /// behind a busy turn, so Enter sends it. The program's own hint is always one.
    #[serde(default)]
    pub unsent_hints: Vec<String>,
}

fn default_kinds() -> Vec<String> {
    vec!["devin".into()]
}

/// `[chores.queue]`: issues waiting for a seat.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueCfg {
    /// One entry per line: `owner/repo#N [scope words]`. `#` starts a comment. A line that is
    /// not an issue reference is left alone. Absolute, or `~/…`.
    pub file: String,
    /// Short names for a repository: with `"dv-" = "owner/repo"`, the line `dv-12` is
    /// `owner/repo#12`. The longest matching prefix wins; the rest of the word must be digits.
    #[serde(default)]
    pub aliases: BTreeMap<String, String>,
    /// The profile every entry spawns with; its `cap` is the number of seats.
    pub profile: String,
    /// Only the host with this name drains the queue; absent, every host that has the file.
    #[serde(default)]
    pub on: Option<String>,
    /// Where a queued agent is spawned (`spawn --host`); absent, on the host that drains the queue.
    #[serde(default)]
    pub spawn_host: Option<String>,
    /// The agent the spawns are written as (`spawn --as`), and so the new agent's lead:
    /// `agent:<host>/<session>/<name>`. The host has no agent identity of its own.
    #[serde(default, rename = "as")]
    pub write_as: Option<String>,
}

/// `[chores.sweep]`: a command run in the project checkout.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SweepCfg {
    /// The program and its arguments, run without a shell, in the checkout.
    pub run: Vec<String>,
    #[serde(default = "default_every")]
    pub every_min: u64,
    /// Only the host with this name runs it; absent, every host that serves the checkout.
    #[serde(default)]
    pub on: Option<String>,
}

fn default_every() -> u64 {
    5
}

impl Config {
    /// What fleet.toml may not say: an empty command, a zero interval.
    pub fn check(&self, profiles: &BTreeMap<String, crate::spawn::Profile>) -> Result<(), String> {
        if let Some(s) = &self.sweep
            && (s.run.is_empty() || s.every_min == 0)
        {
            return Err("[chores.sweep] needs a `run` command and every_min >= 1".into());
        }
        if let Some(q) = &self.queue {
            match profiles.get(&q.profile) {
                None => return Err(format!("[chores.queue] profile {:?} is unknown", q.profile)),
                Some(p) if p.cap.is_none() => {
                    return Err(format!(
                        "[chores.queue] profile {:?} has no `cap`: the queue needs a seat count",
                        q.profile
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

// ---------- the spawn queue ----------

/// One queue line that names an issue.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    /// The line as written, for removing it.
    pub line: String,
    /// `owner/repo#N`.
    pub target: String,
    pub scope: Option<String>,
    /// The word as written when it was a short name (`dv-proj-12`): the agent and its branch
    /// are named by it, so two repositories' issue 12 never share a name.
    pub name: Option<String>,
}

/// `owner/repo#N` — what `agent-fleet spawn` takes.
fn is_target(w: &str) -> bool {
    let Some((repo, n)) = w.split_once('#') else {
        return false;
    };
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    let ok = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    ok(owner) && ok(name) && !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())
}

/// `dv-12` as `owner/repo#12` under the longest matching alias.
fn alias_target(word: &str, aliases: &BTreeMap<String, String>) -> Option<String> {
    let (prefix, repo) = aliases
        .iter()
        .filter(|(p, _)| word.starts_with(p.as_str()))
        .max_by_key(|(p, _)| p.len())?;
    let n = &word[prefix.len()..];
    (!n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then(|| format!("{repo}#{n}"))
}

/// The entries of a queue file, in order. Comments, blanks and other bookkeeping lines are
/// not entries.
pub fn parse_queue(text: &str, aliases: &BTreeMap<String, String>) -> Vec<Entry> {
    text.lines()
        .filter_map(|l| {
            let t = l.trim();
            if t.is_empty() || t.starts_with('#') {
                return None;
            }
            let (target, rest) = t.split_once(char::is_whitespace).unwrap_or((t, ""));
            let word = target;
            let aliased = alias_target(word, aliases);
            let name = aliased.is_some().then(|| word.to_string());
            let target = aliased.unwrap_or_else(|| word.to_string());
            is_target(&target).then(|| Entry {
                name,
                line: l.to_string(),
                target,
                scope: Some(rest.trim().to_string()).filter(|s| !s.is_empty()),
            })
        })
        .collect()
}

/// `text` without the first line equal to `line`.
pub fn drop_line(text: &str, line: &str) -> String {
    let mut gone = false;
    let mut out = String::with_capacity(text.len());
    for l in text.split_inclusive('\n') {
        if !gone && l.trim_end_matches(['\n', '\r']) == line {
            gone = true;
            continue;
        }
        out.push_str(l);
    }
    out
}

/// What a pass does with the queue: entries whose issue already has a live agent leave the
/// queue, entries with a request in flight wait, and as many of the rest as there are free
/// seats spawn.
#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    pub drop: Vec<Entry>,
    pub spawn: Vec<Entry>,
}

pub fn pick(
    entries: &[Entry],
    live: &HashSet<String>,
    pending: &HashSet<String>,
    seats: usize,
) -> Plan {
    let mut plan = Plan::default();
    for e in entries {
        if live.contains(&e.target) {
            plan.drop.push(e.clone());
        } else if pending.contains(&e.target) {
            // requested, not answered: the line stays until the agent is up, so a request
            // that expires unanswered loses nothing
        } else if plan.spawn.len() < seats && !plan.spawn.iter().any(|s| s.target == e.target) {
            plan.spawn.push(e.clone());
        }
    }
    plan
}

/// The spawns that hold a seat and their issue, fleet-wide as `spawn` counts them: those of
/// live agents on any host, and requests not yet answered and not past `REQUEST_MAX_AGE` (older
/// ones are expired by their host, so they hold nothing).
pub fn holders(s: &State, now: DateTime<Utc>) -> Vec<&crate::state::Spawn> {
    let mut out: Vec<&crate::state::Spawn> =
        s.agents.keys().filter_map(|id| s.spawn_of(id)).collect();
    for sp in s.spawns.values() {
        if sp.result().is_none()
            && now - sp.since <= crate::spawn::REQUEST_MAX_AGE
            && !out.iter().any(|o| o.request.agent == sp.request.agent)
        {
            out.push(sp);
        }
    }
    out
}

fn target_of(sp: &crate::state::Spawn) -> String {
    format!(
        "{}#{}",
        sp.request.repo,
        sp.request.issue.unwrap_or_default()
    )
}

/// The issues with a live agent, and those with a request in flight (`holders` less the live).
pub fn issue_sets(s: &State, now: DateTime<Utc>) -> (HashSet<String>, HashSet<String>) {
    let live: HashSet<String> = s
        .agents
        .keys()
        .filter_map(|id| s.spawn_of(id))
        .map(target_of)
        .collect();
    let pending = holders(s, now)
        .iter()
        .map(|sp| target_of(sp))
        .filter(|t| !live.contains(t))
        .collect();
    (live, pending)
}

/// The issues a request touched in the last `COOLDOWN` and that have no live agent to show for
/// it: answered (failed, or ok but the agent is gone) or past `REQUEST_MAX_AGE` with nobody
/// answering. They are not tried again yet, whatever the cause.
pub fn cooling(s: &State, now: DateTime<Utc>) -> HashSet<String> {
    s.spawns
        .values()
        .filter(|sp| match (sp.result(), sp.answered()) {
            (Some(_), Some(t)) => now - t < COOLDOWN,
            (None, _) => {
                let over = now - (sp.since + crate::spawn::REQUEST_MAX_AGE);
                over >= Duration::zero() && over < COOLDOWN
            }
            _ => false,
        })
        .map(target_of)
        .collect()
}

const COOLDOWN: Duration = Duration::minutes(10);

// ---------- a queue line's state ----------

/// Where a queue line stands. No slot is queued; a finished line leaves the file. Kept beside
/// the queue file (`<file>.state`, by target), so a host restart forgets nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Slot {
    /// `spawn` wrote this `spawn.requested`; only its result moves the line.
    Requested { spawn: String, at: DateTime<Utc> },
    /// The attempt failed: not tried again before `until`.
    Cooling { until: DateTime<Utc> },
}

pub type Slots = BTreeMap<String, Slot>;

/// What can happen to a line.
#[derive(Debug, Clone, Copy)]
pub enum Move<'a> {
    /// `spawn` wrote this request.
    Requested(&'a str),
    /// Nothing was requested: the issue's state is unknown or `spawn` failed.
    Failed,
    /// The `spawn.result` of request `re`.
    Answered {
        re: &'a str,
        ok: bool,
        at: DateTime<Utc>,
    },
    /// Time passed.
    Tick,
}

#[derive(Debug, PartialEq)]
pub enum Next {
    Slot(Option<Slot>),
    /// The line is done and leaves the file.
    Done,
}

/// The whole transition table; `None` refuses the move.
pub fn next(cur: Option<&Slot>, mv: &Move, now: DateTime<Utc>) -> Option<Next> {
    let cool = |from: DateTime<Utc>| {
        Next::Slot(Some(Slot::Cooling {
            until: from + COOLDOWN,
        }))
    };
    match (cur, *mv) {
        (None, Move::Requested(id)) => Some(Next::Slot(Some(Slot::Requested {
            spawn: id.to_string(),
            at: now,
        }))),
        (None, Move::Failed) => Some(cool(now)),
        (Some(Slot::Requested { spawn, .. }), Move::Answered { re, ok, at }) if spawn == re => {
            Some(if ok { Next::Done } else { cool(at) })
        }
        (Some(Slot::Requested { at, .. }), Move::Tick) => {
            let expired = *at + crate::spawn::REQUEST_MAX_AGE;
            (now >= expired).then(|| cool(expired))
        }
        (Some(Slot::Cooling { until }), Move::Tick) => (now >= *until).then_some(Next::Slot(None)),
        _ => None,
    }
}

/// Apply `mv` to `target`'s slot; true when the line is done.
fn step(slots: &mut Slots, target: &str, mv: Move, now: DateTime<Utc>) -> bool {
    match next(slots.get(target), &mv, now) {
        Some(Next::Slot(Some(s))) => {
            slots.insert(target.to_string(), s);
        }
        Some(Next::Slot(None)) => {
            slots.remove(target);
        }
        Some(Next::Done) => {
            slots.remove(target);
            return true;
        }
        None => {}
    }
    false
}

/// Move every slot by what the log and the clock say; the targets whose line is done.
fn settle(slots: &mut Slots, s: &State, now: DateTime<Utc>) -> Vec<String> {
    let mut done = Vec::new();
    for (target, slot) in slots.clone() {
        let answered = match &slot {
            Slot::Requested { spawn, .. } => s.spawns.get(spawn).and_then(|sp| {
                Some(Move::Answered {
                    re: spawn,
                    ok: sp.result()?.ok,
                    at: sp.answered()?,
                })
            }),
            Slot::Cooling { .. } => None,
        };
        if step(slots, &target, answered.unwrap_or(Move::Tick), now) {
            done.push(target);
        }
    }
    done
}

/// The request id in what `spawn` printed (`spawn.requested <id> ...`).
fn request_id(stdout: &str) -> Option<&str> {
    stdout
        .lines()
        .find_map(|l| l.strip_prefix("spawn.requested "))?
        .split_whitespace()
        .next()
}

fn slots_file(queue: &Path) -> PathBuf {
    let mut name = queue.as_os_str().to_owned();
    name.push(".state");
    name.into()
}

/// An unreadable file is no slots: the log's pending and cooling requests still hold lines.
fn load_slots(queue: &Path) -> Slots {
    let file = slots_file(queue);
    match std::fs::read(&file) {
        Ok(b) => serde_json::from_slice(&b).unwrap_or_else(|e| {
            eprintln!("agent-fleet host: queue: read {}: {e}", file.display());
            Slots::new()
        }),
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                eprintln!("agent-fleet host: queue: read {}: {e}", file.display());
            }
            Slots::new()
        }
    }
}

fn save_slots(queue: &Path, slots: &Slots) {
    let file = slots_file(queue);
    let tmp = slots_file(&queue.with_extension("tmp"));
    let written = serde_json::to_vec(slots)
        .map_err(std::io::Error::from)
        .and_then(|b| std::fs::write(&tmp, b))
        .and_then(|_| std::fs::rename(&tmp, &file));
    if let Err(e) = written {
        eprintln!("agent-fleet host: queue: write {}: {e}", file.display());
    }
}

// ---------- nudges ----------

/// What a screen asks of the host.
#[derive(Debug, Clone, PartialEq)]
pub enum Sight {
    /// A message sits in the input box or queued behind a busy turn: `text` is what it says
    /// (empty when unreadable), `busy` when the program holds it behind a turn.
    Unsent { text: String, busy: bool },
    /// The program says it is rate limited and when it lifts.
    RateLimit(Duration),
    /// The program stopped with an error and waits for a message.
    Stopped,
}

const BUSY_HINT: &str = "Press Enter to send queued";
const STOPPED: [&str; 2] = ["Send a message to continue", "Something went wrong"];

fn tail(screen: &str, n: usize) -> Vec<&str> {
    let mut v: Vec<&str> = screen.lines().rev().take(n).collect();
    v.reverse();
    v
}

/// The minutes in a `resets in ~N` / `reset in N` on a line.
fn reset_minutes(line: &str) -> Option<i64> {
    let low = line.to_lowercase();
    let at = low.find("reset")?;
    let rest = low[at..]
        .split_once(" in")?
        .1
        .trim_start()
        .trim_start_matches('~');
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    let n: i64 = digits.parse().ok()?;
    let unit = rest[digits.len()..].trim_start();
    Some(if unit.starts_with('h') {
        n * 60
    } else if unit.starts_with('d') {
        n * 1440
    } else if unit.starts_with('s') {
        1
    } else {
        n
    })
}

pub fn classify(screen: &str, hints: &[String]) -> Option<Sight> {
    let bottom = tail(screen, 6);
    let busy = bottom.iter().any(|l| l.contains(BUSY_HINT));
    let hinted = bottom.iter().any(|l| {
        hints
            .iter()
            .any(|h| !h.is_empty() && l.contains(h.as_str()))
    });
    let text = crate::stuck::queued_text(screen).unwrap_or_default();
    if busy || hinted || !text.is_empty() {
        return Some(Sight::Unsent { text, busy });
    }
    let t = tail(screen, 14);
    if let Some(l) = t
        .iter()
        .rev()
        .find(|l| l.to_lowercase().contains("rate limit"))
    {
        return Some(Sight::RateLimit(Duration::minutes(
            reset_minutes(l)
                .or_else(|| t.iter().rev().find_map(|l| reset_minutes(l)))
                .unwrap_or(5),
        )));
    }
    t.iter()
        .any(|l| STOPPED.iter().any(|s| l.contains(s)))
        .then_some(Sight::Stopped)
}

/// What the host does for one agent this pass.
#[derive(Debug, Clone, PartialEq)]
pub enum Act {
    Enter,
    /// One escape, then the same text sent again.
    EscResend(String),
    /// Nothing safe left to type: a human must clear the prompt.
    Blocked(String),
    /// `Continue where you stopped.`
    Continue,
    /// Two escapes, then the continue: the spinner has not moved for `HUNG`.
    Unhang,
}

/// Plain Enters tried against an unsent prompt before its text is re-sent once.
pub const ENTER_TRIES: u32 = 2;
const ENTER_EVERY: Duration = Duration::seconds(55);
const CONTINUE_EVERY: Duration = Duration::minutes(5);
const BLOCKED_EVERY: Duration = Duration::minutes(10);
const HUNG: Duration = Duration::minutes(15);

/// What has been typed at one pane's current sight. `next_nudge` is its transition table.
#[derive(Debug, Default, Clone, PartialEq)]
enum Nudge {
    #[default]
    Clear,
    /// One unsent prompt, seen first without acting: a person may still be typing it.
    Unsent {
        text: String,
        enters: u32,
        last: Option<DateTime<Utc>>,
        blocked: Option<DateTime<Utc>>,
    },
    /// Parked until `due`, then one continue and another park.
    RateLimited {
        due: DateTime<Utc>,
    },
    Stopped {
        last: DateTime<Utc>,
    },
}

/// Where `sight` moves `from` at `now`, and what to type. The caller keeps `from` when the
/// typing fails.
fn next_nudge(from: &Nudge, sight: Option<Sight>, now: DateTime<Utc>) -> (Nudge, Option<Act>) {
    match sight {
        None => (Nudge::Clear, None),
        Some(Sight::Unsent { text, busy }) => match from {
            Nudge::Unsent {
                text: seen,
                enters,
                last,
                blocked,
            } if *seen == text => {
                if last.is_some_and(|t| now - t < ENTER_EVERY) {
                    return (from.clone(), None);
                }
                let enters = enters + 1;
                let mut blocked = *blocked;
                let act = if enters <= ENTER_TRIES {
                    Some(Act::Enter)
                // An Escape would interrupt the turn a busy queue waits behind.
                } else if enters == ENTER_TRIES + 1 && !busy && !text.is_empty() {
                    Some(Act::EscResend(text.clone()))
                } else if blocked.is_some_and(|t| now - t < BLOCKED_EVERY) {
                    None
                } else {
                    blocked = Some(now);
                    Some(Act::Blocked(if text.is_empty() {
                        format!(
                            "a prompt is still in the input after {ENTER_TRIES} Enters; its text cannot be read"
                        )
                    } else {
                        format!("a prompt is still in the input after {ENTER_TRIES} Enters: {text}")
                    }))
                };
                let to = Nudge::Unsent {
                    text,
                    enters,
                    last: Some(now),
                    blocked,
                };
                (to, act)
            }
            // First sighting of this text: its count starts here.
            _ => (
                Nudge::Unsent {
                    text,
                    enters: 0,
                    last: None,
                    blocked: None,
                },
                None,
            ),
        },
        Some(Sight::RateLimit(wait)) => {
            // The first sighting parks until the announced reset, so a still-limited screen
            // cannot defer it forever.
            let due = match from {
                Nudge::RateLimited { due } => *due,
                _ => now + wait,
            };
            if now < due {
                (Nudge::RateLimited { due }, None)
            } else {
                let due = now + CONTINUE_EVERY;
                (Nudge::RateLimited { due }, Some(Act::Continue))
            }
        }
        Some(Sight::Stopped) => match from {
            Nudge::Stopped { last } if now - *last < CONTINUE_EVERY => (from.clone(), None),
            _ => (Nudge::Stopped { last: now }, Some(Act::Continue)),
        },
    }
}

/// One agent's nudge state across passes.
#[derive(Debug, Default)]
pub struct Nudger {
    nudge: Nudge,
    /// Independent of `nudge`: a spinner can freeze over any sight.
    spin: Option<(u64, DateTime<Utc>)>,
    /// The agent is mid-turn: what its output says about limits or errors is not a stop.
    pub working: bool,
}

/// The screen with its timers and spinner glyphs taken out, hashed.
fn spinner_hash(screen: &str) -> Option<u64> {
    let t = tail(screen, 25);
    if !t.iter().any(|l| l.contains("(esc")) {
        return None;
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for l in t {
        let kept: String = l
            .chars()
            .filter(|c| !c.is_ascii_digit() && !('\u{2800}'..='\u{28ff}').contains(c))
            .collect();
        kept.hash(&mut h);
    }
    Some(h.finish())
}

impl Nudger {
    pub fn step(&mut self, screen: &str, hints: &[String], now: DateTime<Utc>) -> Option<Act> {
        let mut sight = classify(screen, hints);
        if self.working && matches!(sight, Some(Sight::RateLimit(_) | Sight::Stopped)) {
            sight = None;
        }
        // A spinner whose screen has not changed for HUNG is a hang, whatever else shows.
        match spinner_hash(screen) {
            None => self.spin = None,
            Some(h) => match self.spin {
                Some((old, since)) if old == h => {
                    if now - since >= HUNG {
                        self.spin = None;
                        return Some(Act::Unhang);
                    }
                }
                _ => self.spin = Some((h, now)),
            },
        }
        let (nudge, act) = next_nudge(&self.nudge, sight, now);
        self.nudge = nudge;
        act
    }
}

// ---------- the host side ----------

/// `Continue where you stopped.`
const CONTINUE: &str = "Continue where you stopped. Keep replies short.";
const UNHUNG: &str =
    "Your last step hung for 15+ minutes and was interrupted. Continue where you stopped.";

/// A pass of each part runs this often at most (the sweep has its own interval).
const EVERY: Duration = Duration::seconds(60);

#[derive(Default)]
pub struct Seen {
    /// Keyed by agent and session: a new incarnation inherits no counts.
    nudgers: HashMap<(String, String), Nudger>,
    last: Option<DateTime<Utc>>,
    swept: HashMap<String, DateTime<Utc>>,
    warned: HashSet<String>,
    sweeping: Arc<std::sync::Mutex<HashSet<String>>>,
    /// Each queue file's slots, the working copy: the file beside it only restores them after
    /// a restart, so a failed write loses no cooldown.
    slots: HashMap<PathBuf, Slots>,
}

fn expand(p: &str) -> PathBuf {
    match p.strip_prefix("~/") {
        Some(rest) => directories::BaseDirs::new()
            .map(|d| d.home_dir().join(rest))
            .unwrap_or_else(|| PathBuf::from(p)),
        None => PathBuf::from(p),
    }
}

async fn keys(host: &Host, name: &str, ks: &[&str]) -> bool {
    herdr_call(
        &host.cfg.herdr_socket,
        "agent.send_keys",
        json!({ "target": name, "keys": ks }),
    )
    .await
    .is_ok()
}

async fn prompt(host: &Host, name: &str, text: &str) -> bool {
    herdr_call(
        &host.cfg.herdr_socket,
        "agent.prompt",
        json!({ "target": name, "text": text }),
    )
    .await
    .is_ok()
}

async fn nudge(
    host: &Arc<Host>,
    s: &State,
    repo: &str,
    cfg: &NudgeCfg,
    seen: &mut Seen,
    now: DateTime<Utc>,
) {
    let prefix = crate::spawn::agent_prefix(&host.cfg.host, &host.cfg.session);
    seen.nudgers
        .retain(|(id, session), _| s.agents.get(id).is_some_and(|a| a.session == *session));
    for (id, a) in &s.agents {
        if !id.starts_with(&prefix)
            || s.spawn_of(id).is_none_or(|sp| sp.request.repo != repo)
            || !a
                .kind
                .as_deref()
                .is_some_and(|k| cfg.kinds.iter().any(|c| c == k))
            || !matches!(
                a.state,
                AgentState::Working | AgentState::Idle | AgentState::Blocked
            )
        {
            continue;
        }
        let Some(screen) = crate::stuck::screen(host, id).await else {
            continue;
        };
        // A selection dialog takes an Enter as an answer: never type into one.
        if crate::stuck::dialog_open(&screen) {
            continue;
        }
        let n = seen
            .nudgers
            .entry((id.clone(), a.session.clone()))
            .or_default();
        n.working = a.state == AgentState::Working;
        let before = n.nudge.clone();
        let Some(act) = n.step(&screen, &cfg.unsent_hints, now) else {
            continue;
        };
        let name = short(id);
        let ok = match &act {
            Act::Enter => keys(host, name, &["enter"]).await,
            Act::EscResend(t) => {
                keys(host, name, &["escape"]).await && {
                    tokio::time::sleep(Wait::from_secs(1)).await;
                    prompt(host, name, t).await
                }
            }
            Act::Continue => prompt(host, name, CONTINUE).await,
            Act::Unhang => {
                let k = keys(host, name, &["escape"]).await;
                tokio::time::sleep(Wait::from_millis(400)).await;
                let k = keys(host, name, &["escape"]).await && k;
                tokio::time::sleep(Wait::from_secs(3)).await;
                k && prompt(host, name, UNHUNG).await
            }
            Act::Blocked(why) => {
                if let Some(to) = crate::doctor::escalate(s, id) {
                    host.publish(host.presence(Known::MsgSent(MsgSent {
                        to: to.to_string(),
                        kind: "BLOCKED".into(),
                        reference: name.to_string(),
                        text: format!("{name}: {why}; nothing sent. Clear it by hand."),
                        closes: Vec::new(),
                        group: None,
                    })))
                    .await;
                }
                true
            }
        };
        // Nothing was typed: the next pass tries the same step again.
        if !ok {
            n.nudge = before;
        }
        eprintln!(
            "agent-fleet host: nudge {name}: {act:?}{}",
            if ok { "" } else { " FAILED" }
        );
    }
}

/// Spawn what the queue's free seats allow, by running this binary's own `spawn` in the
/// project checkout, so the queue goes through the same routing, caps and brief as a person.
/// Whether `gh issue view --json state` says the issue is closed; `None` when it says nothing
/// usable (the caller then does not spawn).
fn closed_in(json: &[u8]) -> Option<bool> {
    let v: serde_json::Value = serde_json::from_slice(json).ok()?;
    Some(v["state"].as_str()?.eq_ignore_ascii_case("closed"))
}

/// Whether the entry's issue is closed, asked of `gh` (`AGENT_FLEET_GH` names it), 20 s at most.
async fn issue_closed(e: &Entry, gh: &str) -> Option<bool> {
    let (repo, n) = e.target.split_once('#')?;
    let mut c = tokio::process::Command::new(gh);
    c.args(["issue", "view", n, "-R", repo, "--json", "state"]);
    let out = crate::kill::limited(c, Wait::from_secs(20)).await.ok()?;
    out.status.success().then(|| closed_in(&out.stdout))?
}

/// The arguments of the `agent-fleet spawn` that takes one queue entry.
fn spawn_args(e: &Entry, cfg: &QueueCfg) -> Vec<String> {
    // The queue has its own retry and cooldown: a refusal for the limits stays its own.
    let mut a: Vec<String> = [
        "spawn",
        &e.target,
        "--no-wait",
        "--no-queue",
        "--profile",
        &cfg.profile,
    ]
    .map(String::from)
    .into();
    if let Some(sc) = &e.scope {
        a.extend(["--scope".into(), sc.clone()]);
    }
    if let Some(n) = &e.name {
        a.extend(["--name".into(), n.clone(), "--branch".into(), n.clone()]);
    }
    if let Some(h) = &cfg.spawn_host {
        a.extend(["--host".into(), h.clone()]);
    }
    if let Some(w) = &cfg.write_as {
        a.extend(["--as".into(), w.clone()]);
    }
    a
}

/// The programs a queue pass runs: this binary's `spawn`, and `gh`.
struct Bins {
    exe: PathBuf,
    gh: String,
}

async fn queue(
    s: &State,
    cfg: &QueueCfg,
    seats: usize,
    checkout: &Path,
    seen: &mut Seen,
    bins: &Bins,
    now: DateTime<Utc>,
) {
    let file = expand(&cfg.file);
    let text = match std::fs::read_to_string(&file) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            eprintln!("agent-fleet host: queue: read {}: {e}", file.display());
            return;
        }
    };
    let (live, pending) = issue_sets(s, now);
    let cold = cooling(s, now);
    // An entry in flight or cooling holds its line but not a seat: the next one goes first.
    let entries = parse_queue(&text, &cfg.aliases);
    let slots = seen
        .slots
        .entry(file.clone())
        .or_insert_with(|| load_slots(&file));
    let before = slots.clone();
    // A slot whose line a person removed is forgotten: the line added again is queued.
    slots.retain(|t, _| entries.iter().any(|e| &e.target == t));
    let mut handled: Vec<String> = Vec::new();
    for target in settle(slots, s, now) {
        eprintln!("agent-fleet host: queue: dropped {target} (spawned)");
        handled.extend(
            entries
                .iter()
                .find(|e| e.target == target)
                .map(|e| e.line.clone()),
        );
    }
    let mut hold = pending;
    hold.extend(cold);
    hold.extend(slots.keys().cloned());
    let open: Vec<Entry> = entries
        .into_iter()
        .filter(|e| !handled.contains(&e.line))
        .collect();
    let plan = pick(&open, &live, &hold, seats);
    for e in &plan.drop {
        slots.remove(&e.target);
        handled.push(e.line.clone());
        eprintln!(
            "agent-fleet host: queue: dropped {} (already live)",
            e.target
        );
    }
    for e in &plan.spawn {
        // A line for a closed issue is stale work: it leaves the queue unspawned. An answer
        // that cannot be had holds the line for the next pass.
        match issue_closed(e, &bins.gh).await {
            Some(true) => {
                handled.push(e.line.clone());
                eprintln!(
                    "agent-fleet host: queue: dropped {} (issue closed)",
                    e.target
                );
                continue;
            }
            Some(false) => {}
            None => {
                // cool it like a failed spawn: the next line gets the seat
                step(slots, &e.target, Move::Failed, now);
                eprintln!(
                    "agent-fleet host: queue: {} state unknown, retry in 10m",
                    e.target
                );
                continue;
            }
        }
        let mut c = tokio::process::Command::new(&bins.exe);
        c.args(spawn_args(e, cfg));
        c.current_dir(checkout);
        match crate::kill::limited(c, Wait::from_secs(60)).await {
            Ok(o) if o.status.success() => {
                // The line stays: it leaves on its request's ok result, or a live agent.
                // With no id to follow, the log's pending request still holds it.
                if let Some(id) = request_id(&String::from_utf8_lossy(&o.stdout)) {
                    step(slots, &e.target, Move::Requested(id), now);
                }
                eprintln!("agent-fleet host: queue: spawn requested {}", e.target);
            }
            other => {
                step(slots, &e.target, Move::Failed, now);
                let why = match other {
                    Ok(o) => String::from_utf8_lossy(&o.stderr).trim().to_string(),
                    Err(e) => format!("{e:#}"),
                };
                eprintln!(
                    "agent-fleet host: queue: spawn {} FAILED, retry in 10m: {why}",
                    e.target
                );
            }
        }
    }
    // The line goes before its slot: a stop or a failed write in between keeps the slot, so
    // the line is never taken for a fresh one.
    if !rewrite(&file, &handled) {
        for (target, slot) in &before {
            slots.entry(target.clone()).or_insert_with(|| slot.clone());
        }
    }
    if *slots != before {
        save_slots(&file, slots);
    }
}

/// Take `handled` lines out of the file as it is NOW (a person may have appended during a
/// spawn), through a temp file and a rename so a crash never leaves it half written; false
/// when they are still there.
fn rewrite(file: &Path, handled: &[String]) -> bool {
    if handled.is_empty() {
        return true;
    }
    let mut now = match std::fs::read_to_string(file) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("agent-fleet host: queue: read {}: {e}", file.display());
            return false;
        }
    };
    for l in handled {
        now = drop_line(&now, l);
    }
    let tmp = file.with_extension("tmp");
    if let Err(e) = std::fs::write(&tmp, now).and_then(|_| std::fs::rename(&tmp, file)) {
        eprintln!("agent-fleet host: queue: write {}: {e}", file.display());
        return false;
    }
    true
}

async fn sweep(cfg: SweepCfg, checkout: PathBuf) {
    let mut c = tokio::process::Command::new(&cfg.run[0]);
    c.args(&cfg.run[1..]).current_dir(&checkout);
    match crate::kill::limited(c, Wait::from_secs(15 * 60)).await {
        Ok(o) => {
            let out = String::from_utf8_lossy(&o.stdout);
            for l in out
                .lines()
                .filter(|l| l.starts_with("removed") || l.starts_with("freed"))
            {
                eprintln!("agent-fleet host: sweep: {l}");
            }
            if !o.status.success() {
                eprintln!(
                    "agent-fleet host: sweep {:?} exited {}: {}",
                    cfg.run,
                    o.status,
                    String::from_utf8_lossy(&o.stderr).trim()
                );
            }
        }
        Err(e) => eprintln!("agent-fleet host: sweep {:?}: {e:#}", cfg.run),
    }
}

/// Whether an `on = "<host>"` key names this host; a name that is not it is logged once, since
/// a typo would otherwise stop the queue or the sweep on every host without a word.
fn on_here(on: &Option<String>, host: &Host, what: &str, repo: &str, seen: &mut Seen) -> bool {
    match on {
        Some(h) if *h != host.cfg.host => {
            if seen.warned.insert(format!("{what}:{repo}")) {
                eprintln!(
                    "agent-fleet host: chores {repo}: {what} is for host {h:?}, this one is {:?}: skipped",
                    host.cfg.host
                );
            }
            false
        }
        _ => true,
    }
}

/// One pass over every project checkout this host knows. Cheap when nothing is configured.
pub async fn serve(host: &Arc<Host>, s: &State, seen: &mut Seen) {
    let now = Utc::now();
    if seen.last.is_some_and(|t| now - t < EVERY) {
        return;
    }
    seen.last = Some(now);
    let checkouts = match host.cfg.checkouts_now() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("agent-fleet host: chores: checkouts: {e:#}");
            return;
        }
    };
    for (repo, dir) in checkouts {
        let fc = match crate::spawn::load_in(&dir, host.cfg.config_dir.as_deref()) {
            Ok((fc, _)) => fc,
            Err(e) => {
                eprintln!("agent-fleet host: chores: {repo}: {e:#}");
                continue;
            }
        };
        let c = &fc.chores;
        // Typing into an agent is a stuck action: only under `host --stuck-act`.
        if let Some(n) = c.nudge.as_ref().filter(|_| host.cfg.stuck_act) {
            nudge(host, s, &repo, n, seen, now).await;
        }
        if let Some(q) = c
            .queue
            .as_ref()
            .filter(|q| on_here(&q.on, host, "queue", &repo, seen))
        {
            let cap = fc.profiles.get(&q.profile).and_then(|p| p.cap).unwrap_or(0) as usize;
            // Seats are the profile's cap for THIS repo, as `spawn` counts them: live agents
            // plus requests not yet answered.
            let used = holders(s, now)
                .iter()
                .filter(|sp| sp.request.repo == repo && sp.request.profile == q.profile)
                .count();
            // One spawn per pass: a hung `spawn` must not hold the host's loop for long.
            let seats = cap.saturating_sub(used).min(1);
            match std::env::current_exe() {
                Ok(exe) => {
                    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
                    queue(s, q, seats, &dir, seen, &Bins { exe, gh }, now).await;
                }
                Err(e) => eprintln!("agent-fleet host: queue: no own binary to spawn with: {e}"),
            }
        }
        if let Some(sw) = c
            .sweep
            .as_ref()
            .filter(|w| on_here(&w.on, host, "sweep", &repo, seen))
        {
            let due = seen
                .swept
                .get(&repo)
                .is_none_or(|t| now - *t >= Duration::minutes(sw.every_min as i64));
            if due
                && seen
                    .sweeping
                    .lock()
                    .is_ok_and(|mut r| r.insert(repo.clone()))
            {
                seen.swept.insert(repo.clone(), now);
                let (running, key) = (seen.sweeping.clone(), repo.clone());
                let (sw, dir) = (sw.clone(), dir.clone());
                tokio::spawn(async move {
                    sweep(sw, dir).await;
                    if let Ok(mut r) = running.lock() {
                        r.remove(&key);
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(min: i64) -> DateTime<Utc> {
        "2026-11-21T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + Duration::minutes(min)
    }

    const BOX: &str = "────────────────────────────────────────\n ❭ fix the login test\n────────────────────────────────────────\nModel: x  Context: 1 / 2 tokens (3%)";
    const QUEUED: &str = "  ○ fix the login test\n────────────────────────────────────────\n ❭ Press Enter to send queued\n────────────────────────────────────────\nModel: x  Context: 1 / 2 tokens (3%)";

    #[test]
    fn queue_lines_are_issue_refs_only() {
        let q = "# waiting\na/b#12\n\nmac/%4\na/b#13 docs only  \nnot a ref\n";
        let e = parse_queue(q, &BTreeMap::new());
        assert_eq!(e.len(), 2);
        assert_eq!(e[0].target, "a/b#12");
        assert_eq!(e[0].scope, None);
        assert_eq!(e[1].target, "a/b#13");
        assert_eq!(e[1].scope.as_deref(), Some("docs only"));
    }

    #[test]
    fn aliases_turn_short_names_into_issue_refs_longest_prefix_first() {
        let a: BTreeMap<String, String> = [
            ("dv-".to_string(), "o/app".to_string()),
            ("dv-x-".to_string(), "o/other".to_string()),
        ]
        .into();
        let e = parse_queue("dv-12 scope\ndv-x-7\ndv-x\ndv-1a\nmac/%3\n", &a);
        let got: Vec<(&str, Option<&str>)> = e
            .iter()
            .map(|e| (e.target.as_str(), e.scope.as_deref()))
            .collect();
        assert_eq!(got, [("o/app#12", Some("scope")), ("o/other#7", None)]);
        // the line is kept as written, so it can be removed from the file
        assert_eq!(e[0].line, "dv-12 scope");
        // a short name names the agent and branch; a full ref leaves the default
        assert_eq!(e[1].name.as_deref(), Some("dv-x-7"));
        assert_eq!(parse_queue("a/b#1", &a)[0].name, None);
    }

    #[test]
    fn drop_line_removes_one_line_and_keeps_the_rest() {
        let q = "# c\na/b#1\na/b#2 x\na/b#1\n";
        assert_eq!(drop_line(q, "a/b#1"), "# c\na/b#2 x\na/b#1\n");
        assert_eq!(drop_line(q, "zzz"), q);
    }

    #[test]
    fn pick_spawns_only_free_seats_and_drops_live_issues() {
        let e = parse_queue("a/b#1\na/b#2\na/b#3\na/b#2\n", &BTreeMap::new());
        let live: HashSet<String> = ["a/b#1".to_string()].into();
        let p = pick(&e, &live, &HashSet::new(), 1);
        assert_eq!(p.drop.len(), 1);
        assert_eq!(p.spawn.len(), 1);
        assert_eq!(p.spawn[0].target, "a/b#2");
        assert!(pick(&e, &live, &HashSet::new(), 0).spawn.is_empty());
        // a request in flight neither spawns again nor leaves the queue
        let flying: HashSet<String> = ["a/b#2".to_string()].into();
        let p = pick(&e, &live, &flying, 2);
        assert_eq!(p.spawn.len(), 1);
        assert_eq!(p.spawn[0].target, "a/b#3");
        assert_eq!(p.drop.len(), 1);
    }

    #[test]
    fn holders_are_live_agents_and_fresh_requests_on_any_host() {
        let req = |agent: &str, host: &str| crate::event::SpawnRequested {
            expect: None,
            name: agent.into(),
            agent: format!("agent:h/s/{agent}"),
            host: host.into(),
            session: "s".into(),
            repo: "o/r".into(),
            issue: Some(1),
            branch: agent.into(),
            profile: "p".into(),
            brief: String::new(),
            level: None,
            lead: None,
            worktree: None,
            replaces: None,
            handoff: None,
            in_place: false,
            why: String::new(),
        };
        let mut st = State::default();
        for (id, host, age) in [("fresh", "h", 1), ("stale", "h", 30), ("other", "x", 1)] {
            st.spawns.insert(
                id.into(),
                crate::state::Spawn::requested(
                    req(id, host),
                    String::new(),
                    String::new(),
                    t(-age),
                ),
            );
        }
        let h = holders(&st, t(0));
        let names: Vec<&str> = h.iter().map(|s| s.request.name.as_str()).collect();
        assert_eq!(names, ["fresh", "other"]);
    }

    #[test]
    fn closed_issue_is_read_from_gh_state_and_unknown_is_not_closed() {
        assert_eq!(closed_in(br#"{"state":"CLOSED"}"#), Some(true));
        assert_eq!(closed_in(br#"{"state":"OPEN"}"#), Some(false));
        assert_eq!(closed_in(b"{}"), None);
        assert_eq!(closed_in(b"not json"), None);
    }

    #[test]
    fn spawn_args_carry_scope_short_name_and_host() {
        let cfg: QueueCfg = toml::from_str(
            "file = \"q\"\nprofile = \"d\"\nspawn_host = \"b\"\nas = \"agent:h/s/lead\"",
        )
        .unwrap();
        let a: BTreeMap<String, String> = [("dv-".to_string(), "o/r".to_string())].into();
        let e = &parse_queue("dv-5 docs only\no/r#6", &a);
        let want: Vec<String> = [
            "spawn",
            "o/r#5",
            "--no-wait",
            "--no-queue",
            "--profile",
            "d",
            "--scope",
            "docs only",
            "--name",
            "dv-5",
            "--branch",
            "dv-5",
            "--host",
            "b",
            "--as",
            "agent:h/s/lead",
        ]
        .map(String::from)
        .into();
        assert_eq!(spawn_args(&e[0], &cfg), want);
        let plain = spawn_args(&e[1], &cfg);
        assert!(!plain.contains(&"--name".to_string()));
        // without `as` no --as is passed (the environment may name the agent)
        let bare: QueueCfg = toml::from_str("file = \"q\"\nprofile = \"d\"").unwrap();
        assert!(!spawn_args(&e[1], &bare).contains(&"--as".to_string()));
    }

    #[test]
    fn a_failed_or_expired_request_cools_its_issue_and_a_pending_one_is_not_live() {
        let spawn = |agent: &str, issue: u64, result: Option<bool>, since: i64| {
            let req = crate::event::SpawnRequested {
                expect: None,
                name: agent.into(),
                agent: format!("agent:h/s/{agent}"),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: Some(issue),
                branch: agent.into(),
                profile: "p".into(),
                brief: String::new(),
                level: None,
                lead: None,
                worktree: None,
                replaces: None,
                handoff: None,
                in_place: false,
                why: String::new(),
            };
            crate::state::Spawn::requested(req, String::new(), String::new(), t(since))
                .with_answer_for_test(
                    result.map(|ok| crate::event::SpawnResult {
                        agent: agent.into(),
                        ok,
                        pane: None,
                        worktree: None,
                        error: None,
                    }),
                    result.map(|_| t(since + 1)),
                )
        };
        let mut st = State::default();
        for (k, sp) in [
            ("recent-fail", spawn("a", 1, Some(false), -3)),
            ("old-fail", spawn("b", 2, Some(false), -30)),
            ("ok", spawn("c", 3, Some(true), -3)),
            ("pending", spawn("d", 4, None, -1)),
            ("expired-silent", spawn("e", 5, None, -20)),
            ("long-expired", spawn("f", 6, None, -60)),
        ] {
            st.spawns.insert(k.into(), sp);
        }
        let cold = cooling(&st, t(0));
        // failed 3 min ago, ok 3 min ago (agent gone), unanswered past 15 min by 5 min
        let want: HashSet<String> = ["o/r#1", "o/r#3", "o/r#5"].map(String::from).into();
        assert_eq!(cold, want);
        let (live, pending) = issue_sets(&st, t(0));
        assert!(live.is_empty());
        assert_eq!(pending, ["o/r#4".to_string()].into());
    }

    fn requested(id: &str) -> Slot {
        Slot::Requested {
            spawn: id.into(),
            at: t(0),
        }
    }

    #[test]
    fn a_queue_slot_moves_only_by_its_table_and_its_own_spawn() {
        let answer = |re, ok| Move::Answered { re, ok, at: t(1) };
        let req = requested("S1");
        let cool = Slot::Cooling { until: t(10) };
        let go = |cur, mv: Move, now| next(cur, &mv, t(now));
        assert_eq!(
            go(None, Move::Requested("S1"), 0),
            Some(Next::Slot(Some(req.clone())))
        );
        assert_eq!(
            go(None, Move::Failed, 0),
            Some(Next::Slot(Some(cool.clone())))
        );
        assert_eq!(go(Some(&req), answer("S1", true), 1), Some(Next::Done));
        assert_eq!(
            go(Some(&req), answer("S1", false), 1),
            Some(Next::Slot(Some(Slot::Cooling { until: t(11) })))
        );
        // another request's answer, a second request, and a requeue before time are refused
        assert_eq!(go(Some(&req), answer("S0", true), 1), None);
        assert_eq!(go(Some(&req), Move::Requested("S2"), 1), None);
        assert_eq!(go(Some(&cool), Move::Requested("S2"), 1), None);
        assert_eq!(go(Some(&cool), Move::Tick, 9), None);
        assert_eq!(go(Some(&cool), Move::Tick, 10), Some(Next::Slot(None)));
        // silent past REQUEST_MAX_AGE cools from the moment it expired
        assert_eq!(go(Some(&req), Move::Tick, 14), None);
        assert_eq!(
            go(Some(&req), Move::Tick, 15),
            Some(Next::Slot(Some(Slot::Cooling { until: t(25) })))
        );
    }

    #[test]
    fn an_answered_ok_request_drops_its_line_even_with_the_agent_gone() {
        let mut slots = Slots::from([("o/r#1".to_string(), requested("S1"))]);
        let mut st = State::default();
        st.spawns.insert(
            "S1".into(),
            serde_json::from_value(serde_json::json!({
                "request": {"name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s",
                    "repo": "o/r", "issue": 1, "branch": "a", "profile": "p", "brief": "",
                    "why": ""},
                "by": "", "project": "", "since": t(0), "answered": t(1),
                "result": {"agent": "a", "ok": true}
            }))
            .unwrap(),
        );
        assert_eq!(settle(&mut slots, &st, t(2)), ["o/r#1".to_string()]);
        assert!(slots.is_empty());
    }

    #[tokio::test]
    async fn a_queue_pass_keeps_its_request_across_a_restart_and_waits_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("q");
        std::fs::write(&file, "o/r#1\n").unwrap();
        let ran = dir.path().join("ran");
        let script = |name: &str, body: String| {
            use std::os::unix::fs::PermissionsExt;
            let p = dir.path().join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let bins = Bins {
            exe: script(
                "fleet",
                format!("echo x >> {}; echo spawn.requested S1", ran.display()),
            ),
            gh: script("gh", r#"echo '{"state":"OPEN"}'"#.into())
                .display()
                .to_string(),
        };
        let cfg: QueueCfg = toml::from_str(&format!(
            "file = {:?}\nprofile = \"d\"",
            file.display().to_string()
        ))
        .unwrap();
        for now in [t(0), t(1)] {
            // a fresh `Seen` is a restarted host
            let mut seen = Seen::default();
            queue(
                &State::default(),
                &cfg,
                1,
                dir.path(),
                &mut seen,
                &bins,
                now,
            )
            .await;
        }
        assert_eq!(std::fs::read_to_string(&ran).unwrap().lines().count(), 1);
        assert_eq!(
            load_slots(&file),
            Slots::from([("o/r#1".into(), requested("S1"))])
        );
    }

    /// The agent finished and retired before any pass saw it live: its request's ok result
    /// still takes the line, so it is not spawned again.
    #[tokio::test]
    async fn a_line_whose_agent_already_retired_leaves_the_file_unspawned() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("q");
        std::fs::write(&file, "o/r#1\n").unwrap();
        save_slots(&file, &Slots::from([("o/r#1".into(), requested("S1"))]));
        let mut st = State::default();
        st.spawns.insert(
            "S1".into(),
            serde_json::from_value(serde_json::json!({
                "request": {"name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s",
                    "repo": "o/r", "issue": 1, "branch": "a", "profile": "p", "brief": "",
                    "why": ""},
                "by": "", "project": "", "since": t(0), "answered": t(1),
                "result": {"agent": "a", "ok": true}
            }))
            .unwrap(),
        );
        let cfg: QueueCfg = toml::from_str(&format!(
            "file = {:?}\nprofile = \"d\"",
            file.display().to_string()
        ))
        .unwrap();
        // no program to run: nothing may be spawned
        let bins = Bins {
            exe: dir.path().join("none"),
            gh: "none".into(),
        };
        let mut seen = Seen::default();
        queue(&st, &cfg, 1, dir.path(), &mut seen, &bins, t(60)).await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "");
        assert!(load_slots(&file).is_empty());
    }

    #[test]
    fn a_failed_answer_cools_and_keeps_the_line_and_an_unanswered_one_waits() {
        let spawn = |answered: serde_json::Value, result: serde_json::Value| {
            serde_json::from_value::<crate::state::Spawn>(serde_json::json!({
                "request": {"name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s",
                    "repo": "o/r", "issue": 1, "branch": "a", "profile": "p", "brief": "",
                    "why": ""},
                "by": "", "project": "", "since": t(0), "answered": answered, "result": result
            }))
            .unwrap()
        };
        let mut slots = Slots::from([("o/r#1".to_string(), requested("S1"))]);
        let mut st = State::default();
        st.spawns.insert(
            "S1".into(),
            spawn(serde_json::Value::Null, serde_json::Value::Null),
        );
        assert!(settle(&mut slots, &st, t(2)).is_empty());
        assert_eq!(slots["o/r#1"], requested("S1"));
        st.spawns.insert(
            "S1".into(),
            spawn(
                serde_json::json!(t(2)),
                serde_json::json!({"agent": "a", "ok": false}),
            ),
        );
        assert!(settle(&mut slots, &st, t(3)).is_empty());
        assert_eq!(slots["o/r#1"], Slot::Cooling { until: t(12) });
    }

    #[test]
    fn a_spawns_printed_id_is_read_back() {
        assert_eq!(
            request_id("task.created X\nspawn.requested 01A spooled (x)\n"),
            Some("01A")
        );
        assert_eq!(request_id("nothing"), None);
    }

    #[test]
    fn config_needs_a_capped_known_profile() {
        let c: Config = toml::from_str("[queue]\nfile = \"q\"\nprofile = \"d\"").unwrap();
        assert!(c.check(&BTreeMap::new()).unwrap_err().contains("unknown"));
        let s: Config = toml::from_str("[sweep]\nrun = []").unwrap();
        assert!(s.check(&BTreeMap::new()).is_err());
        assert!(toml::from_str::<Config>("[sweep]\nrun = [\"x\"]\nbogus = 1").is_err());
        let h: Config = toml::from_str(
            "[queue]\nfile = \"q\"\nprofile = \"d\"\non = \"a\"\nspawn_host = \"b\"\n[sweep]\nrun = [\"x\"]\non = \"a\"",
        )
        .unwrap();
        assert_eq!(h.queue.unwrap().spawn_host.as_deref(), Some("b"));
        assert_eq!(h.sweep.unwrap().on.as_deref(), Some("a"));
    }

    #[test]
    fn classifies_what_a_screen_asks() {
        assert!(matches!(
            classify(BOX, &[]),
            Some(Sight::Unsent { busy: false, .. })
        ));
        match classify(QUEUED, &[]) {
            Some(Sight::Unsent { text, busy }) => {
                assert!(busy);
                assert_eq!(text, "fix the login test");
            }
            o => panic!("{o:?}"),
        }
        assert_eq!(
            classify("x\nRate limit hit, resets in ~7 minutes", &[]),
            Some(Sight::RateLimit(Duration::minutes(7)))
        );
        assert_eq!(classify("Something went wrong", &[]), Some(Sight::Stopped));
        assert_eq!(classify("all fine\n$ ", &[]), None);
        let hint = vec!["Never put secrets".to_string()];
        assert!(classify("Never put secrets here", &hint).is_some());
        assert!(classify("Never put secrets here", &[]).is_none());
    }

    #[test]
    fn enter_twice_then_one_esc_resend_then_blocked() {
        let mut n = Nudger::default();
        assert_eq!(n.step(BOX, &[], t(-1)), None); // first sighting only waits
        assert_eq!(n.step(BOX, &[], t(0)), Some(Act::Enter));
        // too soon for another Enter
        assert_eq!(n.step(BOX, &[], t(0)), None);
        assert_eq!(n.step(BOX, &[], t(1)), Some(Act::Enter));
        assert_eq!(
            n.step(BOX, &[], t(2)),
            Some(Act::EscResend("fix the login test".into()))
        );
        assert!(matches!(n.step(BOX, &[], t(3)), Some(Act::Blocked(_))));
        // one BLOCKED per 10 minutes
        assert_eq!(n.step(BOX, &[], t(4)), None);
        assert!(matches!(n.step(BOX, &[], t(14)), Some(Act::Blocked(_))));
        // a clear screen starts over
        assert_eq!(n.step("$ ", &[], t(15)), None);
        assert_eq!(n.step(BOX, &[], t(16)), None);
        assert_eq!(n.step(BOX, &[], t(17)), Some(Act::Enter));
    }

    #[test]
    fn a_new_unsent_text_starts_its_own_count() {
        let mut n = Nudger::default();
        let other = BOX.replace("fix the login test", "bump the version");
        assert_eq!(n.step(BOX, &[], t(0)), None);
        assert_eq!(n.step(BOX, &[], t(1)), Some(Act::Enter));
        assert_eq!(n.step(BOX, &[], t(2)), Some(Act::Enter));
        assert_eq!(n.step(&other, &[], t(3)), None);
        assert_eq!(n.step(&other, &[], t(4)), Some(Act::Enter));
    }

    #[test]
    fn a_failed_send_does_not_advance_the_nudge() {
        let mut n = Nudger::default();
        n.step(BOX, &[], t(0));
        let before = n.nudge.clone();
        assert_eq!(n.step(BOX, &[], t(1)), Some(Act::Enter));
        n.nudge = before;
        assert_eq!(n.step(BOX, &[], t(2)), Some(Act::Enter));
    }

    #[test]
    fn drop_line_handles_crlf_and_rewrite_keeps_late_appends() {
        assert_eq!(drop_line("a/b#1\r\na/b#2\r\n", "a/b#1"), "a/b#2\r\n");
        let f = std::env::temp_dir().join(format!("chores-q-{}", std::process::id()));
        std::fs::write(&f, "a/b#1\na/b#2\n").unwrap();
        rewrite(&f, &["a/b#1".to_string()]);
        assert_eq!(std::fs::read_to_string(&f).unwrap(), "a/b#2\n");
        std::fs::remove_file(&f).unwrap();
    }

    #[test]
    fn rate_limit_units_and_a_second_block_after_recovery() {
        assert_eq!(
            classify("Rate limit, resets in 2 hours", &[]),
            Some(Sight::RateLimit(Duration::minutes(120)))
        );
        let mut n = Nudger::default();
        n.step(BOX, &[], t(-1)); // first sighting only waits
        n.step(BOX, &[], t(0));
        n.step(BOX, &[], t(1));
        n.step(BOX, &[], t(2));
        assert!(matches!(n.step(BOX, &[], t(3)), Some(Act::Blocked(_))));
        n.step("$ ", &[], t(4));
        n.step(BOX, &[], t(4)); // first sighting waits
        n.step(BOX, &[], t(5));
        n.step(BOX, &[], t(6));
        n.step(BOX, &[], t(7));
        assert!(matches!(n.step(BOX, &[], t(8)), Some(Act::Blocked(_))));
    }

    #[test]
    fn limit_or_error_text_on_a_working_agent_is_not_a_stop() {
        let mut n = Nudger {
            working: true,
            ..Nudger::default()
        };
        assert_eq!(n.step("Something went wrong", &[], t(0)), None);
        assert_eq!(n.step("Rate limit, resets in 1 minute", &[], t(9)), None);
        n.working = false;
        assert_eq!(
            n.step("Something went wrong", &[], t(10)),
            Some(Act::Continue)
        );
    }

    #[test]
    fn a_busy_queue_never_gets_an_escape() {
        let mut n = Nudger::default();
        n.step(QUEUED, &[], t(-1)); // first sighting only waits
        n.step(QUEUED, &[], t(0));
        n.step(QUEUED, &[], t(1));
        assert!(matches!(n.step(QUEUED, &[], t(2)), Some(Act::Blocked(_))));
    }

    #[test]
    fn an_unreadable_prompt_is_blocked_not_retyped() {
        let mut n = Nudger::default();
        n.step("Never put it anywhere", &["Never put".to_string()], t(-1)); // first sighting only waits
        let hint = vec!["Never put".to_string()];
        let s = "Never put it anywhere";
        n.step(s, &hint, t(0));
        n.step(s, &hint, t(1));
        assert!(matches!(n.step(s, &hint, t(2)), Some(Act::Blocked(_))));
    }

    #[test]
    fn rate_limit_waits_for_the_reset_then_continues_once() {
        let mut n = Nudger::default();
        let s = "Rate limit, resets in 3 minutes";
        assert_eq!(n.step(s, &[], t(0)), None);
        assert_eq!(n.step(s, &[], t(2)), None);
        assert_eq!(n.step(s, &[], t(3)), Some(Act::Continue));
        assert_eq!(n.step(s, &[], t(4)), None);
    }

    #[test]
    fn stopped_gets_a_continue_every_five_minutes() {
        let mut n = Nudger::default();
        assert_eq!(
            n.step("Something went wrong", &[], t(0)),
            Some(Act::Continue)
        );
        assert_eq!(n.step("Something went wrong", &[], t(4)), None);
        assert_eq!(
            n.step("Something went wrong", &[], t(5)),
            Some(Act::Continue)
        );
    }

    #[test]
    fn a_frozen_spinner_is_unhung_after_fifteen_minutes() {
        let mut n = Nudger::default();
        let at =
            |m: i64, s: i64| format!("⠋ thinking · {m}m {s}s (esc to interrupt)\nworking on x");
        assert_eq!(n.step(&at(1, 5), &[], t(0)), None);
        // only the timer moves
        assert_eq!(n.step(&at(10, 5), &[], t(9)), None);
        assert_eq!(n.step(&at(16, 5), &[], t(15)), Some(Act::Unhang));
        // a screen that changes restarts the clock
        let mut n = Nudger::default();
        n.step(&at(1, 5), &[], t(0));
        n.step("⠋ thinking (esc to interrupt)\nnow on y", &[], t(10));
        assert_eq!(
            n.step("⠋ thinking (esc to interrupt)\nnow on y", &[], t(20)),
            None
        );
    }
}
