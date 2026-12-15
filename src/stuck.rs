//! Why a stopped agent is stopped. The host reads the tail of its screen through herdr
//! (`agent.read`), `stuck_cause` names ONE cause from it, `check` records it as `agent.stuck`,
//! and `step` picks the single action a cause gets per episode — a `continue`, a key, a
//! handoff or a word to the lead — logged as events.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Datelike, Duration, Utc};
use serde_json::json;

use crate::event::*;
use crate::host::{Host, herdr_call};
use crate::state::{Agent, Quota, State};

/// A stuck agent's cause: `detail` as the screen showed it, `until` when it lifts.
pub struct Cause {
    pub kind: StuckCause,
    pub detail: String,
    pub until: Option<DateTime<Utc>>,
}

impl Cause {
    fn simple(kind: StuckCause, detail: &str) -> Self {
        Self {
            kind,
            detail: detail.into(),
            until: None,
        }
    }
}

/// An out-of-quota agent whose reset is at most this far out is just reported; further out
/// its work moves to the profile's `on_quota`.
pub const QUOTA_WAIT: Duration = Duration::minutes(30);
/// A rate-limit line without a number waits this long before the `continue`.
pub(crate) const RL_DEFAULT: Duration = Duration::minutes(5);

/// The reset of the spent window that matters to this program. agy's report carries the
/// separate Claude/GPT buckets too; they never set the deadline for a Gemini quota stop.
fn spent_reset(
    program: Option<&str>,
    quota: Option<&Quota>,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let q = quota?;
    let spent = q
        .windows
        .iter()
        .filter(|w| w.used_pct >= 100.0)
        .filter_map(|w| w.resets_at)
        .filter(|r| *r > now);
    if program == Some("agy") {
        return q
            .windows
            .iter()
            .filter(|w| matches!(w.name.as_str(), "gemini 5h" | "gemini week"))
            .filter(|w| w.used_pct >= 100.0)
            .filter_map(|w| w.resets_at)
            .filter(|r| *r > now)
            .max();
    }
    spent.min()
}

/// The last `n` non-empty screen lines, joined for a one-line message.
fn last_n(s: &str, n: usize) -> String {
    s.lines()
        .rev()
        .filter(|l| !l.trim().is_empty())
        .take(n)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The message waiting in a Devin input box, read off the screen: the box is the
/// rule-bounded block directly above the model footer (`… Context: …`), the message the
/// lines from `❭` on. `None` when no box can be located; `Some("")` for an empty box.
pub fn queued_text(screen: &str) -> Option<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let rule = |l: &str| l.starts_with(&"─".repeat(10));
    let hold = ["Guide Devin while it works", "Ask Devin to build features"];
    let f = lines
        .iter()
        .rposition(|l| l.contains("Context: ") && !l.starts_with(char::is_whitespace))?;
    if f == 0 || !rule(lines[f - 1]) {
        return None;
    }
    let t = (0..f - 1).rev().find(|&i| rule(lines[i]))?;
    let body = &lines[t + 1..f - 1];
    let s = body.iter().position(|l| l.trim_start().starts_with('❭'))?;
    let first = body[s]
        .trim_start()
        .trim_start_matches('❭')
        .trim()
        .to_string();
    if first.starts_with("Press Enter to send queued") {
        // A busy turn holds its queued messages above the box as `○ ` lines; exactly one
        // is the text, several are ambiguous and are not re-sent.
        let mut ring = Vec::new();
        for l in lines[..t].iter().rev() {
            if let Some(m) = l.trim_start().strip_prefix("○ ") {
                ring.push(m.trim().to_string());
            } else if !l.trim().is_empty() {
                break;
            }
        }
        return if ring.len() == 1 {
            Some(ring.swap_remove(0))
        } else {
            Some(String::new())
        };
    }
    if !hold.iter().any(|h| first.starts_with(h)) {
        let mut parts = vec![first];
        for l in &body[s + 1..] {
            let l = l.trim();
            if !l.is_empty() {
                parts.push(l.to_string());
            }
        }
        return Some(parts.join(" "));
    }
    Some(String::new())
}

/// The program's own alert icons — `✱`/`▲`/`✗`/`✓`, or `[i]`/`[!]`/`[X]`/`[~]` on a
/// legacy terminal. A notice opens with one of them and then its title.
const ALERT_ICONS: [&str; 10] = ["[i]", "[!]", "[x]", "[~]", "✱", "▲", "✗", "✓", "⚠", "ℹ"];

/// `line` opens with an alert icon.
fn alert_icon(line: &str) -> bool {
    let t = line.trim_start();
    ALERT_ICONS
        .iter()
        .any(|i| t.get(..i.len()).is_some_and(|h| h.eq_ignore_ascii_case(i)))
}

/// The text past a leading alert icon — `▲ Quota exhausted` yields `Quota exhausted`;
/// a line with no icon is itself, trimmed.
fn notice_text(line: &str) -> &str {
    let t = line.trim_start();
    for icon in ALERT_ICONS {
        if t.get(..icon.len())
            .is_some_and(|h| h.eq_ignore_ascii_case(icon))
        {
            return t[icon.len()..].trim_start_matches('\u{fe0f}').trim_start();
        }
    }
    t
}

/// Which lines of `screen` are the program's own UI, by position — not by first
/// character. From the input box's top rule down (the box, the `Context:` footer, the
/// status lines under it) everything is the program's. Above it, a `⏺`/`●`/`•`/`⎿`/`│`/
/// `└`/`○`/`❯`/`❭`/`›`/`>` line opens an assistant or tool block that runs to the next
/// blank line or the box; every line inside it is the agent's prose or its tool's
/// output — a hard-wrapped line resumes at column 0 — and so is every indented line
/// (a reply paragraph, printed file contents). The exception is a line opening with an
/// alert icon: the program's notice keeps its shape wherever it sits.
fn chrome_lines(program: Option<&str>, screen: &str) -> Vec<bool> {
    let lines: Vec<&str> = screen.lines().collect();
    let rule = |l: &str| l.starts_with(&"─".repeat(10));
    let prompt = |l: &str| {
        let l = l.trim_start();
        l.starts_with('❭') || l.starts_with('❯') || l.starts_with('›')
    };
    // the input box: the last rule directly above a ❭/❯/› prompt line; with its top
    // scrolled off, the last rule at all still fences the footers below it
    let top = lines
        .iter()
        .enumerate()
        .rev()
        .find(|&(i, l)| rule(l) && lines.get(i + 1).is_some_and(|l| prompt(l)))
        .map(|(i, _)| i)
        .or_else(|| lines.iter().rposition(|l| rule(l)));
    let mut out = vec![true; lines.len()];
    let mut block = false;
    for (i, l) in lines.iter().enumerate() {
        if top.is_some_and(|b| i >= b) {
            break;
        }
        let t = l.trim_start();
        if t.is_empty() {
            block = false;
            continue;
        }
        if t.starts_with(['⏺', '●', '•', '⎿', '│', '└', '○', '❯', '❭', '›', '>'])
        {
            block = true;
            out[i] = false;
        } else if program.is_none_or(|p| p == "devin") && alert_icon(t) {
            // a notice keeps its shape even inside a block
        } else if block || l.starts_with(char::is_whitespace) {
            out[i] = false;
        }
    }
    out
}

/// "reset(s) in ~?N", "retry after N" and friends: the wait a rate-limit line names,
/// including a compound one such as `4h2m29s`.
/// Only a line that is itself about a limit — "git reset in 3 steps" is not one.
pub(crate) fn retry_in(line: &str) -> Option<Duration> {
    let low = line.to_lowercase();
    if !(low.contains("limit") || low.contains("retry") || low.contains("quota")) {
        return None;
    }
    for needle in ["reset", "retry after"] {
        let Some(pos) = low.find(needle) else {
            continue;
        };
        let rest = low[pos + needle.len()..]
            .trim_start_matches(['s', ' '])
            .trim_start();
        let rest = if needle == "reset" {
            let Some(r) = rest.strip_prefix("in") else {
                continue;
            };
            r.trim_start().trim_start_matches('~').trim_start()
        } else {
            rest
        };
        let mut rest = rest;
        let mut total = Duration::zero();
        let mut parts = 0;
        loop {
            let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
            if digits == 0 {
                break;
            }
            let Ok(n) = rest[..digits].parse::<i64>() else {
                break;
            };
            let after = &rest[digits..];
            let unit = after.trim_start();
            let letters = unit.chars().take_while(|c| c.is_ascii_alphabetic()).count();
            let (wait, word) = match unit.chars().next() {
                Some('s') => (Duration::seconds(n), true),
                Some('h') => (Duration::hours(n), true),
                Some('m') => (Duration::minutes(n), true),
                _ => (Duration::minutes(n), false),
            };
            total += wait;
            parts += 1;
            if !word {
                break;
            }
            let letters = letters.max(1);
            rest = unit[letters..].trim_start();
            if !rest.chars().next().is_some_and(|c| c.is_ascii_digit()) {
                break;
            }
        }
        if parts > 0 {
            return Some(total);
        }
    }
    None
}

/// Devin's footer `Context: N / M tokens (P%)`: the percent inside the parens.
fn devin_context_pct(line: &str) -> Option<f64> {
    let low = line.to_lowercase();
    let rest = &low[low.find("context:")?..];
    let t = rest.find("tokens")?;
    if !rest[..t].contains('/') {
        return None;
    }
    let p = rest[t..].find('(')? + t + 1;
    rest[p..].split('%').next()?.trim().parse().ok()
}

/// Claude's `Context left until auto-compact: P%`.
fn claude_context_pct(line: &str) -> Option<f64> {
    let low = line.to_lowercase();
    let rest = low.split("context left until auto-compact:").nth(1)?;
    let rest = rest.trim_start();
    let digits: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    rest[digits.len()..]
        .trim_start()
        .starts_with('%')
        .then(|| digits.parse().ok())?
}

/// Codex's `P% context left` — a count DOWN, so small means full.
fn codex_context_pct(line: &str) -> Option<f64> {
    let low = line.to_lowercase();
    let (before, _) = low.split_once("% context left")?;
    let digits: Vec<char> = before
        .trim_end()
        .chars()
        .rev()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if digits.is_empty() {
        return None;
    }
    digits.into_iter().rev().collect::<String>().parse().ok()
}

/// The line's context fullness, in the program's own anchored shape only: Devin's
/// `Context: N / M tokens (P%)` is full at ≥90%, Claude's `Context left until
/// auto-compact: P%` and Codex's `P% context left` at ≤10%.
fn context_full(program: Option<&str>, line: &str) -> bool {
    let devin = devin_context_pct(line).is_some_and(|p| p >= 90.0);
    let claude = claude_context_pct(line).is_some_and(|p| p <= 10.0);
    let codex = codex_context_pct(line).is_some_and(|p| p <= 10.0);
    match program {
        Some("devin") => devin,
        Some("claude") => claude,
        Some("codex") => codex,
        _ => devin || claude || codex,
    }
}

/// The line is the program's own rate-limit line; `Some(wait)` is the parsed retry
/// window. Devin's notices are Alert titles — a title leads its line, so a reply that
/// mentions one mid-sentence is not a notice.
fn rate_limit_on_screen(program: Option<&str>, line: &str) -> Option<Duration> {
    let wait = retry_in(line);
    if program == Some("devin") {
        let t = notice_text(line).to_lowercase();
        return (t.starts_with("rate limit") || t.starts_with("retry after") || wait.is_some())
            .then(|| wait.unwrap_or(RL_DEFAULT));
    }
    let low = line.to_lowercase();
    (low.contains("rate limit") || low.contains("retry after") || wait.is_some())
        .then(|| wait.unwrap_or(RL_DEFAULT))
}

/// The line is the program's own out-of-quota banner. For Devin — the one program
/// whose replies render as bare indented prose — the pattern is an Alert title and
/// leads its line past the icon.
fn quota_on_screen(program: Option<&str>, line: &str) -> bool {
    let low = line.to_lowercase();
    let title = notice_text(line).to_lowercase();
    let devin = ["quota exhausted", "usage limit", "usage paused"]
        .iter()
        .any(|p| title.starts_with(p));
    let other = low.contains("usage limit") || low.contains("limit reached");
    match program {
        Some("devin") => devin,
        Some("codex") => low.contains("usage limit"),
        Some(_) => other,
        None => devin || low.contains("quota exhausted") || other,
    }
}

/// The line is the program's own error banner — for Devin an Alert title leading the
/// line; its replies can quote one mid-sentence.
fn error_on_screen(program: Option<&str>, line: &str) -> bool {
    let low = line.to_lowercase();
    let generic = low.contains("something went wrong")
        || low.contains("send a message to continue")
        || low.contains("api error");
    let devin = [
        "something went wrong",
        "send a message to continue",
        "api error",
        "an internal error",
        "an unexpected error",
        "connection error",
        "response truncated",
    ]
    .iter()
    .any(|p| notice_text(line).to_lowercase().starts_with(p));
    match program {
        Some("devin") => devin,
        Some(_) => generic,
        None => devin || generic,
    }
}

/// ONE cause for a stopped agent, read off `screen_tail` — only the program's own UI
/// lines carry a signal: everything inside an assistant or tool block, a reply
/// paragraph or a printed file is the agent's prose and never does. `None` means the
/// screen names nothing the host recognizes. The result is a HINT: it may be shown to
/// the lead in a message, but it never drives an action — only the program's own
/// `agent.signal` does that.
pub fn stuck_cause(
    program: Option<&str>,
    screen_tail: &str,
    quota: Option<&Quota>,
    now: DateTime<Utc>,
) -> Option<Cause> {
    let lines: Vec<&str> = screen_tail.lines().collect();
    let chrome = chrome_lines(program, screen_tail);
    let ui = |i: usize| chrome.get(i).copied().unwrap_or(false);
    let t6 = lines.len().saturating_sub(6);
    let t14 = lines.len().saturating_sub(14);
    if lines.iter().enumerate().skip(t6).any(|(i, l)| {
        ui(i) && {
            let low = l.to_lowercase();
            low.contains("press enter to send queued")
                || (low.contains("never put") && low.contains("secret") && low.contains("anywhere"))
        }
    }) || queued_text(screen_tail).is_some_and(|t| !t.is_empty())
    {
        return Some(Cause::simple(
            StuckCause::Unsent,
            "a prompt waits in the input box",
        ));
    }
    let rl = lines
        .iter()
        .enumerate()
        .skip(t14)
        .rev()
        .find_map(|(i, l)| ui(i).then(|| rate_limit_on_screen(program, l)).flatten());
    if let Some(wait) = rl {
        return Some(Cause {
            kind: StuckCause::RateLimit,
            detail: "a rate limit is on screen".into(),
            until: Some(now + wait),
        });
    }
    // `quota` is the program saying it on screen — `agent.quota` only lends the spent
    // window's `resets_at`. An idle agent on an out-of-quota account is just idle.
    if lines
        .iter()
        .enumerate()
        .skip(t14)
        .any(|(i, l)| ui(i) && quota_on_screen(program, l))
    {
        let until = spent_reset(program, quota, now);
        return Some(Cause {
            kind: StuckCause::Quota,
            detail: "the program says its account is out of quota".into(),
            until,
        });
    }
    if let Some(line) = lines
        .iter()
        .enumerate()
        .skip(t14)
        .rev()
        .find(|(i, l)| ui(*i) && context_full(program, l))
        .map(|(_, l)| *l)
    {
        return Some(Cause {
            kind: StuckCause::ContextFull,
            detail: format!("context nearly full: {}", line.trim()),
            until: None,
        });
    }
    if let Some(line) = lines
        .iter()
        .enumerate()
        .skip(t14)
        .rev()
        .find(|(i, l)| ui(*i) && error_on_screen(program, l))
        .map(|(_, l)| *l)
    {
        return Some(Cause {
            kind: StuckCause::Error,
            detail: format!("error on screen: {}", line.trim()),
            until: None,
        });
    }
    None
}

/// Every task `id` owns is finished — it has nothing left to be stuck on.
fn task_closed(s: &State, id: &str) -> bool {
    s.tasks
        .values()
        .any(|t| t.owner_or_finisher() == Some(id) && t.state().is_terminal())
        && !s
            .tasks
            .values()
            .any(|t| t.owner_or_finisher() == Some(id) && !t.state().is_terminal())
}

/// The cause the agent's standing stop record names: a program's own signal, folded to a
/// typed `Stop` (`program` set), or for Devin, which has no hooks, the account-level quota
/// read (`agent.quota` exhausted) while it sits idle. A screen-read record (`program` unset)
/// is the check's own output, not an input — it names no cause of its own.
fn signal_cause(s: &State, id: &str, a: &Agent, now: DateTime<Utc>) -> Option<Cause> {
    match s.episodes.get(id) {
        // A record speaks for the turn it arrived in: anything older than the last
        // working stretch is a replay, not a live cause.
        Some(crate::state::Stop {
            program: Some(stop),
            ..
        }) => {
            if a.worked.is_some_and(|w| stop.since < w) {
                return None;
            }
            let with = |what: &str| match &stop.detail {
                d if !d.is_empty() => format!("{what}: {d}"),
                _ => what.to_string(),
            };
            Some(match &stop.cause {
                crate::state::EpisodeCause::Quota { until } => Cause {
                    kind: StuckCause::Quota,
                    detail: "the program reported its quota exhausted".into(),
                    until: *until,
                },
                crate::state::EpisodeCause::RateLimit { until } => Cause {
                    kind: StuckCause::RateLimit,
                    detail: with("rate limited"),
                    until: *until,
                },
                crate::state::EpisodeCause::Permission => {
                    Cause::simple(StuckCause::Permission, "a permission prompt waits")
                }
                crate::state::EpisodeCause::Question => Cause {
                    kind: StuckCause::Question,
                    detail: with("it asks the principal"),
                    until: None,
                },
                crate::state::EpisodeCause::ContextFull => Cause {
                    kind: StuckCause::ContextFull,
                    detail: with("context nearly full"),
                    until: None,
                },
                crate::state::EpisodeCause::Compacting => Cause::simple(
                    StuckCause::ContextFull,
                    "the program is compacting its context",
                ),
                crate::state::EpisodeCause::Error => Cause {
                    kind: StuckCause::Error,
                    detail: with("error"),
                    until: None,
                },
                crate::state::EpisodeCause::Account => Cause {
                    kind: StuckCause::Account,
                    detail: with("account problem"),
                    until: None,
                },
                _ => Cause {
                    kind: stop.cause.kind(),
                    detail: stop.detail.clone(),
                    until: stop.cause.until(),
                },
            })
        }
        _ => {
            // Devin reports no hooks; its quota is account-level — `agent.quota` exhausted
            // plus a stopped agent IS the structured signal. But only an episode that began
            // at or after the account ran out can be stuck on it: an agent already idle
            // (finished, waiting) when the outage started is just idle.
            if a.kind.as_deref() == Some("devin")
                && s.quotas
                    .get(&format!("{}:devin", a.host))
                    .is_some_and(|q| q.stopped_by_outage(a.since, now))
                && !task_closed(s, id)
            {
                return Some(Cause {
                    kind: StuckCause::Quota,
                    detail: "the program's account is out of quota".into(),
                    until: None,
                });
            }
            None
        }
    }
}

/// What a Devin screen says about the program, when herdr's own status cannot be trusted:
/// after a rate-limit notice herdr may keep a Devin pane `working` (or call it `done`) while
/// it sits at its input box. `Blocked` with the reset is the rate-limit notice as the last
/// thing above an idle box, until the reset; past the reset, or an empty box with no spinner,
/// is `Idle`; a spinner or the busy box is `Working`. `None`: no box found, or text typed in it.
/// The third field says the reset is a clock time off the screen, not a countdown from `now`.
pub(crate) fn devin_screen(
    screen: &str,
    now: DateTime<Utc>,
) -> Option<(AgentState, Option<DateTime<Utc>>, bool)> {
    let lines: Vec<&str> = screen.lines().collect();
    let rule = |l: &str| l.starts_with(&"─".repeat(10));
    let top = (0..lines.len().saturating_sub(1))
        .rev()
        .find(|&i| rule(lines[i]) && lines[i + 1].trim_start().starts_with('❭'))?;
    let input = lines[top + 1].trim_start().trim_start_matches('❭').trim();
    let spinner = lines[top.saturating_sub(4)..]
        .iter()
        .any(|l| l.contains("(esc"));
    if spinner || input.starts_with("Guide Devin while it works") {
        return Some((AgentState::Working, None, false));
    }
    if !(input.is_empty() || input.starts_with("Ask Devin to build features")) {
        return None;
    }
    // The last block above the box: the program's notice opens it with an alert icon. Newer
    // Devins draw the working directory (`● ~/…`) between it and the box.
    let cwd = |l: &str| {
        l.trim_start()
            .strip_prefix('●')
            .is_some_and(|p| p.trim_start().starts_with(['~', '/']))
    };
    let block: Vec<&str> = lines[..top]
        .iter()
        .rev()
        .skip_while(|l| l.trim().is_empty())
        .skip_while(|l| cwd(l))
        .skip_while(|l| l.trim().is_empty())
        .take_while(|l| !l.trim().is_empty())
        .copied()
        .collect();
    // A warning icon: `✓`/`ℹ` open every tool line and info, and a command may name the phrase.
    let limited = block.last().is_some_and(|l| {
        alert_icon(l)
            && !["✓", "ℹ", "[i]"]
                .iter()
                .any(|i| l.trim_start().starts_with(i))
    }) && block
        .iter()
        .any(|l| l.to_lowercase().contains("rate limit"));
    if !limited {
        return Some((AgentState::Idle, None, false));
    }
    let fixed = block.iter().find_map(|l| reset_at(l, now));
    let until = fixed
        .or_else(|| block.iter().find_map(|l| retry_in(l)).map(|w| now + w))
        .unwrap_or(now + RL_DEFAULT);
    let state = if now < until {
        AgentState::Blocked
    } else {
        AgentState::Idle
    };
    Some((state, Some(until), fixed.is_some()))
}

/// Devin's `(at 15:01 UTC)`: the reset as a clock time, from 20 h before `now` to 4 h after.
fn reset_at(line: &str, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let rest = &line[line.find("(at ")? + 4..];
    let (hm, tail) = rest.split_once(' ')?;
    if !tail.starts_with("UTC") {
        return None;
    }
    let (h, m) = hm.split_once(':')?;
    let t = chrono::NaiveTime::from_hms_opt(h.parse().ok()?, m.parse().ok()?, 0)?;
    let at = now.date_naive().and_time(t).and_utc();
    // A reset is minutes to hours ahead; one far behind is an old notice still on screen.
    Some(if at < now - Duration::hours(20) {
        at + Duration::days(1)
    } else if at > now + Duration::hours(4) {
        at - Duration::days(1)
    } else {
        at
    })
}

/// What a program's screen says when herdr's status does not follow its notices: the state,
/// the reset, whether that reset is a clock time off the screen, and the `agent.signal` its
/// notice stands for (#310, #335).
#[derive(Debug, PartialEq)]
pub(crate) struct Screen {
    pub state: AgentState,
    pub until: Option<DateTime<Utc>>,
    pub fixed: bool,
    pub signal: &'static str,
}

/// A program's screen classifier, for the programs herdr calls `done`/`working` while their own
/// notice holds them: Devin at a rate limit, Codex at its usage limit. `tz` is the host's
/// local offset, the zone a screen's wall-clock times are in.
pub(crate) type ScreenReader = fn(&str, DateTime<Utc>, chrono::FixedOffset) -> Option<Screen>;

/// The classifier for `kind`, if it has one.
pub(crate) fn screen_reader(kind: &str) -> Option<ScreenReader> {
    match kind {
        "devin" => Some(|t, now, _| {
            devin_screen(t, now).map(|(state, until, fixed)| Screen {
                state,
                until,
                fixed,
                signal: "rate_limit",
            })
        }),
        "codex" => Some(codex_screen),
        _ => None,
    }
}

/// A Codex screen: its usage-limit notice (`■ You've hit your usage limit. … try again at
/// 9:26 PM.`) as the last block above an empty input box is `Blocked` on quota until the
/// local clock time it names; past it, or with anything else above the box, `Idle`; the
/// working line (`esc to interrupt`) is `Working`. `None`: no box found, or text typed in it.
pub(crate) fn codex_screen(
    screen: &str,
    now: DateTime<Utc>,
    tz: chrono::FixedOffset,
) -> Option<Screen> {
    let lines: Vec<&str> = screen.lines().collect();
    let boxed = |l: &str| l.starts_with("› ") || l == "›";
    let top = (0..lines.len()).rev().find(|&i| boxed(lines[i]))?;
    // Only the footer may follow the box: a prompt line further up is the transcript.
    if lines[top + 1..]
        .iter()
        .filter(|l| !l.trim().is_empty())
        .count()
        > 3
    {
        return None;
    }
    let input = lines[top].trim_start_matches('›').trim();
    let screen = |state, until, fixed| Screen {
        state,
        until,
        fixed,
        signal: "quota",
    };
    let above: Vec<&str> = lines[..top]
        .iter()
        .rev()
        .skip_while(|l| l.trim().is_empty())
        .take_while(|l| !l.trim().is_empty())
        .copied()
        .collect();
    if above.iter().any(|l| l.contains("esc to interrupt")) {
        return Some(screen(AgentState::Working, None, false));
    }
    if !(input.is_empty() || input.starts_with("Ask Codex to do anything")) {
        return None;
    }
    // The notice is one wrapped paragraph opened by the program's `■`.
    let notice = above.iter().rev().copied().collect::<Vec<_>>().join(" ");
    if !(notice.starts_with('■') && notice.to_lowercase().contains("usage limit")) {
        return Some(screen(AgentState::Idle, None, false));
    }
    let until = try_again_at(&notice, now, tz);
    let state = if until.is_none_or(|u| now < u) {
        AgentState::Blocked
    } else {
        AgentState::Idle
    };
    Some(screen(state, until, until.is_some()))
}

/// When a limit the recorded `stop` names lifts: the reset its cause carries; with none,
/// 5 min for a rate limit and `QUOTA_WAIT` for a quota (a notice with no time is re-checked,
/// never held for good).
pub(crate) fn recorded_reset(stop: &crate::state::Program) -> DateTime<Utc> {
    stop.cause.until().unwrap_or_else(|| {
        stop.since
            + if matches!(stop.cause, crate::state::EpisodeCause::RateLimit { .. }) {
                RL_DEFAULT
            } else {
                QUOTA_WAIT
            }
    })
}

/// `until` re-read off a screen names the recorded reset `r` again: the same minute, or that
/// minute a whole number of days away (a bare clock time left on screen past its reset reads
/// as tomorrow's).
pub(crate) fn same_reset(until: DateTime<Utc>, r: DateTime<Utc>) -> bool {
    let off = (until - r).num_minutes().rem_euclid(24 * 60);
    off <= 1 || off >= 24 * 60 - 1
}

/// Codex's `try again at 9:26 PM` (a reset today) or `try again at Dec 4th, 2026 1:15 AM` (on
/// another day), in local wall-clock time. A bare time is the next one within 6 h before `now`
/// to 18 h after (a 5 h window resets hours ahead; an older one is a stale notice).
fn try_again_at(
    notice: &str,
    now: DateTime<Utc>,
    tz: chrono::FixedOffset,
) -> Option<DateTime<Utc>> {
    let low = notice.to_lowercase();
    let rest = &low[low.find("try again at ")? + 13..];
    let words: Vec<&str> = rest
        .split_whitespace()
        .map(|w| w.trim_end_matches(['.', ',']))
        .collect();
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    let first = *words.first()?;
    let month = MONTHS.iter().position(|m| first.starts_with(m));
    let (date, clock) = match month {
        Some(m) => {
            let day: u32 = words
                .get(1)?
                .trim_end_matches(char::is_alphabetic)
                .parse()
                .ok()?;
            let year: i32 = words.get(2)?.parse().ok()?;
            (
                Some(chrono::NaiveDate::from_ymd_opt(year, m as u32 + 1, day)?),
                words.get(3..5)?,
            )
        }
        None => (None, words.get(0..2)?),
    };
    let (h, m) = clock[0].split_once(':')?;
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    let h = match (clock[1], h) {
        ("am", 12) => 0,
        ("am", h) if h < 12 => h,
        ("pm", 12) => 12,
        ("pm", h) if h < 12 => h + 12,
        _ => return None,
    };
    let day = date.unwrap_or_else(|| now.with_timezone(&tz).date_naive());
    let at = day
        .and_time(chrono::NaiveTime::from_hms_opt(h, m, 0)?)
        .and_local_timezone(tz)
        .single()?
        .with_timezone(&Utc);
    if date.is_some() {
        return Some(at);
    }
    Some(if at < now - Duration::hours(6) {
        at + Duration::days(1)
    } else if at > now + Duration::hours(18) {
        at - Duration::days(1)
    } else {
        at
    })
}

/// The cause for a stopped agent: an intentional hold first, then herdr's `blocked` (a
/// permission or trust prompt) and a legitimate resource wait, then the program's own
/// signal, and `waiting` once the agent has worked, `unknown` before that.
pub fn cause_of(s: &State, id: &str, a: &Agent, detected: Option<Cause>) -> Cause {
    if let Some(detail) = crate::doctor::held(s, id) {
        return Cause {
            kind: StuckCause::Held,
            detail,
            until: None,
        };
    }
    // A failed login outranks a prompt on screen and a resource wait: its ACCOUNT tell is the
    // one notice such an agent gets (#460).
    if let Some(
        c @ Cause {
            kind: StuckCause::Account,
            ..
        },
    ) = detected
    {
        return c;
    }
    // A limit blocks too: Devin's rate-limit notice and Codex's usage-limit notice make their
    // host record `blocked` (#310, #335).
    if a.state == AgentState::Blocked
        && detected
            .as_ref()
            .is_none_or(|c| !matches!(c.kind, StuckCause::RateLimit | StuckCause::Quota))
    {
        return Cause::simple(StuckCause::Permission, "a permission or trust prompt waits");
    }
    if let Some((detail, _, _)) = crate::doctor::resource_wait(s, a) {
        return Cause {
            kind: StuckCause::Resource,
            detail,
            until: None,
        };
    }
    detected.unwrap_or_else(|| {
        if matches!(a.state, AgentState::Idle | AgentState::Done) && a.worked.is_some() {
            Cause::simple(StuckCause::Waiting, "idle, nothing blocking on screen")
        } else {
            Cause::simple(StuckCause::Unknown, "no known cause on screen")
        }
    })
}

// ---------- the action, once per episode ----------

/// The `(session, state start)` an episode is once-per: another `agent.up` or another state
/// (a deaf agent's: another unread tell) is a new episode and re-earns the acts.
#[derive(Debug, Clone, PartialEq)]
pub struct EpisodeId {
    session: String,
    since: i64,
}

/// A stopped agent's once-per-episode action state, one per `Seen.episodes` row. `step` moves `Seen` to `Acting` when a
/// cause earns its act; `resolve` moves `Acting` to `Acted` when the write lands or `Failed`
/// when it does not (or had nobody to send to). `Failed` retries the act once on a later
/// pass, then tells the lead of the failure once. Any state/cause/session change is a new
/// episode (`for_cause`); an agent that works or goes down loses the row (`Seen.episodes`).
#[derive(Debug, Default)]
pub enum Episode {
    #[default]
    Clear,
    /// The cause stands; its act is not yet due or did not apply.
    Seen { id: EpisodeId, cause: StuckCause },
    /// An act was chosen and is in flight — `resolve` finishes the move.
    Acting {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
        retried: bool,
        /// A `continue` is what failed, so giving up gives up on it.
        stuck_continue: bool,
    },
    /// Its acts landed: `told` — a tell or a handoff went; `continued` — a rate limit's
    /// `continue` went (only a RateLimit episode ever sets it).
    Acted {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
    },
    /// The chosen act failed; `retried` marks the one retry already spent.
    Failed {
        id: EpisodeId,
        cause: StuckCause,
        told: bool,
        continued: bool,
        retried: bool,
        stuck_continue: bool,
    },
}

impl Episode {
    /// (Re)opens the episode `(a.session, start)` for `kind`: a different id or cause
    /// resets it `Seen`; the standing state of the same one is kept.
    fn for_cause(&mut self, a: &Agent, start: DateTime<Utc>, kind: StuckCause) -> &mut Self {
        let id = EpisodeId {
            session: a.session.clone(),
            since: start.timestamp(),
        };
        let same = match self {
            Self::Seen { id: i, cause: c }
            | Self::Acting {
                id: i, cause: c, ..
            }
            | Self::Acted {
                id: i, cause: c, ..
            }
            | Self::Failed {
                id: i, cause: c, ..
            } => *i == id && *c == kind,
            Self::Clear => false,
        };
        if !same {
            *self = Self::Seen { id, cause: kind };
        }
        self
    }

    /// Its tell or handoff already landed.
    fn told(&self) -> bool {
        matches!(
            self,
            Self::Acting { told: true, .. } | Self::Acted { told: true, .. }
        )
    }

    /// Move the standing state to `Acting` — the act `run` is about to attempt. `told`,
    /// `continued` and the retry budget carry over from whatever stands.
    fn begin(&mut self, cause: StuckCause) {
        let (id, told, continued, retried, stuck_continue) = match self {
            Self::Seen { id, .. } => (id.clone(), false, false, false, false),
            Self::Acting {
                id,
                told,
                continued,
                retried,
                stuck_continue,
                ..
            } => (id.clone(), *told, *continued, *retried, *stuck_continue),
            Self::Acted {
                id,
                told,
                continued,
                ..
            } => (id.clone(), *told, *continued, false, false),
            // Retrying a failure spends the budget: this attempt is the retry.
            Self::Failed {
                id,
                told,
                continued,
                stuck_continue,
                ..
            } => (id.clone(), *told, *continued, true, *stuck_continue),
            Self::Clear => return,
        };
        *self = Self::Acting {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        };
    }

    /// `run`'s outcome moves `Acting` on: the episode has acted, or the act `Failed` and
    /// earns one retry.
    fn resolve(&mut self, act: &Act, ok: bool) {
        let Self::Acting {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        } = self
        else {
            return;
        };
        *self = if ok {
            Self::Acted {
                id: id.clone(),
                cause: *cause,
                told: *told || matches!(act, Act::Tell { .. } | Act::Handoff { .. }),
                continued: *continued || matches!(act, Act::Continue),
            }
        } else {
            Self::Failed {
                id: id.clone(),
                cause: *cause,
                told: *told,
                continued: *continued,
                retried: *retried,
                stuck_continue: *stuck_continue || matches!(act, Act::Continue),
            }
        };
    }

    /// No act could be built at all — nobody to tell — so the act is owed; a retry already
    /// spent stays spent.
    fn fail(&mut self) {
        let (id, cause, told, continued, retried, stuck_continue) = match self {
            Self::Seen { id, cause } => (id.clone(), *cause, false, false, false, false),
            Self::Acting {
                id,
                cause,
                told,
                continued,
                retried,
                stuck_continue,
            }
            | Self::Failed {
                id,
                cause,
                told,
                continued,
                retried,
                stuck_continue,
            } => (
                id.clone(),
                *cause,
                *told,
                *continued,
                *retried,
                *stuck_continue,
            ),
            Self::Acted { .. } | Self::Clear => return,
        };
        *self = Self::Failed {
            id,
            cause,
            told,
            continued,
            retried,
            stuck_continue,
        };
    }
}

/// What the host does for a cause; every variant lands in the log as an event or a key.
/// Only a structured signal ever earns one: `continue` for a rate limit, a handoff for
/// quota far out. Everything else is a tell to the lead.
pub enum Act {
    /// `continue` once, as a doorbell to the agent itself.
    Continue,
    /// A `msg.sent` to the lead (`to`), `kind` the cause's name.
    Tell {
        to: String,
        kind: String,
        text: String,
    },
    /// Hand the agent's work to profile `to` (a `spawn.requested` with `replaces`).
    Handoff { to: String, extra: String },
}

fn tell(s: &State, id: &str, kind: StuckCause, text: String) -> Option<Act> {
    // A lead outside the fleet tree is never rung on the fleet's own initiative.
    let to = crate::doctor::escalate(s, id)
        .filter(|l| s.in_tree(l))
        .or_else(|| s.coordinator())?;
    Some(Act::Tell {
        to: to.to_string(),
        kind: kind.name().to_uppercase(),
        text,
    })
}

/// The facts `step` reads for one pass: the agent, the screen hint text for the message, and
/// the caller's lookups — `handoff` is the vetted `on_quota` profile a `quota` cause may be
/// handed to.
pub struct Ctx<'a> {
    pub s: &'a State,
    pub id: &'a str,
    pub a: &'a Agent,
    pub hint: &'a str,
    pub now: DateTime<Utc>,
    pub handoff: Option<&'a str>,
}

/// The one action a cause earns this pass, or `None`. `Seen` (and a retrying `Failed`)
/// move to `Acting` when the cause's act is chosen; `Acted` refuses; a spent `Failed` earns
/// one tell of the failure itself. An act that cannot be built — nobody to tell — `fail`s
/// the episode without `Acting`. The caller `resolve`s `Acting` by `run`'s outcome.
pub fn step(c: &Ctx, cause: &Cause, ep: &mut Episode) -> Option<Act> {
    let (s, id, a, now) = (c.s, c.id, c.a, c.now);
    let (told, continued) = match ep {
        Episode::Clear => return None,
        Episode::Seen { .. } => (false, false),
        // An act still in flight is not re-chosen: `resolve` first, then the pass decides.
        Episode::Acting { .. } => return None,
        Episode::Acted {
            told, continued, ..
        }
        | Episode::Failed {
            told,
            continued,
            retried: false,
            ..
        } => (*told, *continued),
        // The act failed twice: the lead hears of the failure once, then the episode ends.
        Episode::Failed { retried: true, .. } => {
            let mut act = tell(
                s,
                id,
                cause.kind,
                format!(
                    "{}: the {} act failed twice",
                    crate::host::short(id),
                    cause.kind.name()
                ),
            );
            // Its own kind: the log dedupe would take the cause's earlier tell for it.
            if let Some(Act::Tell { kind, .. }) = &mut act {
                kind.push_str("_FAILED");
            }
            ep.begin(cause.kind);
            // Once the lead heard that the `continue` failed, it is not attempted again; a
            // failed tell leaves the `continue` still to come.
            if let Episode::Acting {
                continued,
                stuck_continue: true,
                ..
            } = ep
                && act.is_some()
            {
                *continued = true;
            }
            return act;
        }
    };
    let act = match cause.kind {
        StuckCause::Quota => {
            if told {
                None
            } else {
                // Only a KNOWN far reset earns the handoff; an unknown reset is told, not moved. codex's
                // model-switch picker (#385) holds the agent until someone answers it: handed off too.
                let picker = cause.detail == crate::spawn::SWITCH_PICKER_CAUSE;
                let far = picker || cause.until.is_some_and(|u| u - now > QUOTA_WAIT);
                let until = cause
                    .until
                    .map(|u| crate::ui::at(now, u))
                    .unwrap_or_else(|| "an unknown time".into());
                if far && c.handoff.is_some() {
                    Some(Act::Handoff {
                        to: c.handoff?.to_string(),
                        extra: format!(
                            "out of {} quota until {until}",
                            a.kind.as_deref().unwrap_or("its program's")
                        ),
                    })
                } else {
                    let text = if picker {
                        // A usage-limit notice above the picker names the reset (#393); the picker alone
                        // shows before the limit.
                        let reset = cause
                            .until
                            .map(|_| format!(", out of quota until {until}"))
                            .unwrap_or_default();
                        format!(
                            "{}: {}{reset} (no on_quota fallback)",
                            crate::host::short(id),
                            cause.detail
                        )
                    } else {
                        format!("{} is out of quota until {until}", crate::host::short(id))
                    };
                    tell_or_fail(s, id, cause.kind, text, ep)
                }
            }
        }
        StuckCause::RateLimit => {
            // The lead hears once per episode when it lifts; the agent is not lost.
            if !told && let Some(u) = cause.until.filter(|u| now < *u) {
                tell_or_fail(
                    s,
                    id,
                    cause.kind,
                    format!(
                        "{} is rate limited until {}; its tells wait and it is told to continue then",
                        crate::host::short(id),
                        crate::ui::at(now, u)
                    ),
                    ep,
                )
            } else if !continued && cause.until.is_none_or(|u| now >= u) {
                Some(Act::Continue)
            } else {
                None
            }
        }
        StuckCause::Resource => {
            if told {
                None
            } else {
                let (_, since, eta) = crate::doctor::resource_wait(s, a)?;
                // the wait is overdue once it beats 2× the holder's stated ETA or 60 min
                let waited = now - since;
                if waited > Duration::minutes(60) || eta.is_some_and(|e| waited > e * 2) {
                    tell_or_fail(
                        s,
                        id,
                        cause.kind,
                        format!("{} {}", crate::host::short(id), cause.detail),
                        ep,
                    )
                } else {
                    None
                }
            }
        }
        // A held task and a resource wait are silent; `permission`, `waiting` and `unknown`
        // are covered by the HUNG/STALLED push, which already names the cause.
        StuckCause::Held | StuckCause::Permission | StuckCause::Waiting | StuckCause::Unknown => {
            None
        }
        // question, context_full, error, account, unsent: one tell to the lead per episode.
        _ if told => None,
        _ => tell_or_fail(
            s,
            id,
            cause.kind,
            format!("{}: {}{}", crate::host::short(id), cause.detail, c.hint),
            ep,
        ),
    };
    if let Some(act) = act {
        ep.begin(cause.kind);
        return Some(act);
    }
    None
}

/// `tell`, and when nobody can be told the episode `fail`s — the act is owed and will be
/// retried rather than silently skipped.
fn tell_or_fail(
    s: &State,
    id: &str,
    kind: StuckCause,
    text: String,
    ep: &mut Episode,
) -> Option<Act> {
    let act = tell(s, id, kind, text);
    if act.is_none() {
        ep.fail();
    }
    act
}

// ---------- the host side ----------

/// Each agent's per-episode stuck-act state.
#[derive(Default)]
pub struct Seen {
    pub episodes: HashMap<String, Episode>,
}

/// The agent's visible screen, or `None` when herdr cannot read it.
pub(crate) async fn screen(host: &Host, id: &str) -> Option<String> {
    screen_of(host, crate::host::short(id)).await
}

/// As `screen`, for a herdr target: a pane id names one agent, a short name may be missing or
/// shared. herdr answers `{type, read: {text, …}}`, as `pane.read` does (#393).
/// A failed read counts as a herdr error; a reply without `read.text` is logged once, since
/// every screen check would then go blind without a word.
pub(crate) async fn screen_of(host: &Host, target: &str) -> Option<String> {
    let got = read_visible(&host.cfg.herdr_socket, target).await;
    let text = got
        .as_ref()
        .ok()
        .and_then(|v| v["read"]["text"].as_str())
        .map(str::to_string);
    if text.is_none() {
        host.herdr_error();
        if let Ok(v) = &got {
            static SHAPE: std::sync::Once = std::sync::Once::new();
            SHAPE.call_once(|| {
                eprintln!(
                    "agent-fleet host: agent.read {target}: no read.text in herdr's reply {v}"
                )
            });
        }
    }
    text
}

/// herdr's `agent.read` of `target`'s visible screen, ANSI stripped; the text is `read.text`.
pub(crate) async fn read_visible(
    sock: &std::path::Path,
    target: &str,
) -> anyhow::Result<serde_json::Value> {
    herdr_call(
        sock,
        "agent.read",
        json!({ "target": target, "source": "visible", "strip_ansi": true }),
    )
    .await
}

/// Whether a claude footer says a background shell is still running (`· 1 shell still
/// running`, `· 2 shells still running`): the agent is waiting on its own job, not idle.
/// Only the program's own lines count, so prose quoting the phrase does not.
pub(crate) fn background_shell(screen: &str) -> bool {
    let chrome = chrome_lines(Some("claude"), screen);
    screen.lines().zip(chrome).any(|(l, c)| {
        c && l
            .split_whitespace()
            .collect::<Vec<_>>()
            .windows(4)
            .any(|w| {
                w[0].parse::<u32>().is_ok_and(|n| n > 0)
                    && ["shell", "shells"].contains(&w[1])
                    && w[2] == "still"
                    && w[3] == "running"
            })
    })
}

/// Whether the bottom of `screen` shows a selection dialog (a permission prompt, an
/// `AskUserQuestion` menu, a plan approval): an Enter typed there would pick an option on
/// the agent's behalf. Only the last lines count, so prose higher up cannot trip it.
pub(crate) fn dialog_open(screen: &str) -> bool {
    let tail: Vec<&str> = screen.lines().rev().take(25).collect();
    let option = |l: &&str| {
        let t = l
            .trim_start()
            .trim_start_matches(['❯', '>', '❭', '›'])
            .trim_start();
        t.starts_with("1.") || t.starts_with("1)")
    };
    // The program's own lines open with the phrase (maybe behind a box border); an agent's
    // prose quoting it does not.
    let phrase = |l: &&str| {
        let t = l.trim_start_matches([' ', '│', '┃']);
        [
            "Do you want to",
            "Would you like to proceed",
            "Esc to cancel",
            "Enter to select",
        ]
        .iter()
        .any(|p| t.starts_with(p))
    };
    tail.iter().any(phrase)
        || tail
            .iter()
            .any(|l| l.trim_start().starts_with('❯') && option(l))
}

/// The agy log scanner's memory: bytes already read per agent, and when a quota signal was last
/// published for it. The byte offsets are in-memory on purpose: a truncated file rewinds them,
/// and a host restart may reread an old line only when its own reset arithmetic still says the
/// outage is live.
#[derive(Default)]
pub struct AgyLogs {
    offsets: HashMap<String, u64>,
    reported: HashMap<String, DateTime<Utc>>,
}

/// The local timestamp a klog line opens with (`E1128 07:12:19.834909`): month-day, time and
/// microseconds, no year. The year is the current one unless that puts the line more than a day
/// in the future (the New Year's Eve case). agy writes in the machine's local zone.
fn agy_line_time(line: &str, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let mut parts = line.split_whitespace();
    let day = parts.next()?;
    let clock = parts.next()?;
    let b = day.as_bytes();
    if b.len() != 5 || !matches!(b[0], b'E' | b'W' | b'I' | b'F') {
        return None;
    }
    let month = day.get(1..3)?.parse().ok()?;
    let dom = day.get(3..5)?.parse().ok()?;
    let (hms, frac) = clock.split_once('.').unwrap_or((clock, "0"));
    let mut units = hms.split(':');
    let hour = units.next()?.parse().ok()?;
    let minute = units.next()?.parse().ok()?;
    let second = units.next()?.parse().ok()?;
    if units.next().is_some() {
        return None;
    }
    let mut micro = frac.chars().take(6).collect::<String>();
    while micro.len() < 6 {
        micro.push('0');
    }
    let micro: u32 = micro.parse().ok()?;
    let at = |year: i32| {
        chrono::NaiveDate::from_ymd_opt(year, month, dom)?
            .and_hms_micro_opt(hour, minute, second, micro)?
            .and_local_timezone(chrono::Local)
            .single()
            .map(|t| t.to_utc())
    };
    let first = at(now.with_timezone(&chrono::Local).year())?;
    if first <= now + Duration::days(1) {
        Some(first)
    } else {
        at(now.with_timezone(&chrono::Local).year() - 1)
    }
}

fn agy_quota_line(line: &str) -> Option<&str> {
    let needle = b"individual quota reached";
    let at = line
        .as_bytes()
        .windows(needle.len())
        .position(|w| w.eq_ignore_ascii_case(needle))?;
    line.get(at..).map(str::trim)
}

/// The quota row a live `Individual quota reached` line proves: the shared Gemini 5-hour bucket
/// is spent until the reset the line named. The other buckets keep the probe's last numbers.
fn agy_capped_quota(
    state: &State,
    host: &str,
    until: Option<DateTime<Utc>>,
    read_at: DateTime<Utc>,
) -> AgentQuota {
    let key = format!("{host}:agy");
    let old = state.quotas.get(&key);
    let mut windows = old.map(|q| q.windows.clone()).unwrap_or_default();
    match windows.iter_mut().find(|w| w.name == "gemini 5h") {
        Some(w) => {
            w.used_pct = 100.0;
            if until.is_some() {
                w.resets_at = until;
            }
        }
        None => windows.push(QuotaWindow {
            name: "gemini 5h".into(),
            used_pct: 100.0,
            resets_at: until,
        }),
    }
    AgentQuota {
        host: host.into(),
        kind: "agy".into(),
        windows,
        plan: old.and_then(|q| q.plan.clone()),
        exhausted: true,
        read_at,
    }
}

/// agy has no harness hooks, but its `--log-file` is the program's own structured output. Read
/// only bytes appended since the last pass; a line saying `Individual quota reached` becomes the
/// same `quota` signal a hook would write, and `stuck` acts on it in this loop's next step.
pub async fn agy_logs(host: &Host, state: &State, logs: &mut AgyLogs) {
    use std::io::{Read, Seek, SeekFrom};
    let now = Utc::now();
    logs.offsets.retain(|id, _| state.agents.contains_key(id));
    logs.reported.retain(|id, _| state.agents.contains_key(id));
    for (id, a) in &state.agents {
        if a.host != host.cfg.host || a.kind.as_deref() != Some("agy") {
            continue;
        }
        let path = crate::host::agy_log_path(&host.cfg.data_dir, crate::host::short(id));
        let Ok(mut file) = std::fs::File::open(&path) else {
            continue;
        };
        let Ok(len) = file.metadata().map(|m| m.len()) else {
            continue;
        };
        let previous = logs.offsets.get(id).copied().unwrap_or(0);
        // A file shorter than the remembered offset was truncated and is being written from
        // byte zero again; clamping to its new end would skip exactly the lines written since.
        let offset = if previous > len { 0 } else { previous };
        if offset == len {
            continue;
        }
        if file.seek(SeekFrom::Start(offset)).is_err() {
            continue;
        }
        let mut bytes = Vec::new();
        if file.read_to_end(&mut bytes).is_err() {
            continue;
        }
        // Only complete lines are evidence: a final line still being written keeps its bytes for
        // the next pass, when the reset duration it ends with may have arrived.
        let complete = if bytes.last() == Some(&b'\n') {
            bytes.len()
        } else {
            match bytes.iter().rposition(|b| *b == b'\n') {
                Some(p) => p + 1,
                None => continue,
            }
        };
        let next_offset = offset + complete as u64;
        // Repeated executor retries can print the line every few seconds. One signal per ten
        // minutes is enough; a newer `prompt`/`turn_end` does not exist for agy.
        let deduped = logs
            .reported
            .get(id)
            .is_some_and(|at| now - *at < Duration::minutes(10));
        let mut consumed = true;
        if !deduped {
            let text = String::from_utf8_lossy(&bytes[..complete]);
            for line in text.lines() {
                let Some(detail) = agy_quota_line(line) else {
                    continue;
                };
                let at = agy_line_time(line, now).unwrap_or(now);
                let wait = retry_in(detail);
                // A reread after a restart is evidence only while the outage it names still lives.
                // A line that names no reset is evidence only fresh: it may be a retry of a stop
                // the fleet already handled.
                let live = wait.is_some_and(|wait| at + wait > now)
                    || (wait.is_none() && now - at <= Duration::minutes(10));
                if !live {
                    continue;
                }
                let detail: String = detail.chars().take(240).collect();
                if self_publish_signal(host, id, &detail).await {
                    logs.reported.insert(id.clone(), now);
                    // The account-level row follows the line at once: a spawn in the minutes before
                    // the next `/usage` probe must not read the pre-cap remainder as headroom.
                    let until = wait.map(|wait| at + wait);
                    let quota = agy_capped_quota(state, &a.host, until, now);
                    host.publish(host.presence(Known::AgentQuota(quota))).await;
                } else {
                    // A signal that never reached the log must not be consumed with the bytes:
                    // the next pass rereads them and tries the publish again.
                    consumed = false;
                }
                break;
            }
        }
        if consumed {
            logs.offsets.insert(id.clone(), next_offset);
        }
    }
}

async fn self_publish_signal(host: &Host, id: &str, detail: &str) -> bool {
    host.publish(host.presence(Known::AgentSignal(AgentSignal {
        agent: id.to_string(),
        program: "agy".into(),
        signal: "quota".into(),
        detail: Some(detail.to_string()),
    })))
    .await
}

/// `minute` precision is enough for `until`: a countdown re-parses to the same instant.
fn minute(t: Option<DateTime<Utc>>) -> Option<i64> {
    t.map(|t| t.timestamp() / 60)
}

/// The quota-account key an agent is read under. Only claude splits accounts today, and only a
/// spawned agent's profile says which one; anything else is its program's stock account. A
/// fleet.toml that changed under the agent cannot rewrite history, so a missing or mismatched
/// profile falls back.
fn agent_quota_kind(host: &Host, s: &State, id: &str, program: &str) -> String {
    if program != "claude" {
        return program.to_string();
    }
    let account = (|| {
        let sp = s.spawn_of(id)?;
        let checkout = host.cfg.checkouts_now().ok()?.remove(&sp.request.repo)?;
        let (cfg, _) = crate::spawn::load_in(&checkout, host.cfg.config_dir.as_deref()).ok()?;
        let prof = cfg.profiles.get(&sp.request.profile)?;
        (prof.kind == program).then(|| crate::spawn::quota_kind(prof))
    })();
    account.unwrap_or_else(|| program.to_string())
}

/// The `on_quota` profile `id` may be handed to, when this host can use it: never a profile
/// whose quota account is the agent's own — a haiku shares the stock claude account, so a
/// claude agent is never handed to it here — one pinned to another host (the worktree cannot
/// move), or one spawn routing refuses for quota or login. `None` while a replacement is open.
pub fn on_quota(host: &Host, s: &State, id: &str, now: DateTime<Utc>) -> Option<String> {
    if crate::spawn::replacement_open(s, id) {
        return None;
    }
    let sp = s.spawn_of(id)?;
    if !crate::handoff::may_request(&sp.handoff, crate::handoff::Why::Quota) {
        return None;
    }
    let checkout = host.cfg.checkouts_now().ok()?.remove(&sp.request.repo)?;
    let (cfg, _) = crate::spawn::load_in(&checkout, host.cfg.config_dir.as_deref()).ok()?;
    let prof = cfg.profiles.get(&sp.request.profile)?;
    let to = prof.on_quota.as_deref()?;
    let target = cfg.profiles.get(to)?;
    if crate::spawn::quota_kind(target) == crate::spawn::quota_kind(prof)
        || target
            .host
            .as_ref()
            .is_some_and(|pin| pin != &host.cfg.host)
        || crate::spawn::quota_block_reason(
            s,
            &host.cfg.host,
            &crate::spawn::quota_kind(target),
            now,
        )
        .is_some()
    {
        return None;
    }
    Some(to.to_string())
}

/// Whether `check` reads why `id` is stopped: idle or blocked, deaf to a tell, hung mid-turn,
/// or stopped on its account whatever herdr shows (a claude pane sits `done` and has no screen
/// reader; its ACCOUNT tell is the one notice it gets, #460).
fn eligible(s: &State, id: &str, a: &Agent, deaf: bool, now: DateTime<Utc>) -> bool {
    matches!(a.state, AgentState::Idle | AgentState::Blocked)
        || s.stopped_on_account(id)
        || deaf
        || (a.state == AgentState::Working && crate::doctor::hung(s, id, a, now).is_some())
}

/// Read the agent's screen, record `agent.stuck` when the cause appears or changes (and
/// once with none when it works again), and run the cause's once-per-episode action.
/// Returns the cause for the caller's report — `None` when the agent is not stuck.
#[allow(clippy::too_many_arguments)]
pub async fn check(
    host: &Arc<Host>,
    s: &State,
    events: &[Event],
    eps: &mut HashMap<String, Episode>,
    id: &str,
    a: &Agent,
    now: DateTime<Utc>,
) -> Option<(Cause, String)> {
    let stall = Duration::minutes(host.cfg.stall_min as i64);
    let deaf = crate::doctor::deaf(s, id, a, now, stall);
    // The stretch's start: the unread tell's send for a deaf agent, else its state's own.
    let start = deaf.as_ref().map_or(a.since, |(t, _)| *t);
    let eligible = eligible(s, id, a, deaf.is_some(), now);
    // herdr reports codex `done` on its fresh screen (#305) and when a turn ends, at its
    // usage-limit notice too (#381): a `done` agent whose program has a screen reader is read
    // too, and stopped only on a blocking startup screen (#368) or that quota notice.
    let reader = a.kind.as_deref().and_then(screen_reader);
    let done_read = a.state == AgentState::Done && reader.is_some();
    if !eligible && !done_read {
        not_stuck(host, s, eps, id).await;
        return None;
    }
    let screen = screen(host, id).await.unwrap_or_default();
    // The program's own quota notice on a `done` agent's screen, with the reset it names. A
    // bare clock time is read as of when the agent stopped: read against `now`, a notice left
    // on screen long past its reset would name tomorrow's and start a new episode.
    let notice = reader
        .filter(|_| !eligible)
        .and_then(|r| r(&screen, a.since, *chrono::Local::now().offset()))
        .filter(|sc| {
            sc.state == AgentState::Blocked
                && sc.signal == "quota"
                && sc.until.is_none_or(|u| now < u)
        });
    // codex's pre-limit model-switch picker (#385) shows mid-run too, on a worked agent: unlike a
    // startup screen it reads as quota, handed off at once, never answered.
    let on_screen = crate::spawn::blocking_screen(a.kind.as_deref(), &screen);
    let picker = on_screen == Some(crate::spawn::SWITCH_PICKER_CAUSE);
    let startup = on_screen.filter(|_| !picker);
    if !eligible && notice.is_none() && !picker && (a.worked.is_some() || startup.is_none()) {
        not_stuck(host, s, eps, id).await;
        return None;
    }
    let quota_key = a.kind.as_deref().map(|k| agent_quota_kind(host, s, id, k));
    let quota = quota_key
        .as_deref()
        .and_then(|k| s.quotas.get(&format!("{}:{k}", host.cfg.host)));
    // The screen read is a hint only: it may ride along in the message to the lead, never
    // decide the cause or drive an action.
    let hint = stuck_cause(a.kind.as_deref(), &screen, quota, now);
    let mut cause = cause_of(s, id, a, signal_cause(s, id, a, now));
    // A known blocking startup screen (#368) is the one screen read that decides the cause: the
    // agent cannot move until the operator answers it, so its lead hears at once, not after the
    // stall grace. An intentional hold still wins.
    // Only an agent that never worked can sit at a startup screen; one that worked and printed
    // the words is showing prose. The screen names only an otherwise unexplained stop: a
    // hold, a quota or any other signalled cause keeps its own handling.
    let blocked = startup.filter(|_| {
        a.worked.is_none()
            && matches!(
                cause.kind,
                StuckCause::Waiting | StuckCause::Unknown | StuckCause::Permission
            )
    });
    if let Some(why) = blocked {
        cause = Cause::simple(StuckCause::Permission, why);
    }
    // Without the host's `quota` signal (#335), the notice itself names the cause.
    if let Some(sc) = &notice
        && matches!(cause.kind, StuckCause::Waiting | StuckCause::Unknown)
    {
        cause = Cause {
            kind: StuckCause::Quota,
            detail: "the program's usage-limit notice is on screen".into(),
            until: sc.until,
        };
    }
    // It outranks a quota signal too: a near reset would only be told, and the picker does not
    // lift at the reset.
    if picker
        && matches!(
            cause.kind,
            StuckCause::Waiting | StuckCause::Unknown | StuckCause::Permission | StuckCause::Quota
        )
    {
        // codex shows the picker below its usage-limit notice too (#393): its reset rides along.
        let until = screen.rfind('■').and_then(|i| {
            let notice = screen[i..].split("\n\n").next().unwrap_or_default();
            let notice = notice.split_whitespace().collect::<Vec<_>>().join(" ");
            try_again_at(&notice, a.since, *chrono::Local::now().offset())
        });
        cause = Cause {
            kind: StuckCause::Quota,
            detail: crate::spawn::SWITCH_PICKER_CAUSE.into(),
            until: until.filter(|u| now < *u),
        };
    }
    if let Some((_, d)) = &deaf
        && matches!(cause.kind, StuckCause::Waiting | StuckCause::Unknown)
    {
        cause.detail = d.clone();
    }
    // A quota cause takes `until` from the spent window's `resets_at` when there is one: the
    // account row is absolute, while a signal detail is only the countdown as first read.
    if cause.kind == StuckCause::Quota
        && let Some(spent) = spent_reset(a.kind.as_deref(), quota, now)
    {
        cause.until = Some(spent);
    }
    // The deadline is first-seen: while the cause stands, the record's `until` wins — a
    // recomputed countdown would republish `agent.stuck` every pass and push the wait out
    // forever (or lose it on a restart and turn a near quota wait into a handoff).
    if let Some(prev) = s.episodes.get(id)
        && prev.cause.kind() == cause.kind
    {
        cause.until = prev.cause.until().or(cause.until);
    }
    // A signal-written stop still owes the host's classified record (`recorded` unset), and a
    // reset stall ladder (`!stalls[id].is_active()`) needs `agent.stuck` republished so the
    // push/escalation ladder re-enters `Classified`.
    if s.episodes.get(id).is_none_or(|w| {
        !w.recorded
            || w.cause.kind() != cause.kind
            || minute(w.cause.until()) != minute(cause.until)
    }) || !s
        .stalls
        .get(id)
        .is_some_and(crate::stall::Ladder::is_active)
    {
        host.publish(host.presence(Known::AgentStuck(AgentStuck {
            agent: id.to_string(),
            cause: Some(cause.kind),
            detail: cause.detail.clone(),
            until: cause.until,
            session: s.session_of(id),
        })))
        .await;
    }
    let tail = last_n(&screen, 5);
    // Never act on an agent whose work is finished. An account stop still gets its one tell: it
    // is the only notice such an agent gets (#460), and a tell acts on nothing.
    let closed = task_closed(s, id) && cause.kind != StuckCause::Account;
    // The replacement state lives on this incarnation's spawn record. A second automatic
    // request in the same pass is still refused by the hub's sequenced table (#640).
    let busy = cause.kind == StuckCause::Quota && crate::spawn::replacement_open(s, id);
    // A grace stretch: the cause is classified and recorded from the first pass, but the
    // host acts or tells only once the agent has sat in this state for --stall-min.
    // agy's quota line and Codex's usage-limit notice (#335) are the program's own final
    // answer for the turn: unlike a screen hint, waiting out the usual stall grace only leaves
    // the issue parked.
    let immediate = cause.kind == StuckCause::Quota
        && (notice.is_some()
            || picker
            || matches!(a.kind.as_deref(), Some("agy" | "codex"))
                && s.episodes.get(id).and_then(|e| e.program.as_ref()).is_some_and(|p| {
                    matches!(p.cause, crate::state::EpisodeCause::Quota { .. })
                        && a.worked.is_none_or(|w| p.since >= w)
                }))
        // Devin's rate limit is read off its own notice and lasts minutes: the grace would
        // outlast it.
        || (cause.kind == StuckCause::RateLimit && a.kind.as_deref() == Some("devin"));
    if closed || busy || (blocked.is_none() && !immediate && now - start < stall) {
        return Some((cause, tail));
    }
    let handoff = (cause.kind == StuckCause::Quota)
        .then(|| on_quota(host, s, id, now))
        .flatten();
    let ep = eps
        .entry(id.to_string())
        .or_default()
        .for_cause(a, start, cause.kind);
    if let Some(why) = blocked {
        // One tell per episode; `step` leaves a plain permission wait to the HUNG/STALLED push.
        if !ep.told() {
            match tell(
                s,
                id,
                cause.kind,
                format!("{}: {why}", crate::host::short(id)),
            ) {
                Some(act) => {
                    ep.begin(cause.kind);
                    let ok = run(host, s, events, id, a, &cause, &act).await;
                    ep.resolve(&act, ok);
                }
                None => ep.fail(),
            }
        }
        return Some((cause, tail));
    }
    let screen_hint = match &hint {
        Some(h) if h.kind != cause.kind => format!(" · screen hints {}", h.detail),
        _ => String::new(),
    };
    if let Some(act) = step(
        &Ctx {
            s,
            id,
            a,
            hint: &screen_hint,
            now,
            handoff: handoff.as_deref(),
        },
        &cause,
        ep,
    ) {
        match downgrade(host.cfg.stuck_act, s.in_tree(id), s, id, &cause, act) {
            Some(act) => {
                let ok = run(host, s, events, id, a, &cause, &act).await;
                ep.resolve(&act, ok);
            }
            // The act was chosen but its downgrade found nobody to tell.
            None => ep.fail(),
        }
    }
    Some((cause, tail))
}

/// The agent is not stopped: clear its `agent.stuck` record and its episode.
async fn not_stuck(host: &Arc<Host>, s: &State, eps: &mut HashMap<String, Episode>, id: &str) {
    if s.episodes.get(id).is_some_and(|e| e.recorded) {
        host.publish(host.presence(Known::AgentStuck(AgentStuck {
            agent: id.to_string(),
            cause: None,
            detail: "back at work".into(),
            until: None,
            session: s.session_of(id),
        })))
        .await;
    }
    eps.remove(id);
}

/// With `--stuck-act` off, or for a pane outside the fleet tree (never typed into on the
/// fleet's own initiative), the host never types into an agent and never hands its work
/// off: each would-be action becomes one tell to the lead of what it would have done.
/// `None` when there is nobody to tell.
fn downgrade(
    act_ok: bool,
    in_tree: bool,
    s: &State,
    id: &str,
    cause: &Cause,
    act: Act,
) -> Option<Act> {
    if act_ok && in_tree {
        return Some(act);
    }
    let name = crate::host::short(id);
    let text = match act {
        Act::Tell { .. } => return Some(act),
        Act::Handoff { to, extra } => format!("{name} would be handed to {to} ({extra})"),
        Act::Continue => format!("{name} would get a `continue` ({})", cause.detail),
    };
    let why = if in_tree {
        "stuck actions are off (--stuck-act)"
    } else {
        "the pane is outside the tree"
    };
    tell(s, id, cause.kind, format!("{text} — {why}"))
}

/// Runs the chosen act and answers whether it landed, so the episode can move `Acting` →
/// `Acted`/`Failed`. An act the log already holds — the dedupe across restarts — counts as
/// landed: the episode is done, not retried.
async fn run(
    host: &Arc<Host>,
    s: &State,
    events: &[Event],
    id: &str,
    a: &Agent,
    cause: &Cause,
    act: &Act,
) -> bool {
    let name = crate::host::short(id);
    match act {
        Act::Continue => {
            // The log is the dedupe across restarts: one `continue` per episode, like a tell.
            if events.iter().any(|e| {
                e.ts > a.since
                    && matches!(&e.body,
                        Body::Known(Known::MsgSent(m))
                            if m.kind == "CONTINUE" && m.reference == cause.kind.name() && m.to == id)
            }) {
                return true;
            }
            host.publish(host.presence(Known::MsgSent(MsgSent {
                to: id.to_string(),
                kind: "CONTINUE".into(),
                reference: cause.kind.name().into(),
                text: "continue where you stopped".into(),
                closes: Vec::new(),
                group: None,
            })))
            .await
        }
        Act::Tell { to, kind, text } => {
            // The log is the dedupe across restarts: one tell of this kind per episode.
            // Match full agent id, or a legacy short-name tell from this host (no `re`), so
            // same-short-name agents on two hosts never suppress each other and `handoffs()`'s
            // full-id `QUOTA` tell is recognized here too.
            let host_actor_id = host.actor().id;
            if events.iter().any(|e| {
                e.ts > a.since
                    && matches!(&e.body,
                        Body::Known(Known::MsgSent(m))
                            if m.kind == *kind
                                && m.to == *to
                                && (m.reference == id
                                    || (m.reference == name
                                        && e.actor.id == host_actor_id
                                        && e.re.is_none())))
            }) {
                return true;
            }
            let mut env = host.presence(Known::MsgSent(MsgSent {
                to: to.clone(),
                kind: kind.clone(),
                reference: id.to_string(),
                text: text.clone(),
                closes: Vec::new(),
                group: None,
            }));
            if let Some(session) = s.session_of(id) {
                env = env.re(session);
            }
            host.publish(env).await
        }
        Act::Handoff { to, extra } => {
            let Some((old_spawn, sp)) = s.spawn_entry_of(id) else {
                return false;
            };
            match crate::spawn::hand_off(
                host,
                s,
                old_spawn,
                sp,
                to,
                extra,
                crate::handoff::Why::Quota,
            )
            .await
            {
                Err(e) => {
                    eprintln!(
                        "agent-fleet host: handoff for {id} on {}: {e:#}",
                        cause.kind.name()
                    );
                    false
                }
                Ok(_) => true,
            }
        }
    }
}

/// #457: automatic context compactions after which an implementer's work moves to a fresh
/// session of its profile.
pub const COMPACTIONS: u32 = 3;

/// #457: the implementers of this host process (`prefix`) worn out by context compactions:
/// `COMPACTIONS` or more this incarnation, the turn over (idle or done, so no work in flight is
/// cut), a spawn record to hand over, no replacement open (also what keeps a host restart from
/// handing it off twice), its tasks not all finished, no PR of its `READY` merged and no retire
/// under way. One that its lead was already
/// asked about (`HANDOFF?` since its latest compaction) is left out.
pub fn worn_out<'a>(
    s: &'a State,
    events: &[Event],
    host: &str,
    prefix: &str,
    now: DateTime<Utc>,
) -> Vec<&'a String> {
    s.compactions
        .iter()
        .filter(|(id, c)| {
            c.count >= COMPACTIONS
                && id.starts_with(prefix)
                && s.agents.get(id).is_some_and(|a| {
                    a.host == host && matches!(a.state, AgentState::Idle | AgentState::Done)
                })
                && s.roles
                    .get(*id)
                    .is_some_and(|r| r.level == crate::event::Level::Implementer)
                && s.spawn_of(id).is_some_and(|sp| {
                    !matches!(
                        sp.handoff,
                        crate::handoff::Handoff::Requested { .. }
                            | crate::handoff::Handoff::Replaced { .. }
                    ) && !matches!(
                        sp.handoff,
                        crate::handoff::Handoff::Suggested { at }
                            | crate::handoff::Handoff::Failed { at, .. } if at >= c.last
                    )
                })
                // #651: a rate limit stops every agent of the account at once; a handoff
                // then only starts more sessions against the same limit.
                && !rate_limited(s, id, now)
                // Finished work, a merged PR, or a retire under way is nobody's to continue.
                && !task_closed(s, id)
                && !merged(s, events, id)
                && !s
                    .retires
                    .values()
                    .any(|r| &r.request.agent == *id && r.open())
        })
        .map(|(id, _)| id)
        .collect()
}

/// Whether a rate limit that has not reset yet holds `id`: its own signal or stuck record, or
/// (`quota_block_reason`) its account's, which for devin any agent of the host may have shown.
fn rate_limited(s: &State, id: &str, now: DateTime<Utc>) -> bool {
    s.episodes.get(id).is_some_and(|e| {
        matches!(e.cause, crate::state::EpisodeCause::RateLimit { until } if until.is_none_or(|u| u > now))
            || e.program.as_ref().is_some_and(|p| {
                matches!(p.cause, crate::state::EpisodeCause::RateLimit { .. })
                    && recorded_reset(p) > now
            })
    }) || s.agents.get(id).is_some_and(|a| {
        a.kind
            .as_deref()
            .is_some_and(|k| crate::spawn::quota_block_reason(s, &a.host, k, now).is_some())
    })
}

/// Whether a PR `id` sent a `READY` for has ended its merge lifecycle (`merge.done`): its work
/// is delivered and merged, whatever its task's state says.
fn merged(s: &State, events: &[Event], id: &str) -> bool {
    events.iter().any(|e| {
        e.actor.id == id
            && matches!(&e.body, Body::Known(Known::MsgSent(m))
                if m.kind == "READY"
                    && crate::review::pr_of(&m.reference, &m.text)
                        .is_some_and(|(slug, n)| s.pr_ended(&State::verdict_key(&slug, n))))
    })
}

/// #457: the one tell that asks `id`'s lead to hand it to a fresh session, saying `why` the
/// host does not: no `--stuck-act`, or its own handoff failed.
pub fn handoff_suggestion(s: &State, id: &str, why: &str) -> MsgSent {
    let name = crate::host::short(id);
    let n = s.compactions.get(id).map_or(0, |c| c.count);
    MsgSent {
        to: crate::doctor::escalate(s, id)
            .unwrap_or(crate::event::COORDINATOR)
            .to_string(),
        kind: "HANDOFF?".into(),
        reference: id.to_string(),
        text: format!(
            "{name} compacted its context {n} times on one PR: hand it to a fresh session (`agent-fleet handoff {name} --to <its profile>`); {why}"
        ),
        closes: Vec::new(),
        group: None,
    }
}

/// #460: once a turn of the same login ended after an agent stopped on its account (an agent
/// of the same program on the same host, `State::turns`), each such agent of this host process
/// (`prefix`) in the fleet tree is resumed once: one `CONTINUE` `account` when the host may act
/// (`--stuck-act`), else one `RESUME` tell to its lead naming it. So the human's `/login` and
/// one message in any pane resume the rest. A turn from before the stop never counts; the log
/// holds one until the agent ends a turn of its own, however often it stops again.
pub fn account_resumes(
    s: &State,
    events: &[Event],
    host: &str,
    prefix: &str,
    act: bool,
) -> Vec<MsgSent> {
    s.agents
        .iter()
        .filter(|(id, a)| {
            a.host == host && id.starts_with(prefix) && s.in_tree(id) && s.stopped_on_account(id)
        })
        .filter_map(|(id, _)| {
            let stop = s.episodes.get(id)?.program.as_ref()?;
            let fixed = s
                .turns
                .get(&format!("{host}:{}", stop.name))
                .is_some_and(|t| *t > stop.since);
            // One resume until the agent ends a turn of its own: a login broken for this agent
            // alone fails each CONTINUE anew, and each failure is a new stop (#460).
            let own = events
                .iter()
                .filter(|e| {
                    matches!(&e.body, Body::Known(Known::AgentSignal(d))
                        if &d.agent == id && d.signal == "turn_end")
                })
                .map(|e| e.ts)
                .max();
            let sent = events.iter().any(|e| {
                own.is_none_or(|t| e.ts > t)
                    && matches!(&e.body, Body::Known(Known::MsgSent(m))
                        if (m.kind == "CONTINUE" && m.reference == "account" && &m.to == id)
                            || (m.kind == "RESUME" && &m.reference == id))
            });
            if !fixed || sent {
                return None;
            }
            let name = crate::host::short(id);
            Some(if act {
                MsgSent {
                    to: id.clone(),
                    kind: "CONTINUE".into(),
                    reference: "account".into(),
                    text: "the login works again: continue where you stopped".into(),
                    closes: Vec::new(),
                    group: None,
                }
            } else {
                MsgSent {
                    to: crate::doctor::escalate(s, id)
                        .unwrap_or(crate::event::COORDINATOR)
                        .to_string(),
                    kind: "RESUME".into(),
                    reference: id.clone(),
                    text: format!(
                        "{name} stopped on its account and the login works again: tell it to continue (this host does not act, no --stuck-act)"
                    ),
                    closes: Vec::new(),
                    group: None,
                }
            })
        })
        .collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Quota;

    /// #460: a claude agent herdr shows `done` after its turn failed on its account is read,
    /// so its ACCOUNT tell goes; a plain `done` one is not.
    #[test]
    fn a_done_agent_stopped_on_its_account_is_read_for_its_cause() {
        let now = Utc::now();
        let mut s = State::default();
        let a: Agent = serde_json::from_value(serde_json::json!({
            "host": "h", "kind": "claude", "state": "done", "since": now
        }))
        .unwrap();
        s.agents.insert("agent:h/s/a".into(), a.clone());
        assert!(!eligible(&s, "agent:h/s/a", &a, false, now));
        s.episodes.insert(
            "agent:h/s/a".into(),
            crate::state::signalled("account", Some("authentication_failed"), "claude", now)
                .unwrap(),
        );
        assert!(eligible(&s, "agent:h/s/a", &a, false, now));
    }

    #[test]
    fn a_spawned_claude_agent_reads_its_profiles_quota_account() {
        let dir = tempfile::tempdir().unwrap();
        let machine = dir.path().join("machine");
        std::fs::create_dir(&machine).unwrap();
        std::fs::write(
            machine.join("fleet.toml"),
            r#"session = "s"
brief = "b.md"
[profiles.work]
kind = "claude"
env = { CLAUDE_CONFIG_DIR = "~/.claude-work" }
[[rules]]
profile = "work"
"#,
        )
        .unwrap();
        let checkout = dir.path().join("co");
        std::fs::create_dir(&checkout).unwrap();
        let cfg = crate::host::Config {
            host: "h".into(),
            session: "s".into(),
            herdr_socket: dir.path().join("none.sock"),
            replica: dir.path().join("replica.db"),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: [("o/r".to_string(), checkout)].into_iter().collect(),
            config_dir: Some(machine),
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = Host::new(
            cfg,
            crate::client::Client::new(
                "http://127.0.0.1:1",
                "t".into(),
                dir.path().join("spool.jsonl"),
            ),
            crate::store::Store::open(&dir.path().join("replica.db")).unwrap(),
        );
        let mut s = State::default();
        s.spawns.insert(
            "req1".into(),
            crate::state::Spawn::requested(
                crate::event::SpawnRequested {
                    name: "w-7".into(),
                    agent: "agent:h/s/w-7".into(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: Some(7),
                    branch: "w-7".into(),
                    profile: "work".into(),
                    brief: String::new(),
                    level: None,
                    lead: None,
                    worktree: None,
                    in_place: false,
                    replaces: None,
                    handoff: None,
                    expect: None,
                    why: String::new(),
                },
                "agent:h/s/lead".into(),
                String::new(),
                Utc::now(),
            ),
        );
        assert_eq!(
            agent_quota_kind(&host, &s, "agent:h/s/w-7", "claude"),
            "claude@~/.claude-work"
        );
        assert_eq!(
            agent_quota_kind(&host, &s, "agent:h/s/w-7", "codex"),
            "codex",
            "only claude splits accounts"
        );
        assert_eq!(
            agent_quota_kind(&host, &s, "agent:h/s/hand-started", "claude"),
            "claude",
            "without a spawn profile there is only the stock account"
        );
    }

    /// #457: an implementer whose context was compacted 3 times this incarnation is worn out
    /// once its turn is over; its lead is asked once per compaction without --stuck-act.
    #[test]
    fn an_implementer_compacted_three_times_is_worn_out_once_its_turn_is_over() {
        use crate::event::{
            Actor, ActorKind, AgentDown, AgentSignal, AgentStateChanged, AgentUp, Envelope, Level,
        };
        let t0 = Utc::now() - Duration::minutes(30);
        let (a, c) = ("agent:h/s/a", "agent:h/s/c");
        let ev = |mins: i64, actor: &str, body| {
            let mut e = Envelope::new(
                Actor {
                    kind: if actor.starts_with("host:") {
                        ActorKind::Host
                    } else {
                        ActorKind::Agent
                    },
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + Duration::minutes(mins);
            e
        };
        let up = |id: &str| {
            ev(
                0,
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: id.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Done,
                    pane: None,
                }),
            )
        };
        let role = |id: &str, level, lead: Option<&str>| {
            ev(
                0,
                c,
                Known::AgentRole(crate::event::AgentRole {
                    agent: id.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
        };
        let spawn = |id: &str, name: &str| {
            ev(
                0,
                c,
                Known::SpawnRequested(Box::new(crate::event::SpawnRequested {
                    expect: None,
                    name: name.into(),
                    agent: id.into(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: Some(7),
                    branch: "b".into(),
                    profile: "cl".into(),
                    brief: "do it".into(),
                    level: Some(Level::Implementer),
                    lead: Some(c.into()),
                    worktree: None,
                    replaces: None,
                    handoff: None,
                    in_place: false,
                    why: "t".into(),
                })),
            )
        };
        let compact = |mins, id: &str| {
            ev(
                mins,
                id,
                Known::AgentSignal(AgentSignal {
                    agent: id.into(),
                    program: "claude".into(),
                    signal: "compacting".into(),
                    detail: None,
                }),
            )
        };
        let state = |mins, id: &str, st| {
            ev(
                mins,
                "host:h",
                Known::AgentState(AgentStateChanged {
                    agent: id.into(),
                    state: st,
                    session: None,
                }),
            )
        };
        let mut log = vec![
            up(a),
            up(c),
            role(c, Level::RootCoordinator, None),
            role(a, Level::Implementer, Some(c)),
            spawn(a, "a"),
            spawn(c, "c"),
        ];
        for m in 1..=3 {
            log.push(compact(m, c)); // a lead is never worn out
        }
        let worn = |log: &[Event]| -> Vec<String> {
            worn_out(&State::fold(log), log, "h", "agent:h/s/", Utc::now())
                .into_iter()
                .cloned()
                .collect()
        };
        log.push(compact(1, a));
        log.push(compact(2, a));
        assert!(worn(&log).is_empty(), "two compactions");
        log.push(compact(3, a));
        log.push(state(3, a, AgentState::Working));
        assert!(worn(&log).is_empty(), "mid-turn: no work in flight is cut");
        log.push(state(4, a, AgentState::Done));
        assert_eq!(worn(&log), [a]);
        // #651: devin's `PreCompact` fires for every background attempt, retries under a
        // rate limit included; only its `PostCompaction` is a compaction.
        let devin = |mins, signal: &str| {
            ev(
                mins,
                a,
                Known::AgentSignal(AgentSignal {
                    agent: a.into(),
                    program: "devin".into(),
                    signal: signal.into(),
                    detail: None,
                }),
            )
        };
        let mut dv = log[..6].to_vec();
        dv.push(state(1, a, AgentState::Done));
        let limited = |mins, wait: &str| {
            let mut e = devin(mins, "rate_limit");
            if let Body::Known(Known::AgentSignal(d)) = &mut e.body {
                d.detail = Some(format!("rate limit resets in {wait}"));
            }
            e
        };
        dv.push(limited(2, "90 minutes"));
        dv.extend((0..16).map(|_| devin(3, "compacting")));
        let st = State::fold(&dv);
        assert!(!st.compactions.contains_key(a), "attempts are not counted");
        assert_eq!(
            st.episodes[a].cause.kind(),
            StuckCause::RateLimit,
            "nor hide the limit"
        );
        dv.extend((4..7).map(|m| devin(m, "compacted")));
        assert!(worn(&dv).is_empty(), "never while rate limited");
        dv.push(devin(6, "idle"));
        assert!(worn(&dv).is_empty(), "an idle notice does not lift it");
        dv.push(devin(7, "turn_end"));
        assert_eq!(worn(&dv), [a]);
        dv.push(ev(
            8,
            "host:h",
            Known::AgentStuck(crate::event::AgentStuck {
                agent: a.into(),
                cause: Some(StuckCause::RateLimit),
                detail: "rate limited".into(),
                until: None,
                session: None,
            }),
        ));
        assert!(
            worn(&dv).is_empty(),
            "a rate-limit stuck record holds it too"
        );
        dv.pop();
        // A limit past its reset holds nothing.
        dv.push(limited(8, "1 minutes"));
        assert_eq!(worn(&dv), [a]);
        // Devin's limit is the account's: a sibling's screen holds this agent too.
        let b = "agent:h/s/b";
        let mut sibling = up(b);
        let mut own = up(a);
        for e in [&mut sibling, &mut own] {
            if let Body::Known(Known::AgentUp(u)) = &mut e.body {
                u.kind = Some("devin".into());
            }
        }
        dv[0] = own;
        let mut theirs = limited(9, "90 minutes");
        if let Body::Known(Known::AgentSignal(d)) = &mut theirs.body {
            d.agent = b.into();
        }
        dv.extend([sibling, theirs]);
        assert!(worn(&dv).is_empty(), "a sibling's limit is this login's");
        // `compacted` ends a `compacting` episode and no other one; Claude counts it once.
        let mut cl = log[..6].to_vec();
        cl.extend([compact(1, a), devin(2, "compacted")]);
        if let Body::Known(Known::AgentSignal(d)) = &mut cl[7].body {
            d.program = "claude".into();
        }
        let st = State::fold(&cl);
        assert_eq!(st.compactions[a].count, 1);
        assert!(!st.episodes.contains_key(a));
        cl.extend([limited(3, "90 minutes"), devin(4, "compacted")]);
        assert_eq!(
            State::fold(&cl).episodes[a].cause.kind(),
            StuckCause::RateLimit
        );
        // Finished work, or a retire under way, is not handed on.
        let mut st = State::fold(&log);
        st.tasks.insert(
            "t".into(),
            crate::state::task_for_test(
                "p",
                "T",
                crate::event::TaskState::Completed,
                Some(a.into()),
                t0,
            ),
        );
        assert!(
            worn_out(&st, &log, "h", "agent:h/s/", Utc::now()).is_empty(),
            "its task is done"
        );
        let mut retiring = log.clone();
        retiring.push(ev(
            4,
            c,
            Known::RetireRequested(crate::event::RetireRequested {
                agent: a.into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            }),
        ));
        assert!(worn(&retiring).is_empty(), "a retire under way");
        // A READY PR merged: delivered, never handed on (qaf457 a); an unmerged one is no bar.
        let mut ready = log.clone();
        ready.push(ev(
            4,
            a,
            Known::MsgSent(MsgSent {
                to: c.into(),
                kind: "READY".into(),
                reference: "o/r#12".into(),
                text: "t".into(),
                closes: vec![],
                group: None,
            }),
        ));
        assert_eq!(worn(&ready), [a], "READY, not merged");
        ready.push(ev(
            4,
            c,
            Known::MergeDone(crate::event::MergeDone {
                repo: "o/r".into(),
                pr: 12,
                sha: "s".into(),
                commit: None,
                skip_review: None,
            }),
        ));
        assert!(worn(&ready).is_empty(), "its PR merged");
        // No spawn record: nothing to hand over.
        let mut st = State::fold(&log);
        st.spawns.retain(|_, sp| sp.request.agent != a);
        assert!(
            worn_out(&st, &log, "h", "agent:h/s/", Utc::now()).is_empty(),
            "no spawn record"
        );
        // A replacement already requested (and not failed): the restart dedupe.
        let mut replaced = log.clone();
        let mut r = spawn("agent:h/s/a-2", "a-2");
        if let Body::Known(Known::SpawnRequested(q)) = &mut r.body {
            q.replaces = Some(a.into());
        }
        replaced.push(r);
        assert!(worn(&replaced).is_empty(), "a replacement is open");
        // A failed replacement is tried once per compaction, not once per pass.
        let mut failed = replaced.clone();
        let mut res = ev(
            4,
            "host:h",
            Known::SpawnResult(crate::event::SpawnResult {
                agent: "agent:h/s/a-2".into(),
                ok: false,
                pane: None,
                worktree: None,
                error: Some("x".into()),
            }),
        );
        res.re = Some(failed.last().unwrap().id.clone());
        failed.push(res);
        assert!(worn(&failed).is_empty(), "failed since the last compaction");
        failed.push(compact(6, a));
        assert_eq!(worn(&failed), [a], "a later compaction retries");
        assert!(
            worn_out(&State::fold(&log), &log, "h", "agent:h/t/", Utc::now()).is_empty(),
            "another session's"
        );
        // Without --stuck-act its lead is asked, once per compaction.
        let st = State::fold(&log);
        let m = handoff_suggestion(&st, a, "no --stuck-act");
        assert_eq!(
            (m.to.as_str(), m.kind.as_str(), m.reference.as_str()),
            (c, "HANDOFF?", a)
        );
        assert!(m.text.contains("3 times"), "{}", m.text);
        log.push(ev(5, "host:h", Known::MsgSent(m)));
        assert!(worn(&log).is_empty(), "asked");
        log.push(compact(6, a));
        assert_eq!(worn(&log), [a], "asked again after a later compaction");
        // A new incarnation starts at zero.
        log.push(ev(
            7,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        ));
        log.push(up(a));
        assert!(!State::fold(&log).compactions.contains_key(a));
    }

    /// #460: after a login expiry, an agent stopped on its account gets one CONTINUE once a turn
    /// of the same login (same host, same program) ends after its stop; a turn from before the
    /// stop, another host's or another program's never resumes it.
    #[test]
    fn a_turn_of_the_same_login_after_the_stop_resumes_an_agent_stopped_on_its_account() {
        use crate::event::{Actor, ActorKind, AgentSignal, AgentUp, Envelope};
        let t0 = Utc::now() - Duration::minutes(30);
        let ev = |mins: i64, actor: (ActorKind, &str), body| {
            let mut e = Envelope::new(
                Actor {
                    kind: actor.0,
                    id: actor.1.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + Duration::minutes(mins);
            e
        };
        let up = |name: &str, host: &str| {
            ev(
                0,
                (ActorKind::Host, "host:h"),
                Known::AgentUp(AgentUp {
                    agent: format!("agent:{host}/s/{name}"),
                    host: host.into(),
                    kind: Some("claude".into()),
                    state: AgentState::Done,
                    pane: None,
                }),
            )
        };
        let sig = |mins, agent: &str, program: &str, signal: &str| {
            ev(
                mins,
                (ActorKind::Agent, agent),
                Known::AgentSignal(AgentSignal {
                    agent: agent.into(),
                    program: program.into(),
                    signal: signal.into(),
                    detail: None,
                }),
            )
        };
        let (a, c) = ("agent:h/s/a", "agent:h/s/c");
        let role = |agent: &str, level, lead: Option<&str>| {
            ev(
                0,
                (ActorKind::Agent, c),
                Known::AgentRole(crate::event::AgentRole {
                    agent: agent.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
        };
        let mut log = vec![
            up("a", "h"),
            up("c", "h"),
            up("x", "k"),
            role(c, crate::event::Level::RootCoordinator, None),
            role(a, crate::event::Level::Implementer, Some(c)),
        ];
        log.push(sig(1, c, "claude", "turn_end")); // before the stop
        log.push(sig(2, a, "claude", "account"));
        // Claude's idle_prompt a minute later keeps the stop.
        log.push(sig(3, a, "claude", "idle"));
        log.push(sig(3, "agent:k/s/x", "claude", "turn_end")); // another host's login
        log.push(sig(4, c, "codex", "turn_end")); // another program's
        let resumes =
            |log: &[Event]| account_resumes(&State::fold(log), log, "h", "agent:h/s/", true);
        assert!(resumes(&log).is_empty(), "nothing proves this login fixed");
        log.push(sig(5, c, "claude", "turn_end"));
        let got = resumes(&log);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!((got[0].to.as_str(), got[0].kind.as_str()), (a, "CONTINUE"));
        assert_eq!(got[0].reference, "account");
        log.push(ev(
            6,
            (ActorKind::Host, "host:h"),
            Known::MsgSent(got[0].clone()),
        ));
        assert!(resumes(&log).is_empty(), "already sent");
        // The CONTINUE fails: a stops again. The turn at minute 5 does not resume that stop.
        log.push(sig(7, a, "claude", "account"));
        assert!(resumes(&log).is_empty(), "a turn from before the new stop");
        // Nor does a later turn of its login: a has not ended a turn of its own since its last
        // resume, so its login may be broken for it alone. No loop.
        log.push(sig(8, c, "claude", "turn_end"));
        assert!(resumes(&log).is_empty(), "one resume until a ends a turn");
        // a works again and ends a turn; a later outage is resumed again. Without --stuck-act
        // the lead is told instead, once; another session's agents are not this process's.
        log.push(sig(9, a, "claude", "prompt"));
        log.push(sig(10, a, "claude", "turn_end"));
        log.push(sig(11, a, "claude", "account"));
        log.push(sig(12, c, "claude", "turn_end"));
        let st = State::fold(&log);
        let told = account_resumes(&st, &log, "h", "agent:h/s/", false);
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!((told[0].to.as_str(), told[0].kind.as_str()), (c, "RESUME"));
        assert_eq!(told[0].reference, a);
        log.push(ev(
            13,
            (ActorKind::Host, "host:h"),
            Known::MsgSent(told[0].clone()),
        ));
        assert!(account_resumes(&State::fold(&log), &log, "h", "agent:h/s/", false).is_empty());
        assert!(account_resumes(&st, &[], "h", "agent:h/t/", true).is_empty());
    }

    /// A Devin screen: `above` the input box, `input` in it.
    fn devin(above: &str, input: &str) -> String {
        let r = "─".repeat(60);
        format!(
            "{above}\n{r}\n❭ {input}\n{r}\nSWE-2.1 Medium · bypass   Context: 164k / 262k tokens (62%)\n"
        )
    }

    const LIMIT: &str = " ✓ Read lines 1-300 in ./scripts/x.ts\n\n ▲ Something went wrong\n   Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will reset in 10 minutes (at 15:01 UTC). Send a message to retry\n";

    fn utc(h: u32, m: u32) -> DateTime<Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 12, 3)
            .unwrap()
            .and_hms_opt(h, m, 0)
            .unwrap()
            .and_utc()
    }

    /// A Codex pane as it shows its usage limit (layout from a live pane; text made generic).
    fn codex(above: &str, input: &str) -> String {
        format!(
            "› [agent-fleet lead→x-1] TASK 7: do the thing (event 01ABC; ack:\n  agent-fleet read)\n\n\n{above}\n\n\n› {input}\n\n  gpt medium · ~/w/x-1 · x-1 · Ready · Context 22% left · 5h 0% left · Main [default]\n  ← for agents · ? for shortcuts      ⚠ 6 warnings · f2 to view\n"
        )
    }

    const CODEX_LIMIT: &str = "■ You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again at 9:26 PM.";

    #[test]
    fn a_codex_usage_limit_screen_is_blocked_on_quota_until_its_local_reset() {
        let cet = chrono::FixedOffset::east_opt(3600).unwrap();
        let s = codex(CODEX_LIMIT, "Ask Codex to do anything");
        // 9:26 PM CET is 20:26 UTC.
        let reset = Some(utc(20, 26));
        let at = |now| codex_screen(&s, now, cet).unwrap();
        assert_eq!(
            at(utc(17, 15)),
            Screen {
                state: AgentState::Blocked,
                until: reset,
                fixed: true,
                signal: "quota"
            }
        );
        assert_eq!(at(utc(20, 27)).state, AgentState::Idle, "past its reset");
        // An empty box and a wrapped notice read the same.
        let wrapped = CODEX_LIMIT.replacen(" visit", "\nvisit", 1);
        assert_eq!(
            codex_screen(&codex(&wrapped, ""), utc(17, 15), cet)
                .unwrap()
                .until,
            reset
        );
        // Early morning, the time names this evening... and just after midnight, last night's.
        assert_eq!(at(utc(4, 0)).until, reset);
        assert_eq!(at(utc(23, 30)).state, AgentState::Idle);
        // Working, idle at the box, and text typed into it.
        let busy = codex(
            "• Working (12s • esc to interrupt)",
            "Ask Codex to do anything",
        );
        assert_eq!(
            codex_screen(&busy, utc(17, 0), cet).unwrap().state,
            AgentState::Working
        );
        let idle = codex("• Done: the PR is open.", "Ask Codex to do anything");
        assert_eq!(
            codex_screen(&idle, utc(17, 0), cet).unwrap().state,
            AgentState::Idle
        );
        assert_eq!(
            codex_screen(&codex(CODEX_LIMIT, "half a reply"), utc(17, 0), cet),
            None
        );
        // A reply that mentions the phrase is not the notice.
        let prose = codex("• the usage limit is per user", "");
        assert_eq!(
            codex_screen(&prose, utc(17, 0), cet).unwrap().state,
            AgentState::Idle
        );
        assert!(screen_reader("codex").is_some() && screen_reader("claude").is_none());
        // A reset on another day names its date; none at all is still the limit.
        let dated = CODEX_LIMIT.replace("9:26 PM", "Dec 4th, 2026 1:15 AM");
        let d = codex_screen(&codex(&dated, ""), utc(22, 0), cet).unwrap();
        assert_eq!(
            (d.state, d.until, d.fixed),
            (
                AgentState::Blocked,
                Some(utc(0, 15) + Duration::days(1)),
                true
            )
        );
        let later = "■ You’ve hit your usage limit. Upgrade to Pro or try again later.";
        let l = codex_screen(&codex(later, ""), utc(22, 0), cet).unwrap();
        assert_eq!((l.state, l.until), (AgentState::Blocked, None));
    }

    #[test]
    fn a_recorded_limit_lifts_at_its_reset_and_a_day_shift_is_the_same_reset() {
        let sig = |signal: &str, detail: Option<&str>| {
            crate::state::signalled(signal, detail, "codex", utc(17, 0))
                .unwrap()
                .program
                .unwrap()
        };
        let quota = sig(
            "quota",
            Some("usage limit resets in 60 minutes (at 18:00 UTC)"),
        );
        assert_eq!(recorded_reset(&quota), utc(18, 0));
        assert_eq!(
            recorded_reset(&sig("quota", Some("usage limit reached"))),
            utc(17, 30)
        );
        assert_eq!(recorded_reset(&sig("rate_limit", None)), utc(17, 5));
        let r = utc(18, 0);
        assert!(same_reset(r, r) && same_reset(r + Duration::days(1), r));
        assert!(same_reset(r + Duration::minutes(1), r));
        assert!(!same_reset(r + Duration::hours(3), r), "a new limit");
    }

    #[test]
    fn a_devin_rate_limit_above_its_working_directory_line_is_blocked() {
        // Devin 2026-12 draws the working directory between its last block and the box.
        let s = " \u{25b2} Something went wrong\n   Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will reset in 49 minutes (at 15:01 UTC). Send a message to retry\n\n \u{25cf} ~/worktrees/app/dv-1\n────────────────────\n\u{276d} Ask Devin to build features, fix bugs, or work on your code\n────────────────────\nSWE-2.1 Medium \u{b7} bypass";
        assert_eq!(
            devin_screen(s, utc(14, 12)),
            Some((AgentState::Blocked, Some(utc(15, 1)), true))
        );
        // The line alone is a pane at its prompt.
        let idle =
            " \u{25cf} /work/app/dv-1\n────────────────────\n\u{276d} \n────────────────────";
        assert_eq!(
            devin_screen(idle, utc(14, 12)),
            Some((AgentState::Idle, None, false))
        );
    }

    #[test]
    fn a_devin_rate_limit_screen_is_blocked_until_its_reset_then_idle() {
        let s = devin(LIMIT, "Ask Devin to build features");
        let reset = Some(utc(15, 1));
        assert_eq!(
            devin_screen(&s, utc(14, 51)),
            Some((AgentState::Blocked, reset, true))
        );
        // Past the reset the same screen is a pane at its prompt.
        assert_eq!(
            devin_screen(&s, utc(15, 2)),
            Some((AgentState::Idle, reset, true))
        );
        // A notice left on screen half a day after its reset is old, not tomorrow's.
        assert_eq!(
            devin_screen(&s, utc(23, 30)),
            Some((AgentState::Idle, reset, true))
        );
        // An empty box reads the same.
        assert_eq!(
            devin_screen(&devin(LIMIT, ""), utc(14, 51)),
            Some((AgentState::Blocked, reset, true))
        );
        // Without the clock time the countdown counts from now.
        let rel = devin(
            " ▲ Something went wrong\n   Reached free model rate limit. Your limit will reset in 10 minutes. Send a message to retry",
            "",
        );
        assert_eq!(
            devin_screen(&rel, utc(14, 0)),
            Some((AgentState::Blocked, Some(utc(14, 10)), false))
        );
    }

    #[test]
    fn a_devin_at_its_prompt_is_idle_and_one_with_a_spinner_is_working() {
        let idle = devin(
            " ✓ Edited ./a.rs +1\n\nDone: the PR is open.\n",
            "Ask Devin to build features",
        );
        assert_eq!(
            devin_screen(&idle, utc(14, 0)),
            Some((AgentState::Idle, None, false))
        );
        let busy = devin(
            " ✓ Edited ./a.rs +1\n\n⠈⠃ Thinking · 2m 45s (esc twice to interrupt)",
            "Guide Devin while it works",
        );
        assert_eq!(
            devin_screen(&busy, utc(14, 0)),
            Some((AgentState::Working, None, false))
        );
        // A notice above a busy box is history: the turn resumed.
        let resumed = devin(
            &format!("{LIMIT}\n⠈⠃ Thinking · 5s (esc twice to interrupt)"),
            "Guide Devin while it works",
        );
        assert_eq!(
            devin_screen(&resumed, utc(14, 51)),
            Some((AgentState::Working, None, false))
        );
        // A notice further up, the agent's later work below it: not limited.
        let later = devin(
            &format!("{LIMIT}\n ✓ Ran agent-fleet read\n"),
            "Ask Devin to build features",
        );
        assert_eq!(
            devin_screen(&later, utc(14, 51)),
            Some((AgentState::Idle, None, false))
        );
        // A tool line naming the phrase is no notice.
        let tool = devin(" ✓ Ran rg 'rate limit' src", "Ask Devin to build features");
        assert_eq!(
            devin_screen(&tool, utc(14, 0)),
            Some((AgentState::Idle, None, false))
        );
        // Text typed in the box, or no box: nothing to say.
        assert_eq!(
            devin_screen(&devin("x", "half a sentence"), utc(14, 0)),
            None
        );
        assert_eq!(devin_screen("plain output\n", utc(14, 0)), None);
        // Prose quoting the phrase is not a notice.
        let prose = devin(
            "The rate limit resets in 3 minutes, I said.",
            "Ask Devin to build features",
        );
        assert_eq!(
            devin_screen(&prose, utc(14, 0)),
            Some((AgentState::Idle, None, false))
        );
    }

    #[test]
    fn a_claude_footer_with_a_running_shell_is_background_work() {
        let box_ = "─".repeat(40);
        let screen = |footer: &str| {
            format!("⏺ Started the eval in the background.\n\n{box_}\n❯ \n{box_}\n  {footer}\n")
        };
        for n in ["1 shell", "3 shells", "12 shells"] {
            let f = format!("⏵⏵ bypass permissions on (shift+tab to cycle) · {n} still running");
            assert!(background_shell(&screen(&f)), "{f}");
        }
        assert!(!background_shell(&screen(
            "⏵⏵ bypass permissions on (shift+tab to cycle)"
        )));
        assert!(!background_shell(&screen("· 0 shells still running")));
        // the agent's own prose quoting the phrase is not the footer
        assert!(!background_shell(&format!(
            "⏺ The footer reads 1 shell still running\n\n{box_}\n❯ \n{box_}\n  ? for shortcuts\n"
        )));
    }

    fn agent(state: AgentState, worked: bool) -> Agent {
        let now = Utc::now();
        Agent {
            life: String::new(),
            host: "h".into(),
            kind: Some("devin".into()),
            pane: None,
            state,
            since: now,
            worked: worked.then_some(now),
            finished: None,
            session: String::new(),
            usage: None,
        }
    }

    fn quota_out(until: Option<DateTime<Utc>>) -> Quota {
        Quota {
            windows: vec![crate::event::QuotaWindow {
                name: "5h".into(),
                used_pct: 100.0,
                resets_at: until,
            }],
            plan: None,
            exhausted: true,
            read_at: Utc::now(),
            ts: Utc::now(),
            exhausted_since: Some(Utc::now()),
        }
    }

    fn kind(c: Option<Cause>) -> Option<StuckCause> {
        c.map(|c| c.kind)
    }

    #[test]
    fn retry_in_reads_compound_durations() {
        assert_eq!(
            retry_in("RESOURCE_EXHAUSTED: Individual quota reached. Resets in 4h2m29s."),
            Some(Duration::hours(4) + Duration::minutes(2) + Duration::seconds(29))
        );
        assert_eq!(
            retry_in("rate limit, retry after 30s"),
            Some(Duration::seconds(30))
        );
        assert_eq!(
            retry_in("quota resets in ~45 minutes"),
            Some(Duration::minutes(45))
        );
        assert_eq!(retry_in("git reset in 3 steps"), None);
    }

    #[test]
    fn agy_spent_reset_ignores_the_claude_gpt_buckets() {
        let now = Utc::now();
        let near = now + Duration::minutes(10);
        let far = now + Duration::hours(4);
        let weekly = now + Duration::hours(30);
        let q = Quota {
            windows: vec![
                crate::event::QuotaWindow {
                    name: "claude/gpt 5h".into(),
                    used_pct: 100.0,
                    resets_at: Some(near),
                },
                crate::event::QuotaWindow {
                    name: "gemini 5h".into(),
                    used_pct: 100.0,
                    resets_at: Some(far),
                },
                crate::event::QuotaWindow {
                    name: "gemini week".into(),
                    used_pct: 100.0,
                    resets_at: Some(weekly),
                },
            ],
            plan: None,
            exhausted: true,
            read_at: now,
            ts: now,
            exhausted_since: Some(now),
        };
        assert_eq!(spent_reset(Some("agy"), Some(&q), now), Some(weekly));
        assert_eq!(spent_reset(Some("devin"), Some(&q), now), Some(near));
    }

    #[test]
    fn every_cause_is_read_off_a_fixture_screen() {
        let now = Utc::now();
        let later = now + Duration::hours(2);
        // quota: the program says so on screen; `agent.quota` only lends `until` —
        // the account being out alone is no cause
        let c = stuck_cause(
            Some("devin"),
            "Quota exhausted — come back later",
            Some(&quota_out(Some(later))),
            now,
        )
        .unwrap();
        assert_eq!((c.kind, c.until), (StuckCause::Quota, Some(later)));
        assert!(stuck_cause(Some("devin"), "", Some(&quota_out(Some(later))), now).is_none());
        // … and its own screen text alone names it too
        let c = stuck_cause(
            Some("devin"),
            "Quota exhausted — come back later",
            None,
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::Quota);
        for (prog, screen) in [
            ("devin", "Quota exhausted — come back later"),
            (
                "claude",
                "You've hit your usage limit. Your limit reached resets at 3pm",
            ),
            ("codex", "You have hit your usage limit"),
        ] {
            let c = stuck_cause(Some(prog), screen, None, now).unwrap();
            assert_eq!(c.kind, StuckCause::Quota, "{prog}: {screen}");
        }
        // rate_limit: a short retry window on screen
        let c = stuck_cause(
            Some("devin"),
            "Rate limit reached, resets in ~12 minutes",
            None,
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::RateLimit);
        assert_eq!(c.until, Some(now + Duration::minutes(12)));
        let c = stuck_cause(
            Some("claude"),
            "429: rate limit, retry after 30s",
            None,
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::RateLimit);
        // unsent: the hint, or a pasted brief in the box
        let c = stuck_cause(Some("devin"), "Press Enter to send queued", None, now).unwrap();
        assert_eq!(c.kind, StuckCause::Unsent);
        let devin_box = "output\n──────────────\n❭ fix the login button\n──────────────\nSWE-2 High · Context: 10,000 / 200,000 tokens (5%)\n";
        let c = stuck_cause(Some("devin"), devin_box, None, now).unwrap();
        assert_eq!(c.kind, StuckCause::Unsent);
        assert_eq!(
            queued_text(devin_box).as_deref(),
            Some("fix the login button")
        );
        // context_full
        let full = "SWE-2 High · Context: 190,000 / 200,000 tokens (95%)\n";
        let c = stuck_cause(Some("devin"), full, None, now).unwrap();
        assert_eq!(c.kind, StuckCause::ContextFull);
        let c = stuck_cause(
            Some("claude"),
            "Context left until auto-compact: 8%",
            None,
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::ContextFull);
        let c = stuck_cause(Some("codex"), "8% context left", None, now).unwrap();
        assert_eq!(c.kind, StuckCause::ContextFull);
        // error
        for screen in [
            "Something went wrong. Try again.",
            "Send a message to continue",
            "API Error: 500 Internal Server Error",
        ] {
            let c = stuck_cause(Some("devin"), screen, None, now).unwrap();
            assert_eq!(c.kind, StuckCause::Error, "{screen}");
        }
        // nothing recognized → None; cause_of maps the rest
        assert!(stuck_cause(Some("devin"), "all quiet", None, now).is_none());
        assert_eq!(
            cause_of(
                &State::default(),
                "agent:h/s/a",
                &agent(AgentState::Blocked, false),
                None
            )
            .kind,
            StuckCause::Permission
        );
        // A screen that set `blocked` on its own notice keeps its cause (#310, #335).
        for kind in [StuckCause::RateLimit, StuckCause::Quota] {
            let c = cause_of(
                &State::default(),
                "agent:h/s/a",
                &agent(AgentState::Blocked, true),
                Some(Cause::simple(kind, "the notice")),
            );
            assert_eq!(c.kind, kind);
        }
        assert_eq!(
            cause_of(
                &State::default(),
                "agent:h/s/a",
                &agent(AgentState::Idle, true),
                None
            )
            .kind,
            StuckCause::Waiting
        );
        assert_eq!(
            cause_of(
                &State::default(),
                "agent:h/s/a",
                &agent(AgentState::Idle, false),
                None
            )
            .kind,
            StuckCause::Unknown
        );
        assert_eq!(
            cause_of(
                &State::default(),
                "agent:h/s/a",
                &agent(AgentState::Working, true),
                None
            )
            .kind,
            StuckCause::Unknown
        );
    }

    #[test]
    fn signals_come_from_chrome_lines_never_the_agents_prose() {
        let now = Utc::now();
        // The agent's own prose and tool output (`⏺`, `│`, `⎿`, `•` lines) can quote a
        // banner without the program meaning it — none of these is a cause.
        for (prog, screen) in [
            (
                "claude",
                "⏺ I updated the React context so it follows the auth flow.",
            ),
            ("claude", "⏺ The context now allows a null user"),
            ("claude", "⏺ See the context handling at line 120"),
            ("codex", "• 100% context left · ? for shortcuts"),
            ("codex", "• 96% context left"),
            ("claude", "⏺ Added a usage limit check"),
            ("devin", "⏺ the \"Quota exhausted\" banner"),
            ("claude", "⏺ Added rate limit middleware"),
            ("devin", "⏺ Fixed the API error toast"),
            ("devin", "⏺ shows \"Something went wrong\""),
            ("claude", "  ⎿  Something went wrong"),
            ("devin", "│ usage limit"),
            ("devin", "git reset in 3 steps"),
        ] {
            assert!(
                stuck_cause(Some(prog), screen, None, now).is_none(),
                "{prog}: {screen}"
            );
        }
        // And the real chrome lines still classify.
        assert_eq!(
            kind(stuck_cause(Some("codex"), "8% context left", None, now)),
            Some(StuckCause::ContextFull)
        );
        assert_eq!(
            kind(stuck_cause(
                Some("claude"),
                "Context left until auto-compact: 8%",
                None,
                now
            )),
            Some(StuckCause::ContextFull)
        );
        // A codex count-down footer is not full at 96 or 100.
        assert!(stuck_cause(Some("codex"), "96% context left", None, now).is_none());
        assert!(
            stuck_cause(
                Some("codex"),
                "100% context left · ? for shortcuts",
                None,
                now
            )
            .is_none()
        );
    }

    #[test]
    fn prose_blocks_and_replies_carry_no_signal() {
        let now = Utc::now();
        // A signal quoted in a wrapped reply, a continuation line, a printed file or
        // a Devin reply is the agent talking — never the program's state.
        for (prog, screen) in [
            ("claude", "⏺ This change enforces a\n  usage limit per user"),
            ("claude", "⏺ Summary:\n  - Added rate limit middleware"),
            (
                "claude",
                "⏺ The client now retries on\n  API error responses",
            ),
            (
                "codex",
                "• The endpoint now returns\n  \"rate limit exceeded, retry after 30s\"",
            ),
            (
                "claude",
                "⏺ Read(src/rl.ts)\n  ⎿  Read 3 lines\n     export const RL = \"Rate limit reached\"",
            ),
            (
                "devin",
                " I added a Quota exhausted banner to the settings page.",
            ),
            (
                "devin",
                " The form now shows Something went wrong when the request fails.",
            ),
        ] {
            assert!(
                stuck_cause(Some(prog), screen, None, now).is_none(),
                "{prog}: {screen}"
            );
        }
        // a hard-wrapped continuation resumes at column 0 — still inside its block
        for (prog, screen) in [
            ("claude", "⏺ this change adds a\nusage limit per user"),
            ("codex", "• the endpoint returns\nrate limit exceeded"),
            (
                "devin",
                "I added a Quota exhausted banner to the settings page.",
            ),
            (
                "devin",
                "The form now shows Something went wrong when the request fails.",
            ),
        ] {
            assert!(
                stuck_cause(Some(prog), screen, None, now).is_none(),
                "{prog}: {screen}"
            );
        }
        // and a real notice — Devin's `▲ Quota exhausted` alert, icon and title —
        // still lands, indented or not, inside a block or after a blank line
        for (screen, want) in [
            (" ▲ Quota exhausted", StuckCause::Quota),
            ("▲ Quota exhausted", StuckCause::Quota),
            (" [X] Quota exhausted", StuckCause::Quota),
            ("⏺ done\n ▲ Usage limit reached", StuckCause::Quota),
            (" ⏺ done\n\n ✗ Something went wrong", StuckCause::Error),
        ] {
            assert_eq!(
                kind(stuck_cause(Some("devin"), screen, None, now)),
                Some(want),
                "{screen}"
            );
        }
    }

    #[test]
    fn the_screen_decides_and_unsent_trumps_noise() {
        let now = Utc::now();
        let c = stuck_cause(
            Some("devin"),
            "Press Enter to send queued\nresets in 3 min",
            Some(&quota_out(None)),
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::Unsent);
        let c = stuck_cause(
            Some("devin"),
            "resets in 3 min\nPress Enter to send queued",
            None,
            now,
        )
        .unwrap();
        assert_eq!(c.kind, StuckCause::Unsent);
        assert_eq!(
            kind(stuck_cause(Some("claude"), "usage limit", None, now)),
            Some(StuckCause::Quota)
        );
    }

    #[test]
    fn the_input_box_holds_the_queued_and_the_pasted() {
        let screen = "○ do the thing\n──────────────\n❭ Press Enter to send queued\n──────────────\nSWE-2 High · Context: 1,000 / 200,000 tokens (1%)\n";
        assert_eq!(queued_text(screen).as_deref(), Some("do the thing"));
        let two = "○ one\n○ two\n──────────────\n❭ Press Enter to send queued\n──────────────\nSWE-2 High · Context: 1,000 / 200,000 tokens (1%)\n";
        assert_eq!(queued_text(two).as_deref(), Some(""));
        let empty = "──────────────\n❭ Guide Devin while it works\n──────────────\nSWE-2 High · Context: 1,000 / 200,000 tokens (1%)\n";
        assert_eq!(queued_text(empty).as_deref(), Some(""));
        assert!(queued_text("no box here").is_none());
    }

    fn cause(k: StuckCause, until: Option<DateTime<Utc>>) -> Cause {
        Cause {
            kind: k,
            detail: "d".into(),
            until,
        }
    }

    fn near_q(now: DateTime<Utc>) -> Cause {
        cause(StuckCause::Quota, Some(now + Duration::minutes(10)))
    }

    fn state_with_lead() -> State {
        let mut s = State::default();
        for (id, level, lead) in [
            ("agent:h/s/a", Level::Implementer, Some("agent:h/s/lead")),
            ("agent:h/s/lead", Level::DomainLead, Some("agent:h/s/root")),
            ("agent:h/s/root", Level::RootCoordinator, None),
        ] {
            s.roles.insert(
                id.into(),
                crate::state::Role {
                    level,
                    lead: lead.map(Into::into),
                    domain: None,
                    by: "agent:h/s/x".into(),
                    since: Utc::now(),
                },
            );
        }
        s
    }

    /// The host's record never replaces what the program said: once the hold ends, the
    /// signalled cause is back.
    #[test]
    fn a_held_record_does_not_swallow_the_programs_signal() {
        let now = Utc::now();
        let a = agent(AgentState::Idle, true);
        let id = "agent:h/s/a";
        let mut s = State::default();
        let mut stop =
            crate::state::signalled("error", Some("boom"), "claude", now + Duration::hours(1))
                .unwrap();
        stop.cause = crate::state::EpisodeCause::Held;
        stop.detail = "held".into();
        stop.recorded = true;
        s.episodes.insert(id.into(), stop);
        let c = signal_cause(&s, id, &a, now).expect("the signal stands");
        assert_eq!(c.kind, StuckCause::Error);
        assert!(c.detail.contains("boom"), "{}", c.detail);
    }

    /// Giving up on a failed tell does not give up the `continue` that was never tried.
    #[test]
    fn a_twice_failed_rate_limit_tell_still_continues() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let c = |now| Ctx {
            s: &s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: None,
        };
        let rl = cause(StuckCause::RateLimit, Some(now + Duration::minutes(5)));
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::RateLimit);
        for _ in 0..2 {
            let act = step(&c(now), &rl, ep).expect("tell");
            ep.resolve(&act, false);
        }
        let notice = step(&c(now), &rl, ep).expect("notice");
        assert!(
            matches!(&notice, Act::Tell { kind, .. } if kind == "RATE_LIMIT_FAILED"),
            "{notice:?}"
        );
        ep.resolve(&notice, true);
        let later = now + Duration::minutes(6);
        assert!(matches!(step(&c(later), &rl, ep), Some(Act::Continue)));
    }

    /// `step`, with the act landing — what `check` does when the write succeeds.
    fn go(c: &Ctx, cause: &Cause, ep: &mut Episode) -> Option<Act> {
        let act = step(c, cause, ep);
        if let Some(act) = &act {
            ep.resolve(act, true);
        }
        act
    }

    /// A failed act is retried once, then the lead hears of the failure once.
    #[test]
    fn a_failed_act_is_retried_once_and_then_told() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let c = Ctx {
            s: &s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: Some("haiku"),
        };
        let far = cause(StuckCause::Quota, Some(now + Duration::hours(2)));
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Quota);
        for _ in 0..2 {
            let act = step(&c, &far, ep).expect("handoff");
            assert!(matches!(act, Act::Handoff { .. }), "{act:?}");
            assert!(step(&c, &far, ep).is_none(), "in flight");
            ep.resolve(&act, false);
        }
        let act = step(&c, &far, ep).expect("the failure is told");
        assert!(matches!(&act, Act::Tell { text, .. } if text.contains("failed twice")));
        ep.resolve(&act, true);
        assert!(step(&c, &far, ep).is_none());
        // Another incarnation of the same agent is another episode.
        let mut next = a.clone();
        next.session = "up2".into();
        let ep = ep.for_cause(&next, a.since, StuckCause::Quota);
        assert!(step(&c, &far, ep).is_some());
    }

    /// Nobody to tell: the act stays owed instead of counting as done.
    #[test]
    fn an_act_with_nobody_to_tell_stays_owed() {
        let now = Utc::now();
        let a = agent(AgentState::Idle, true);
        let alone = State::default();
        let led = state_with_lead();
        let q = cause(StuckCause::Question, None);
        let ctx = |s| Ctx {
            s,
            id: "agent:h/s/a",
            a: &a,
            hint: "",
            now,
            handoff: None,
        };
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Question);
        assert!(step(&ctx(&alone), &q, ep).is_none());
        assert!(matches!(step(&ctx(&led), &q, ep), Some(Act::Tell { .. })));
    }

    #[test]
    fn the_policy_acts_once_per_episode_per_cause() {
        let now = Utc::now();
        let s = state_with_lead();
        let a = agent(AgentState::Idle, true);
        let id = "agent:h/s/a";
        let ctx = |hint: &'static str, now, handoff: Option<&'static str>| Ctx {
            s: &s,
            id,
            a: &a,
            hint,
            now,
            handoff,
        };
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Quota);
        // far-out quota with an on_quota target that has quota → handoff
        let far = cause(StuckCause::Quota, Some(now + Duration::hours(2)));
        assert!(matches!(
            go(&ctx("", now, Some("haiku")), &far, ep),
            Some(Act::Handoff { .. })
        ));
        // a second pass in the same episode does nothing
        assert!(go(&ctx("", now, Some("haiku")), &far, ep).is_none());
        // no vetted target → tell the lead, never hand off
        let mut ep2 = Episode::default();
        let ep2 = ep2.for_cause(&a, a.since, StuckCause::Quota);
        match go(&ctx("", now, None), &far, ep2) {
            Some(Act::Tell { to, kind, text }) => {
                assert_eq!((to.as_str(), kind.as_str()), ("agent:h/s/lead", "QUOTA"));
                assert!(text.contains("out of quota until"), "{text}");
            }
            x => panic!("{x:?} is no tell"),
        }
        // an unknown reset is not "far" — a tell even with a vetted target
        let mut ep2c = Episode::default();
        let ep2c = ep2c.for_cause(&a, a.since, StuckCause::Quota);
        match go(
            &ctx("", now, Some("haiku")),
            &cause(StuckCause::Quota, None),
            ep2c,
        ) {
            Some(Act::Tell { text, .. }) => {
                assert!(text.contains("an unknown time"), "{text}")
            }
            x => panic!("{x:?} is no tell"),
        }
        // a near reset → tell, even with a vetted target
        let mut ep2b = Episode::default();
        let ep2b = ep2b.for_cause(&a, a.since, StuckCause::Quota);
        assert!(matches!(
            go(&ctx("", now, Some("haiku")), &near_q(now), ep2b),
            Some(Act::Tell { .. })
        ));
        // quota near: one tell, no continue ever
        let mut ep3 = Episode::default();
        let ep3 = ep3.for_cause(&a, a.since, StuckCause::Quota);
        let near = cause(StuckCause::Quota, Some(now + Duration::minutes(10)));
        assert!(matches!(
            go(&ctx("", now, None), &near, ep3),
            Some(Act::Tell { .. })
        ));
        let past = now + Duration::minutes(11);
        assert!(go(&ctx("", past, None), &near, ep3).is_none());
        // rate limit: one tell naming the reset before until, continue once after
        let mut ep4 = Episode::default();
        let ep4 = ep4.for_cause(&a, a.since, StuckCause::RateLimit);
        let rl = cause(StuckCause::RateLimit, Some(now + Duration::minutes(5)));
        match go(&ctx("", now, None), &rl, ep4) {
            Some(Act::Tell { kind, text, .. }) => {
                assert_eq!(kind, "RATE_LIMIT");
                assert!(text.contains("rate limited until"), "{text}");
            }
            _ => panic!("no tell before the reset"),
        }
        assert!(go(&ctx("", now, None), &rl, ep4).is_none());
        let later = now + Duration::minutes(6);
        assert!(matches!(
            go(&ctx("", later, None), &rl, ep4),
            Some(Act::Continue)
        ));
        assert!(go(&ctx("", later, None), &rl, ep4).is_none());
        // an unknown rate-limit wait defaults to 5 min — the caller sets `until`
        // error, question, context_full, account, unsent: one tell each, never a keystroke,
        // never a handoff — even with a target on the context
        for k in [
            StuckCause::Error,
            StuckCause::Question,
            StuckCause::ContextFull,
            StuckCause::Account,
            StuckCause::Unsent,
        ] {
            let mut e = Episode::default();
            let e = e.for_cause(&a, a.since, k);
            match go(&ctx("", now, Some("haiku")), &cause(k, None), e) {
                Some(Act::Tell { kind, .. }) => assert_eq!(kind, k.name().to_uppercase()),
                x => panic!("{k:?}: {x:?} is no tell"),
            }
            assert!(go(&ctx("", now, Some("haiku")), &cause(k, None), e).is_none());
        }
        // the tell carries the screen hint when it differs
        let mut e = Episode::default();
        let e = e.for_cause(&a, a.since, StuckCause::Question);
        match go(
            &ctx(" · screen hints a quota line", now, None),
            &cause(StuckCause::Question, None),
            e,
        ) {
            Some(Act::Tell { text, .. }) => assert!(text.contains("screen hints"), "{text}"),
            x => panic!("{x:?} is no tell"),
        }
        // permission/waiting/unknown never act — the stalled/hung push covers them
        for k in [
            StuckCause::Permission,
            StuckCause::Waiting,
            StuckCause::Unknown,
        ] {
            let mut e = Episode::default();
            let e = e.for_cause(&a, a.since, k);
            assert!(go(&ctx("", now, None), &cause(k, None), e).is_none());
        }
    }

    #[test]
    fn held_and_resource_beat_the_screen_and_the_resource_wait_can_be_overdue() {
        let now = Utc::now();
        let mut s = state_with_lead();
        let id = "agent:h/s/a";
        let a = agent(AgentState::Idle, true);
        // a held task: the cause is held whatever the screen says
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test("p", "t", TaskState::Working, Some(id.into()), now),
        );
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("task:p/1".into()),
                what: "ships with the next release".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "agent:h/s/x".into(),
                since: now,
            },
        );
        let detected = Some(Cause::simple(StuckCause::Error, "e"));
        assert_eq!(cause_of(&s, id, &a, detected).kind, StuckCause::Held);
        let mut ep = Episode::default();
        let ep = ep.for_cause(&a, a.since, StuckCause::Held);
        let hc = cause(StuckCause::Held, None);
        assert!(
            go(
                &Ctx {
                    s: &s,
                    id,
                    a: &a,
                    hint: "",
                    now,
                    handoff: None
                },
                &hc,
                ep
            )
            .is_none()
        );
        // a resource wait: cause resource; the tell fires only when overdue
        let mut s2 = state_with_lead();
        s2.worktrees.insert(
            "h:/w/a".into(),
            crate::state::Worktree {
                state: crate::event::WorktreeState {
                    host: "h".into(),
                    path: "/w/a".into(),
                    repo: "/r".into(),
                    branch: None,
                    head: "x".into(),
                    unpushed: 0,
                    dirty: 0,
                    files: vec![],
                    last_commit: now,
                    in_main: false,
                    herdr: false,
                    dirty_submodules: 0,
                },
                since: now,
                orphaned: None,
            },
        );
        s2.resources.insert(
            "h:sim".into(),
            crate::state::Resource {
                host: "h".into(),
                resource: "sim".into(),
                holder: Some(crate::state::Hold {
                    pid: 1,
                    cwd: Some("/w/other".into()),
                    scope: Some("e2e, ~21m".into()),
                    since: now - Duration::minutes(30),
                }),
                waiting: vec![crate::state::Hold {
                    pid: 2,
                    cwd: Some("/w/a".into()),
                    scope: None,
                    since: now - Duration::minutes(10),
                }],
            },
        );
        let mut aq = agent(AgentState::Working, true);
        aq.usage = Some(crate::state::Usage {
            rss_kb: None,
            cpu_pct: Some(0),
            procs: None,
            cwd: Some("/w/a".into()),
            ts: now,
        });
        let c = cause_of(&s2, id, &aq, None);
        assert_eq!(c.kind, StuckCause::Resource);
        assert!(c.detail.contains("waiting for sim"), "{}", c.detail);
        let mut ep2 = Episode::default();
        let ep2 = ep2.for_cause(&aq, aq.since, StuckCause::Resource);
        let rc = cause(StuckCause::Resource, None);
        // 10 min in behind a ~21m ETA: not overdue
        assert!(
            go(
                &Ctx {
                    s: &s2,
                    id,
                    a: &aq,
                    hint: "",
                    now,
                    handoff: None
                },
                &rc,
                ep2
            )
            .is_none()
        );
        // past 2× the ETA: one tell to the lead
        let later = now + Duration::minutes(40);
        let x = go(
            &Ctx {
                s: &s2,
                id,
                a: &aq,
                hint: "",
                now: later,
                handoff: None,
            },
            &rc,
            ep2,
        );
        assert!(matches!(x, Some(Act::Tell { .. })), "{x:?}");
        assert!(
            go(
                &Ctx {
                    s: &s2,
                    id,
                    a: &aq,
                    hint: "",
                    now: later,
                    handoff: None
                },
                &rc,
                ep2
            )
            .is_none()
        );
    }

    #[test]
    fn a_signal_acts_only_in_its_own_turn() {
        let now = Utc::now();
        let mut s = state_with_lead();
        let id = "agent:h/s/a";
        let sig = |s: &mut State, since: DateTime<Utc>| {
            s.episodes.insert(
                id.into(),
                crate::state::signalled("rate_limit", None, "claude", since).unwrap(),
            );
        };
        // The agent worked AFTER the signal arrived — a replayed event, not this turn's.
        let mut a = agent(AgentState::Idle, false);
        a.kind = Some("claude".into());
        a.worked = Some(now - Duration::minutes(5));
        a.since = now - Duration::minutes(2);
        sig(&mut s, now - Duration::minutes(10));
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(
            cause_of(&s, id, &a, None).kind,
            StuckCause::Waiting,
            "a stale rate_limit is no cause, and no continue"
        );
        // A signal at or after the last working stretch still names the cause.
        sig(&mut s, now - Duration::minutes(4));
        assert_eq!(
            kind(signal_cause(&s, id, &a, now)),
            Some(StuckCause::RateLimit)
        );
    }

    #[test]
    fn devins_quota_cause_needs_the_episode_to_start_inside_the_outage() {
        let now = Utc::now();
        let id = "agent:h/s/a";
        let t_out = now - Duration::minutes(30);
        let mut s = state_with_lead();
        s.quotas.insert(
            "h:devin".into(),
            Quota {
                windows: vec![],
                plan: None,
                exhausted: true,
                read_at: now,
                ts: t_out,
                exhausted_since: Some(t_out),
            },
        );
        // Idle since BEFORE the account ran out: just idle — waiting, not quota.
        let mut a = agent(AgentState::Idle, true);
        a.since = t_out - Duration::minutes(10);
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(cause_of(&s, id, &a, None).kind, StuckCause::Waiting);
        // Idle since after the outage began: the quota cause.
        a.since = t_out + Duration::minutes(5);
        assert_eq!(kind(signal_cause(&s, id, &a, now)), Some(StuckCause::Quota));
        // But a finished task is never a quota handoff — the work is done.
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test(
                "p",
                "t",
                TaskState::Completed,
                Some(id.into()),
                t_out + Duration::minutes(5),
            ),
        );
        assert!(signal_cause(&s, id, &a, now).is_none());
        assert_eq!(cause_of(&s, id, &a, None).kind, StuckCause::Waiting);
    }

    impl std::fmt::Debug for Act {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Continue => write!(f, "Continue"),
                Self::Tell { kind, .. } => write!(f, "Tell({kind})"),
                Self::Handoff { to, .. } => write!(f, "Handoff({to})"),
            }
        }
    }

    /// Antigravity CLI (`agy` 1.3.6) screens captured from a live herdr pane: its idle and
    /// working chrome names no stuck cause. It checkpoints its own context, so it has no
    /// context footer to read.
    #[test]
    fn agy_idle_and_working_screens_are_not_stuck() {
        let rule = "─".repeat(60);
        let footer = "? for shortcuts            Gemini 3.8 Flash · high";
        let idle = format!("Antigravity CLI 1.3.6\n\n{rule}\n>\n{rule}\n{footer}\n");
        let working = format!(
            "{rule}\n> Count from 1 to 40\n⣽  Generating...\n{rule}\n>\n{rule}\nesc to cancel            Gemini 3.8 Flash · high\n"
        );
        let now = Utc::now();
        for screen in [idle, working] {
            assert!(
                stuck_cause(Some("agy"), &screen, None, now).is_none(),
                "{screen}"
            );
        }
    }
}
