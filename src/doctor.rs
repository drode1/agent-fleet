//! `agent-fleet doctor`: what needs a human look, read off the state. Pure, like the reducer.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;

use crate::event::{AgentState, Level};
use crate::state::{Agent, Hold, State, Worktree};
use crate::ui::{ago, at, dur, hold};
use crate::update::short;

/// Idle, done or blocked this long: the agent is stale.
pub const STALE: Duration = Duration::hours(2);
/// Working this long with no CPU and no change in its worktree: the agent may be hung.
pub const HUNG: Duration = Duration::minutes(30);
/// `HUNG` for an agent no `proc.hung` names: its own stall, or one the watch cannot see into.
pub const HUNG_UNPROVEN: Duration = Duration::minutes(90);
pub const HUNG_CPU_PCT: u32 = 2;
pub const HEAVY_RSS_KB: u64 = 4 * 1024 * 1024;
pub const HEAVY_CPU_PCT: u32 = 200;
/// Commits this old and still on no remote are worth a nudge.
pub const UNPUSHED: Duration = Duration::hours(1);
/// How long a worktree no agent holds keeps commits on no remote before the coordinator is asked
/// about it (#455).
pub const ORPHAN_ASK: Duration = Duration::hours(24);
/// A clean worktree nobody works in, untouched this long, is clutter.
pub const ABANDONED: Duration = Duration::days(3);
/// A clean worktree nobody works in, still running processes this long after it last changed.
pub const LEFTOVER: Duration = Duration::minutes(10);
/// A refused kill stays a finding this long.
pub const REFUSED: Duration = Duration::hours(1);
/// Queued this long for a resource: worth a look at who holds it.
pub const QUEUED: Duration = Duration::minutes(10);
/// A tell still undelivered this long: its recipient is busy, blocked, or has no host ringing.
pub const UNDELIVERED: Duration = Duration::minutes(10);
/// A quota window this full with its reset still ahead: slow down or it will run out.
pub const QUOTA_PCT: f64 = 90.0;
/// A spawn request unanswered this long means its host is not listening.
pub const SPAWN_UNANSWERED: Duration = Duration::minutes(5);
/// Idle or blocked this long after working: somebody should be told. Same as `host --stall-min`.
pub const STALLED: Duration = Duration::minutes(crate::spawn::STALL_MIN as i64);
/// A failed spawn stays a finding this long.
pub const SPAWN_FAILED: Duration = Duration::hours(1);
/// A host's latest self-update that failed is a finding for this long after the request, and
/// longer while the host still runs the commit it failed on (nothing will ask it again until
/// `origin/main` moves); one a live host left unanswered is a finding from `UPDATE_UNANSWERED`
/// after it.
pub const UPDATE_FAILED: Duration = Duration::hours(2);
/// A failed update is kept past `UPDATE_FAILED` only while its host reported this recently.
pub const UPDATE_HOST_RECENT: Duration = Duration::hours(24);
/// Above the longest an update can take to answer: the wait for another update's lock plus a
/// build (`update::LOCK_WAIT` + `update::BUILD`, 65 min), with room for the git steps.
pub const UPDATE_UNANSWERED: Duration = Duration::minutes(75);
/// A `proc.hung` report confirmed this recently is kill proof: three watch ticks.
pub const HUNG_FRESH: Duration = Duration::minutes(6);
/// A hot-group report this old is stale: the host scans every five minutes.
pub const HOG_FRESH: Duration = Duration::minutes(10);
/// A stopped hot group stays visible this long.
pub const HOG_STOPPED: Duration = Duration::hours(1);
/// A host whose `host.health` is older than this is not compared for `build`.
pub const HOST_LIVE: Duration = Duration::minutes(10);
/// Hosts that agree on a commit `origin/main` left behind this long are a `build` finding: the
/// self-update (asked within 5 min, done in minutes) did not take.
pub const BEHIND: Duration = Duration::minutes(15);
/// Files every branch touches; sharing them is not duplicate work.
const SHARED_BY_ALL: &[&str] = &[
    "bun.lock",
    "package-lock.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "Cargo.lock",
    "uv.lock",
];

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Finding {
    /// `stale`, `hung`, `heavy`, `duplicate`, `forgotten`, `unpushed`, `orphan`, `hog`, `breach`,
    /// `queued`, `undelivered`, `refused`, `role`, `quota`, `spawn`, `unanswered`, `unmanaged`, `stalled`, `build`, `update`, `orphan-pr`, `tmp`, `unknown-session`, `host`, `path`, `target`, `rotate`, `bug`.
    /// `orphan-pr`, `tmp`, `unknown-session` and `path` are added by `main`; `bug` by `self_check`.
    pub kind: &'static str,
    /// The agent id or `<host>:<path>` it is about.
    pub subject: String,
    pub detail: String,
}

fn finding(kind: &'static str, subject: impl Into<String>, detail: String) -> Finding {
    Finding {
        kind,
        subject: subject.into(),
        detail,
    }
}

/// A missing session and a stale generation require different remedies.
pub fn unknown_sessions(
    state: &State,
    host: &str,
    server: &str,
    sessions: &[crate::opencode::SessionInfo],
) -> Vec<Finding> {
    let prefix = crate::spawn::agent_prefix(host, server);
    sessions.iter().filter_map(|session| {
        let meta = session.fleet.as_ref()?;
        if session.archived || meta.host != host || meta.server != server
            || meta.agent != format!("{prefix}{}", meta.name) {
            return None;
        }
        let id = &session.id;
        let detail = match state.agents.get(&meta.agent) {
            Some(birth) if birth.pane.as_deref() == Some(id) => return None,
            Some(_) => format!("another session holds {}; check rotation before adoption", meta.agent),
            None => {
                if meta.spawn.as_ref().and_then(|id| state.spawns.get(id))
                    .is_some_and(|s| s.request.agent == meta.agent && s.result().is_none()) {
                    return None;
                }
                format!("OpenCode session for {} missing from hub; verify ownership before agent-fleet adopt {id}", meta.agent)
            }
        };
        Some(finding("unknown-session", format!("{host}:{id}"), detail))
    }).collect()
}

/// A devin's compactions count only from its `PostCompaction` hook (#651): without it its
/// worn-out handoff is silently off. `home` is this host's.
pub fn devin_hooks(s: &State, host: &str, home: &std::path::Path) -> Option<Finding> {
    let devin = |a: &Agent| a.host == host && a.kind.as_deref() == Some("devin");
    let wired = [".config/devin/config.json", ".claude/settings.json"]
        .iter()
        .filter_map(|f| std::fs::read(home.join(f)).ok())
        .filter_map(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
        .any(|v| {
            ["PostCompaction", "PostCompact"]
                .iter()
                .any(|e| v["hooks"][e].to_string().contains("hook signal"))
        });
    (s.agents.values().any(devin) && !wired).then(|| {
        finding(
            "hooks",
            host,
            "no devin PostCompaction hook runs `agent-fleet hook signal`: a devin worn out by \
             compactions is never handed off; add it to ~/.config/devin/config.json"
                .into(),
        )
    })
}

/// The attribution invariant's self-check (#449): a process a live agent's marker owns must
/// never reach an ORPHAN finding — its own env's, or any ancestor's, up to init. When the
/// proof got through anyway, the line says "fleet bug" instead of offering the kill — an
/// attributed process is nobody's to stop but its owner's. Reads this host's environments
/// only; a pid on another host, or an environment that cannot be read, keeps its finding.
pub fn self_check(s: &State, host: &str, f: &mut [Finding]) {
    let procs = crate::scan::Procs::read();
    self_check_in(s, host, f, &procs, &crate::scan::env_mark)
}

fn self_check_in(
    s: &State,
    host: &str,
    f: &mut [Finding],
    procs: &crate::scan::Procs,
    env: &dyn Fn(u32) -> Option<crate::scan::Marks>,
) {
    let (panes, spawned) = crate::scan::marks_context(s, host);
    for x in f.iter_mut() {
        if x.kind != "orphan" {
            continue;
        }
        let Some((h, pid)) = x.subject.rsplit_once(':') else {
            continue;
        };
        if h != host {
            continue;
        }
        let Ok(pid) = pid.parse::<u32>() else {
            continue;
        };
        let o = s.proof(h, pid).and_then(crate::state::ProcProof::orphan);
        // A stray in a live agent's tree carrying that agent's mark is expected, not a bug.
        if s.proof(h, pid)
            .is_some_and(crate::state::ProcProof::report_only)
        {
            continue;
        }
        // The marker may sit on the process or on any ancestor — attribution covers the
        // whole subtree the same way `Attrib::owner` walks it.
        let mut at = Some(pid);
        let mut owner = None;
        for _ in 0..512 {
            let Some(cur) = at else { break };
            let started = if cur == pid {
                o.map(|o| o.started)
            } else {
                procs.0.get(&cur).and_then(|p| p.started)
            };
            if let Some(marks) = env(cur)
                && let Some(a) = crate::scan::mark_owner(&marks, &panes, &spawned, started)
                    .filter(|a| s.agents.contains_key(a))
            {
                owner = Some(a);
                break;
            }
            at = procs.0.get(&cur).map(|p| p.ppid).filter(|pp| *pp > 1);
        }
        let Some(owner) = owner else {
            continue;
        };
        x.kind = "bug";
        x.detail = format!(
            "fleet bug: marked to live agent {owner} yet proved an orphan — {}",
            x.detail.split(" — kill:").next().unwrap_or(&x.detail)
        );
    }
}

/// The worktree an agent works in: the deepest one on its host containing its cwd.
pub fn worktree_of<'a>(s: &'a State, a: &Agent) -> Option<(&'a String, &'a Worktree)> {
    containing(s, &a.host, a.usage.as_ref()?.cwd.as_deref()?)
}

/// The deepest known worktree on `host` containing `dir`.
fn containing<'a>(s: &'a State, host: &str, dir: &str) -> Option<(&'a String, &'a Worktree)> {
    s.worktrees
        .iter()
        .filter(|(_, w)| {
            w.state.host == host
                && (dir == w.state.path || dir.starts_with(&format!("{}/", w.state.path)))
        })
        .max_by_key(|(_, w)| w.state.path.len())
}

/// #455: the worktrees on `host` the fleet made (verified Fleet marker) that no agent holds, with
/// commits on no remote that main does not already hold (a squash-merged branch whose remote
/// was pruned), agentless for `ORPHAN_ASK` (`Worktree::agentless_since`). Each is the coordinator's to ask about;
/// nothing pushes them.
pub fn orphan_asks<'a>(
    s: &'a State,
    host: &str,
    now: DateTime<Utc>,
) -> Vec<(&'a String, &'a Worktree)> {
    let workers = workers(s);
    s.worktrees
        .iter()
        .filter(|(key, w)| {
            w.state.host == host
                && w.state.fleet_managed
                && w.state.unpushed > 0
                && !w.state.in_main
                && now - w.agentless_since() >= ORPHAN_ASK
                && !workers.contains_key(*key)
        })
        .collect()
}

// How many times this thread walked the fleet in `workers`, for the tests of its callers.
#[cfg(test)]
thread_local!(pub(crate) static WORKER_WALKS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) });

/// Worktree key → the live agents that work in it: their cwd is in it, or they were spawned into
/// it (`State::assigned_worktrees`). Neither `forgotten` nor `dev clean` touches these.
pub fn workers(s: &State) -> BTreeMap<String, Vec<String>> {
    #[cfg(test)]
    WORKER_WALKS.with(|n| n.set(n.get() + 1));
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut add = |key: String, id: &str| {
        let v = out.entry(key).or_default();
        if !v.iter().any(|a| a == id) {
            v.push(id.to_string());
        }
    };
    for (id, a) in &s.agents {
        if let Some((key, _)) = worktree_of(s, a) {
            add(key.clone(), id);
        }
    }
    let hosts: std::collections::BTreeSet<&String> = s.agents.values().map(|a| &a.host).collect();
    for host in hosts {
        for (id, tree) in s.assigned_worktrees(host) {
            if let Some(t) = tree {
                let key = containing(s, host, &t)
                    .map_or_else(|| crate::state::worktree_key(host, &t), |(k, _)| k.clone());
                add(key, &id);
            }
        }
    }
    out
}

/// Who a resource holder is for a capacity rule: its worktree, else its cwd, else its pid.
fn holder_of(s: &State, host: &str, h: &Hold) -> String {
    let Some(cwd) = h.cwd.as_deref() else {
        return format!("pid {}", h.pid);
    };
    s.worktrees
        .iter()
        .filter(|(_, w)| {
            w.state.host == host
                && (cwd == w.state.path || cwd.starts_with(&format!("{}/", w.state.path)))
        })
        .max_by_key(|(_, w)| w.state.path.len())
        .map_or(cwd.to_string(), |(k, _)| k.clone())
}

fn procs(n: u32) -> String {
    format!("{n} process{}", if n == 1 { "" } else { "es" })
}

fn mb(kb: u64) -> String {
    format!("{:.0} MB", kb as f64 / 1024.0)
}

/// `tmp`: each scratch dir on this machine's disk (`base/<session>/<name>`, see `tmpdir`), in a
/// session `host`'s agents or spawns use, that holds files, with its size, named as `host`'s
/// agent. One whose agent is not up says so: nothing removed it (a pane closed while no host ran,
/// or one its agent had left before).
pub fn tmp_findings(s: &State, host: &str, base: &std::path::Path) -> Vec<Finding> {
    let subdirs = |d: &std::path::Path| -> Vec<std::fs::DirEntry> {
        let mut v: Vec<_> = std::fs::read_dir(d)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .collect();
        v.sort_by_key(|e| e.file_name());
        v
    };
    // Only the sessions this host's agents or spawns use: the base is the machine's, shared with
    // every other instance, whose agents this state cannot see.
    let ours: std::collections::BTreeSet<&str> = s
        .agents
        .iter()
        .filter(|(_, a)| a.host == host)
        .filter_map(|(id, _)| id.rsplit('/').nth(1))
        .chain(
            s.spawns
                .values()
                .filter(|sp| sp.request.host == host)
                .map(|sp| sp.request.session.as_str()),
        )
        .collect();
    let mut out = Vec::new();
    for se in subdirs(base) {
        if !ours.contains(se.file_name().to_string_lossy().as_ref()) {
            continue;
        }
        for ae in subdirs(&se.path()) {
            let id = format!(
                "agent:{host}/{}/{}",
                se.file_name().to_string_lossy(),
                ae.file_name().to_string_lossy()
            );
            let b = crate::tmpdir::size(&ae.path());
            if b > 0 {
                let up = if s.agents.contains_key(&id) {
                    ""
                } else {
                    "; no agent up"
                };
                let detail = format!("{} in {}{up}", mb(b / 1024), ae.path().display());
                out.push(finding("tmp", &id, detail));
            }
        }
    }
    out
}

/// A Rust worktree's `target/` this big is worth a `cargo clean` (#303).
pub const TARGET_MAX: u64 = 5 << 30;

/// `target`: each worktree on `host` whose `target/` holds more than `max` bytes (apparent
/// size: a hard-linked object counts once per link), with `cargo clean -p <crate>` as the
/// hint: it drops the crate's own build products, the part that grows, and keeps its deps.
pub fn target_findings(s: &State, host: &str, max: u64) -> Vec<Finding> {
    let mut trees: Vec<&str> = s
        .worktrees
        .values()
        .filter(|w| w.state.host == host)
        .map(|w| w.state.path.as_str())
        .collect();
    trees.sort();
    trees.dedup();
    trees
        .into_iter()
        .filter_map(|t| {
            let wt = std::path::Path::new(t);
            let b = crate::tmpdir::size(&wt.join("target"));
            (b > max).then(|| {
                let krate = std::fs::read_to_string(wt.join("Cargo.toml"))
                    .ok()
                    .and_then(|c| c.parse::<toml::Table>().ok())
                    .and_then(|c| c.get("package")?.get("name")?.as_str().map(str::to_string));
                let clean = match krate {
                    Some(k) => format!("cargo clean -p {k}"),
                    None => "cargo clean".into(),
                };
                finding(
                    "target",
                    format!("{host}:{t}"),
                    format!(
                        "{:.1} GB in {t}/target; run `{clean}` there",
                        b as f64 / (1u64 << 30) as f64
                    ),
                )
            })
        })
        .collect()
}

/// `cache`: each cache directory directly under this machine's cache root whose name a
/// successful spawn record proves is an agent's (`<name>`, `<name>-…` or `<name>.…`), whose
/// agent is down, with its size. Live agents' caches are their own business; ambiguous short
/// names are attributed to nobody (`cache::owned_in`).
pub fn cache_finding(e: &crate::cache::Entry, suffix: &str) -> Finding {
    finding(
        "cache",
        &e.agent,
        format!(
            "{} in {}; agent down{suffix}",
            mb(e.bytes / 1024),
            e.path.display()
        ),
    )
}

pub fn cache_findings(s: &State, host: &str, root: &std::path::Path) -> Vec<Finding> {
    crate::cache::entries_in(s, host, root)
        .iter()
        .filter(|e| !crate::cache::in_use(s, &e.agent))
        .map(|e| cache_finding(e, ""))
        .collect()
}

/// `forgotten`: a linked worktree on `host` (of any clone the host reports, under /tmp too) that
/// is no agent's assigned tree, whose directory name `cache::tree_owner` gives to one agent the
/// log knows on ANY host (`<name>-check`, `<name>-gates`, `<repo>-check-<name>`, the compact
/// `dv1050-check-<sha>`: an agent runs gates on another host over ssh), and whose agent is down:
/// what a retire left behind, with its size. A retire's sweep takes these; this is the backstop.
pub fn extra_findings(s: &State, host: &str) -> Vec<Finding> {
    let workers = workers(s);
    s.worktrees
        .iter()
        .filter(|(k, w)| {
            w.state.host == host && w.state.path != w.state.repo && !workers.contains_key(*k)
        })
        // A spawn's own tree (recorded, or marked in its git dir) is the `forgotten` rule's,
        // with its waits.
        .filter(|(_, w)| {
            !s.spawns
                .values()
                .any(|sp| sp.result().and_then(|r| r.worktree.as_deref()) == Some(&w.state.path))
                && crate::scan::marked_agent(&w.state.path).is_none()
        })
        .filter_map(|(k, w)| {
            let path = std::path::Path::new(&w.state.path);
            let agent = crate::cache::tree_owner(s, path.file_name()?.to_str()?)?;
            if crate::cache::in_use(s, &agent) {
                return None;
            }
            Some(finding(
                "forgotten",
                k,
                format!(
                    "{}, {agent}'s own worktree; agent down: `git worktree remove` it",
                    mb(crate::tmpdir::size(path) / 1024)
                ),
            ))
        })
        .collect()
}

/// `doctor --apply`'s cache step: remove each down agent's attributed cache directory only
/// after the process probe proves nothing has it open; report what happened in the finding.
pub async fn cache_apply(s: &State, host: &str, root: &std::path::Path) -> Vec<Finding> {
    let mut out = Vec::new();
    for e in crate::cache::entries_in(s, host, root) {
        if crate::cache::in_use(s, &e.agent) {
            continue;
        }
        let suffix = match crate::cache::remove_unused(&e.path).await {
            Ok(Some(f)) if f.unseen.is_empty() => "; removed".to_string(),
            Ok(Some(f)) => {
                let pids: Vec<String> = f.unseen.iter().map(u32::to_string).collect();
                format!(
                    "; removed (pids {} unreadable, not checked)",
                    pids.join(" ")
                )
            }
            Ok(None) => "; left in use".to_string(),
            Err(err) => format!("; not removed: {err}"),
        };
        out.push(cache_finding(&e, &suffix));
    }
    out
}

fn files(v: &[&String]) -> String {
    let shown: Vec<&str> = v.iter().take(3).map(|f| f.as_str()).collect();
    match v.len() {
        n if n > 3 => format!("{} (+{})", shown.join(", "), n - 3),
        _ => shown.join(", "),
    }
}

/// `agent` worked, or a later spawn of it succeeded, after its spawn requested at `since`.
fn spawned_since(s: &State, agent: &str, since: DateTime<Utc>) -> bool {
    s.agents
        .get(agent)
        .and_then(|a| a.worked)
        .is_some_and(|w| w > since)
        || s.spawns.values().any(|o| {
            o.request.agent == agent && o.since > since && o.result().is_some_and(|r| r.ok)
        })
}

/// The intentional hold on an agent's open task: an open blocker, else an unfinished dep.
/// `None` when no open task of its is held.
pub fn held(s: &State, id: &str) -> Option<String> {
    for (tid, t) in &s.tasks {
        if t.owner() != Some(id) || t.state().is_terminal() {
            continue;
        }
        for b in s.blockers.values() {
            if b.task.as_deref() == Some(tid) {
                let mut d = format!("held: {}", b.what);
                if let Some(o) = &b.owner {
                    d += &format!(" · {o}");
                }
                if let Some(w) = &b.unblocks_when {
                    d += &format!(" · unblocks {w}");
                }
                return Some(d);
            }
        }
        if let Some(dep) = t
            .blocked_by
            .iter()
            .find(|d| s.tasks.get(*d).is_none_or(|dt| !dt.state().is_terminal()))
        {
            return Some(format!("held: waits for {dep}"));
        }
    }
    None
}

/// A "~21m" or "ETA 3h" in a hold's scope, as a duration.
fn eta_of(scope: &str) -> Option<Duration> {
    let low = scope.to_lowercase();
    let pos = low
        .find('~')
        .map(|p| p + 1)
        .or_else(|| low.find("eta ").map(|p| p + 4))?;
    let rest = low[pos..].trim_start();
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    let n: i64 = digits.parse().ok()?;
    Some(match rest[digits.len()..].trim_start().chars().next() {
        Some('h') => Duration::hours(n),
        _ => Duration::minutes(n),
    })
}

fn eta_str(d: Duration) -> String {
    let m = d.num_minutes();
    if m >= 60 {
        format!("{}h{:02}m", m / 60, m % 60)
    } else {
        format!("{m}m")
    }
}

/// The resource the agent's worktree holds or queues for, as `(detail, since, eta)`: `since`
/// starts the wait's clock, `eta` the holder's stated one ("~21m" in its scope). A legitimate
/// wait, never `hung` or `stalled`.
pub fn resource_wait(s: &State, a: &Agent) -> Option<(String, DateTime<Utc>, Option<Duration>)> {
    let (_, w) = worktree_of(s, a)?;
    let inside = |h: &Hold| {
        h.cwd
            .as_deref()
            .is_some_and(|c| c == w.state.path || c.starts_with(&format!("{}/", w.state.path)))
    };
    for r in s.resources.values().filter(|r| r.host == a.host) {
        if let Some(h) = &r.holder
            && inside(h)
        {
            let scope = h
                .scope
                .as_deref()
                .map(|sc| format!(" ({sc})"))
                .unwrap_or_default();
            return Some((format!("holds {}{scope}", r.resource), h.since, None));
        }
        if let Some(wt) = r.waiting.iter().find(|w| inside(w)) {
            let holder = r.holder.as_ref();
            let eta = holder.and_then(|h| h.scope.as_deref()).and_then(eta_of);
            let behind = holder
                .map(|h| {
                    format!(
                        " behind {}",
                        h.scope
                            .clone()
                            .or_else(|| h.cwd.clone())
                            .unwrap_or_else(|| format!("pid {}", h.pid))
                    )
                })
                .unwrap_or_default();
            let eta_s = eta
                .map(|d| format!(", ~{}", eta_str(d)))
                .unwrap_or_default();
            return Some((
                format!("waiting for {}{behind}{eta_s}", r.resource),
                wt.since,
                eta,
            ));
        }
    }
    None
}

/// `stalled`: idle or blocked at least `min` since it last worked — but never parked: an
/// agent that reached `done` and has not worked since awaits its next assignment, and an
/// idle stretch there is the `stale` finding's to name, not a stall's. The host's push uses
/// this exact predicate, so the board and the notice can never disagree.
pub fn stalled(a: &Agent, now: DateTime<Utc>, min: Duration) -> Option<String> {
    let idle_for = now - a.since;
    let parked = a.finished.is_some_and(|f| a.worked.is_none_or(|w| w <= f));
    (matches!(a.state, AgentState::Idle | AgentState::Blocked)
        && idle_for >= min
        && !parked
        && a.worked.is_some())
    .then(|| format!("idle for {}m since it worked", idle_for.num_minutes()))
}

/// `deaf`: not `working`, and a tell it was rung for again sits unread `min` after its send
/// (`State::unheeded`). The stretch starts at that send, so the `working` blip each ring
/// draws (codex, #348) neither resets it nor makes a `done` agent look parked; for a pane that
/// queues input it starts no earlier than the current state: `(start, text)`.
pub fn deaf(
    s: &State,
    id: &str,
    a: &Agent,
    now: DateTime<Utc>,
    min: Duration,
) -> Option<(DateTime<Utc>, String)> {
    if a.state == AgentState::Working {
        return None;
    }
    let m = s.unheeded(id, now, min)?;
    // A pane that queues input (claude) is rung mid-turn: those rings prove nothing until it
    // has itself sat stopped `min`.
    let start = if crate::state::queues_input(a.kind.as_deref()) {
        m.since.max(a.since)
    } else {
        m.since
    };
    if now - start < min {
        return None;
    }
    Some((
        start,
        format!(
            "{} {} from {} unread for {}m",
            m.kind,
            m.reference,
            crate::host::short(&m.from),
            (now - m.since).num_minutes()
        ),
    ))
}

/// `hung`: `working` and under HUNG_CPU_PCT, its worktree unchanged, for HUNG when the host's watch
/// proved a process of the agent hung (`proc.hung`), else for HUNG_UNPROVEN. A pane tree that
/// samples 0% CPU while a command waits under load proves nothing alone (s-c844, 18 Nov: 38 min,
/// `bun run check` queued under load 68), so the bare reading needs three times as long; the
/// watch's report is what makes 30 minutes enough.
pub fn hung(s: &State, id: &str, a: &Agent, now: DateTime<Utc>) -> Option<String> {
    let need = if hung_pids_of(s, id, now) {
        HUNG
    } else {
        HUNG_UNPROVEN
    };
    // a worktree waiting on a resource is a legitimate wait, not a hang
    if resource_wait(s, a).is_some() {
        return None;
    }
    let u = a.usage.as_ref()?;
    let wt = worktree_of(s, a);
    if a.state != AgentState::Working
        || now - a.since < need
        || !u.cpu_pct.is_some_and(|c| c < HUNG_CPU_PCT)
        || !wt.is_none_or(|(_, w)| now - w.since >= need)
    {
        return None;
    }
    let still = wt.map_or(String::new(), |(_, w)| {
        format!(", its worktree unchanged for {}", ago(now, w.since))
    });
    Some(format!(
        "working for {} at {}% CPU{still}",
        ago(now, a.since),
        u.cpu_pct.unwrap_or(0)
    ))
}

/// Who a stuck agent's notice goes to: its declared lead, else an up root-coordinator, else
/// nobody — and never the agent itself.
pub fn escalate<'a>(s: &'a State, id: &str) -> Option<&'a str> {
    // A lead that is down, gone or retired passes the notice up its own chain (#268); one the
    // log knows nothing of, or whose respawn is in flight or booting, is still addressed, so
    // its tells wait for it.
    let now = Utc::now();
    let dead = |l: &str| {
        matches!(
            s.life(l, now),
            crate::presence::Life::Down { .. }
                | crate::presence::Life::Gone { .. }
                | crate::presence::Life::Retired
        )
    };
    let mut seen: Vec<&str> = vec![id];
    let first = s.roles.get(id).and_then(|r| r.lead.as_deref());
    let mut next = first;
    while let Some(l) = next {
        if !dead(l) {
            return (l != id).then_some(l);
        }
        if seen.contains(&l) {
            break;
        }
        seen.push(l);
        next = s.roles.get(l).and_then(|r| r.lead.as_deref());
    }
    // Nobody up above: the recorded lead still gets it, so its tell dead-letters to the
    // coordinator later instead of never being written.
    s.coordinator().or(first).filter(|r| *r != id)
}

/// "; <who> told" when a stuck agent has somebody, "; nobody to tell" when it does not.
fn told(s: &State, id: &str) -> String {
    escalate(s, id).map_or_else(|| "; nobody to tell".to_string(), |t| format!("; {t} told"))
}

/// What proves one pid killable at scan time. `Worktree` group records are the legacy
/// cwd-backed proof and carry no process start; a `proc.orphaned` record is the explicit
/// proof state and is re-checked against the live attempt by `proof::may_kill` before a
/// signal. `dir` is absent when the proof recorded no cwd: only the legacy proof fails its
/// cwd re-check closed there rather than treating `/` as proof.
#[derive(Debug, Clone, PartialEq)]
#[cfg(test)]
pub struct Killable {
    pub dir: Option<String>,
    pub scan_proof: Option<crate::state::ProcProof>,
    /// The legacy worktree-group evidence's conservative process-table read time. It carries
    /// no start time, so a live process started after it cannot be proved the scan's process.
    pub evidence_at: Option<DateTime<Utc>>,
}

/// Whether the live process is the attempt a kill proof names. A `proc.orphaned` record is
/// permission only through `may_kill`. A worktree group's pid list carries no start time, so
/// its legacy proof is bounded by the scan's process-table read time instead: a pid reused
/// after that scan started later than the evidence and is not its process.
#[cfg(test)]
pub fn proof_attempt(proof: &Killable, live_started: Option<DateTime<Utc>>) -> bool {
    match (&proof.scan_proof, proof.evidence_at) {
        (Some(p), _) => crate::proof::may_kill(Some(p), live_started).is_ok(),
        (None, Some(at)) => crate::proof::legacy_scan_attempt(at, live_started),
        (None, None) => false,
    }
}

/// Whether the live cwd still satisfies a killable proof's cwd evidence. A legacy
/// worktree-group proof is cwd-backed and its directory is mandatory; an explicit scan
/// proof recorded without one is not cwd-backed, so its process-attempt identity alone is
/// the permission `may_kill` re-checks.
#[cfg(test)]
pub fn proof_cwd_matches(proof: &Killable, cwd: Option<&str>) -> bool {
    if let Some(o) = proof
        .scan_proof
        .as_ref()
        .and_then(crate::state::ProcProof::killable_orphan)
    {
        return o
            .cwd
            .as_deref()
            .is_none_or(|dir| cwd.is_some_and(|cwd| crate::scan::inside(cwd, dir)));
    }
    proof
        .dir
        .as_deref()
        .is_some_and(|dir| cwd.is_some_and(|cwd| crate::scan::inside(cwd, dir)))
}

/// Whether the legacy cwd-backed worktree-group proof may act on a pid whose `<host>:<pid>`
/// key also has an explicit proof record. No record is the legacy case; every record goes
/// through `may_kill`, except that a keep which no longer holds is not a veto. `live_started`
/// is the process-table start when the caller has one, or the record's own start when doctor
/// is only deciding which records may name the pid.
pub fn legacy_proof_permits(
    s: &State,
    host: &str,
    pid: u32,
    live_started: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    match s.proof(host, pid) {
        None => true,
        Some(p) if p.kept().is_some_and(|k| !s.keep_live(k, now)) => true,
        Some(p) => crate::proof::may_kill(Some(p), live_started).is_ok(),
    }
}

/// Pids on `host` that doctor proves orphaned. A repo's main checkout is never included:
/// its processes may be the human's. The host's own `proc.orphaned` proofs — a reparented
/// tool whose device is gone, a lock whose recorded owner died — count the same.
#[cfg(test)]
pub fn killable(
    s: &State,
    now: DateTime<Utc>,
    host: &str,
) -> std::collections::BTreeMap<u32, Killable> {
    let mut out: std::collections::BTreeMap<u32, Killable> = findings(s, now)
        .iter()
        .filter(|f| {
            f.kind == "orphan"
                || (f.kind == "forgotten"
                    && s.worktrees
                        .get(&f.subject)
                        .is_some_and(|w| w.state.path != w.state.repo))
        })
        .filter_map(|f| s.worktree_procs.get(&f.subject))
        .filter(|p| p.procs.host == host)
        .flat_map(|p| {
            p.procs
                .pids
                .iter()
                .map(|&pid| (pid, p.procs.path.clone(), p.procs.read_at))
        })
        .filter(|(_, _, evidence_at)| evidence_at.is_some())
        .filter(|(pid, _, _)| !kept_pid(s, host, *pid, now))
        .filter(|(pid, _, _)| {
            let started = s
                .proof(host, *pid)
                .and_then(crate::state::ProcProof::started);
            legacy_proof_permits(s, host, *pid, started, now)
        })
        .map(|(pid, dir, evidence_at)| {
            (
                pid,
                Killable {
                    dir: Some(dir),
                    scan_proof: None,
                    evidence_at,
                },
            )
        })
        .collect();
    // Doctor has no live process table. This still goes through the one permission check,
    // evaluated at the attempt the proof recorded; `kill` evaluates it again against the
    // live process before signalling.
    for p in s
        .proof_records()
        .filter(|p| p.host == host && crate::proof::may_kill(Some(*p), p.started()).is_ok())
    {
        let Some(o) = p.killable_orphan() else {
            continue;
        };
        out.entry(o.pid)
            .and_modify(|k| {
                k.scan_proof = Some(p.clone());
                if k.dir.is_none() {
                    k.dir = o.cwd.clone();
                }
            })
            .or_insert_with(|| Killable {
                dir: o.cwd.clone(),
                scan_proof: Some(p.clone()),
                evidence_at: None,
            });
    }
    out
}

/// A keep on `<host>:<pid>` that still holds — the pid's own start is not checked here:
/// callers with no process table accept the small window a reused pid opens.
fn kept_pid(s: &State, host: &str, pid: u32, now: DateTime<Utc>) -> bool {
    s.keep(host, pid).is_some_and(|k| s.keep_live(k, now))
}

/// Pids on `host` a `proc.hung` report names, with when it was first found hung: a live
/// process with that pid that started later is not the one that hung. Only a report the host
/// confirmed within `HUNG_FRESH` counts: one nobody re-checks proves nothing for `kill`.
#[cfg(test)]
pub fn hung_pids(
    s: &State,
    host: &str,
    now: DateTime<Utc>,
) -> std::collections::BTreeMap<u32, DateTime<Utc>> {
    s.hung
        .values()
        .filter(|h| h.host == host && h.checked.is_some_and(|c| now - c <= HUNG_FRESH))
        .flat_map(|h| {
            let since = h.since.unwrap_or(DateTime::<Utc>::MIN_UTC);
            std::iter::once(h.pid)
                .chain(h.pids.iter().copied())
                .map(move |p| (p, since))
        })
        .collect()
}

/// Whether the host's watch has a fresh `proc.hung` for a process this agent started.
fn hung_pids_of(s: &State, id: &str, now: DateTime<Utc>) -> bool {
    s.hung
        .values()
        .any(|h| h.agent.as_deref() == Some(id) && h.checked.is_some_and(|c| now - c <= HUNG_FRESH))
}

pub fn findings(s: &State, now: DateTime<Utc>) -> Vec<Finding> {
    let mut out = Vec::new();
    for (name, h) in &s.hosts {
        if now - h.ts > HOST_LIVE {
            continue;
        }
        let pressure = h.pressure(&crate::state::Limits::default());
        if !pressure.is_empty() {
            let mut detail = pressure.join("; ");
            let top = h.disk_breakdown(3);
            if pressure.iter().any(|r| r.starts_with("disk free")) && !top.is_empty() {
                detail += &format!("; largest: {}", top.join(", "));
            }
            out.push(finding("host", name, detail));
        }
    }
    // #458: a failed coordinator rotation, until a new session of it comes up.
    for (id, rotation) in &s.rotations {
        if let crate::state::Rotation::Failed { reason, at, .. } = rotation {
            out.push(finding(
                "rotate",
                id,
                format!(
                    "coordinator rotate failed {} ago: {}; the host asks the coordinator again after its next compaction or {} h, and a pane left at its shell needs a start by hand (the BLOCKED tell has the command)",
                    ago(now, *at),
                    reason,
                    crate::rotate::RENUDGE.num_hours()
                ),
            ));
        }
    }
    for (id, w) in &s.waiting {
        if s.agents
            .get(id)
            .is_some_and(|a| a.state != AgentState::Working)
            // `rung`: the host re-rang past its own `--waiting-min`, so both agree for any value.
            && w.rung
        {
            out.push(finding(
                "unanswered",
                id,
                format!(
                    "{} to {} {} ago, no reply: {}",
                    w.kind,
                    w.to,
                    ago(now, w.since),
                    w.text
                ),
            ));
        }
    }
    // Worktree key → the live agents working in it.
    let mut occupied: BTreeMap<&String, Vec<&String>> = BTreeMap::new();
    for (id, a) in &s.agents {
        let wt = worktree_of(s, a);
        // A READY reviewer in its author's tree (#569) is there on purpose.
        if let Some((key, _)) = wt
            && !crate::spawn::find_spawn(s, id).is_some_and(|sp| crate::review::borrowed(s, sp))
        {
            occupied.entry(key).or_default().push(id);
        }
        let idle_for = now - a.since;
        let cause = s
            .episodes
            .get(id)
            .map(|st| format!("; {}", st.cause.kind().name()))
            .unwrap_or_default();
        if let Some(h) = held(s, id) {
            out.push(finding("held", id, format!("{h}{}", told(s, id))));
        } else if resource_wait(s, a).is_none()
            && let Some(detail) = stalled(a, now, STALLED)
        {
            out.push(finding(
                "stalled",
                id,
                format!("{detail}{cause}{}", told(s, id)),
            ));
        }
        if matches!(
            a.state,
            AgentState::Idle | AgentState::Done | AgentState::Blocked
        ) && idle_for >= STALE
        {
            let state = serde_json::to_value(a.state).unwrap_or_default();
            out.push(finding(
                "stale",
                id,
                format!(
                    "{} for {}: give it work or retire it",
                    state.as_str().unwrap_or("?"),
                    ago(now, a.since)
                ),
            ));
        }
        if let Some(r) = s.roles.get(id)
            && let Some(lead) = &r.lead
        {
            if !s.agents.contains_key(lead) {
                out.push(finding("role", id, format!("its lead {lead} is down")));
            }
            if let Some(l) = s.roles.get(lead)
                && l.level <= r.level
            {
                out.push(finding(
                    "role",
                    id,
                    format!("reports to {lead}, a {}, but is a {}", l.level, r.level),
                ));
            }
        }
        if let Some(detail) = hung(s, id, a, now) {
            out.push(finding(
                "hung",
                id,
                format!("{detail}{cause}{}", told(s, id)),
            ));
        }
        let Some(u) = &a.usage else { continue };
        if let (Some(rss), Some(cpu)) = (u.rss_kb, u.cpu_pct)
            && (rss >= HEAVY_RSS_KB || cpu >= HEAVY_CPU_PCT)
        {
            out.push(finding(
                "heavy",
                id,
                format!(
                    "{:.1} GB, {}% CPU over {} processes",
                    rss as f64 / (1024.0 * 1024.0),
                    cpu,
                    u.procs.unwrap_or(0)
                ),
            ));
        }
    }
    let roots: Vec<&String> = s
        .agents
        .keys()
        .filter(|id| {
            s.roles
                .get(*id)
                .is_some_and(|r| r.level == Level::RootCoordinator)
        })
        .collect();
    if roots.len() > 1 {
        let all = roots
            .iter()
            .map(|r| r.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        for extra in roots.iter().skip(1) {
            out.push(finding(
                "role",
                *extra,
                format!("{} root coordinators are up: {all}", roots.len()),
            ));
        }
    }
    for (key, agents) in &occupied {
        if agents.len() > 1 {
            let names: Vec<&str> = agents.iter().map(|a| a.as_str()).collect();
            out.push(finding(
                "duplicate",
                key.as_str(),
                format!(
                    "{} agents in one worktree: {}",
                    agents.len(),
                    names.join(", ")
                ),
            ));
        }
    }
    let busy: Vec<(&String, &Worktree)> = occupied
        .keys()
        .filter_map(|k| s.worktrees.get_key_value(*k))
        .collect();
    for (i, (ka, a)) in busy.iter().enumerate() {
        for (kb, b) in &busy[i + 1..] {
            let shared: Vec<&String> = a
                .state
                .files
                .iter()
                .filter(|f| {
                    b.state.files.contains(f) && !SHARED_BY_ALL.iter().any(|l| f.ends_with(l))
                })
                .collect();
            if !shared.is_empty() {
                out.push(finding(
                    "duplicate",
                    format!("{ka} + {kb}"),
                    format!(
                        "{} and {} both change {}",
                        occupied[ka][0],
                        occupied[kb][0],
                        files(&shared)
                    ),
                ));
            }
        }
    }
    for (key, p) in &s.worktree_procs {
        let p = &p.procs;
        let names = p.names.join(", ");
        // Defence in depth: a directory that is a known worktree is never "deleted".
        if p.orphaned && !s.worktrees.contains_key(key) {
            // A pid a live keep covers is never offered a kill line; a live agent's
            // own is already out — the record itself dropped it at publish (#449).
            let pids: Vec<String> = p
                .pids
                .iter()
                .filter(|pid| !kept_pid(s, &p.host, **pid, now))
                .filter(|pid| {
                    let started = s
                        .proof(&p.host, **pid)
                        .and_then(crate::state::ProcProof::started);
                    legacy_proof_permits(s, &p.host, **pid, started, now)
                })
                .map(u32::to_string)
                .collect();
            let evidence = if pids.is_empty() {
                String::new()
            } else {
                format!(": observed PIDs {}", pids.join(" "))
            };
            out.push(finding(
                "orphan",
                key,
                format!(
                    "{} ({names}) still running in this deleted worktree, {}{evidence}",
                    procs(p.procs),
                    mb(p.rss_kb),
                ),
            ));
        } else if p.rss_kb >= HEAVY_RSS_KB || p.cpu_pct >= HEAVY_CPU_PCT {
            out.push(finding(
                "heavy",
                key,
                format!(
                    "{names}: {}, {}% CPU over {} processes",
                    mb(p.rss_kb),
                    p.cpu_pct,
                    p.procs
                ),
            ));
        }
    }
    for (p, o) in s.orphan_proofs() {
        let key = format!("{}:{}", o.host, o.pid);
        // A stray in a live agent's tree is reported, not killable: nobody's `kill` should
        // reach into a worktree an agent still runs.
        let how = if p.report_only() {
            format!("reparented {}, {}", o.pid, o.why)
        } else {
            format!("reparented {}, {} — observed PIDs: {}", o.pid, o.why, o.pid)
        };
        out.push(finding("orphan", key, how));
    }
    for k in s.kepts() {
        // The pid check is the watch's and `proc`'s — doctor has no process table; a
        // keep that no longer holds (`until` past, or a down owner with none) is no
        // finding.
        if !s.keep_live(k, now) {
            continue;
        }
        let mut detail = format!("kept {}, {} — {}", k.pid, k.why, k.agent);
        if k.by != k.agent {
            detail += &format!(" (by {})", k.by);
        }
        if let Some(u) = k.until {
            detail += &format!(", until {}", crate::ui::at(now, u));
        }
        out.push(finding("kept", format!("{}:{}", k.host, k.pid), detail));
    }
    for v in s.services() {
        out.push(finding(
            "kept",
            format!("{}:{}", v.host, v.pid),
            format!("kept {}, service {}", v.pid, v.unit),
        ));
    }
    for (key, h) in &s.hogs {
        let d = &h.hog;
        let active = d.cpu_pct.is_some() && d.stopped.is_none() && now - h.ts <= HOG_FRESH;
        let stopped = d
            .stopped_at
            .is_some_and(|at| d.stopped.is_some() && now - at <= HOG_STOPPED);
        if !active && !stopped {
            continue;
        }
        let chain = if d.chain.is_empty() {
            "parent chain unknown".to_string()
        } else {
            d.chain.join(" → ")
        };
        let since = d.since.map_or_else(|| "?".into(), |since| ago(now, since));
        let mut detail = format!(
            "{}% CPU over {} for {since}, group {}: {chain}",
            d.cpu_pct.unwrap_or(0),
            procs(d.procs),
            d.pgid,
        );
        if let Some(stopped) = &d.stopped {
            detail += &format!("; stopped: {stopped}");
        } else if d.procs as usize == d.pids.len()
            && d.pids.iter().all(|pid| {
                s.proof(&d.host, *pid)
                    .and_then(crate::state::ProcProof::killable_orphan)
                    .is_some()
            })
            && !d.pids.is_empty()
        {
            let pids: Vec<String> = d.pids.iter().map(u32::to_string).collect();
            detail += &format!(" — observed PIDs: {}", pids.join(" "));
        } else {
            detail += "; no orphan proof: report only";
        }
        out.push(finding("hog", key.clone(), detail));
    }
    // Each host's latest update that concerns it: refused or failed, or never answered by a host
    // that is up. A later success clears it.
    let mut by_since: Vec<_> = s.updates.values().collect();
    by_since.sort_by_key(|u| std::cmp::Reverse(u.since));
    for (host, h) in &s.hosts {
        let up = now - h.ts < Duration::minutes(3);
        // Newest first: a request too young to judge does not hide an older failure.
        for u in &by_since {
            // A request already stale when the host started was ignored by it, not left
            // unanswered.
            // A minute of slack: the host first looks a few seconds after it starts.
            let ignored = h.started.is_some_and(|st| {
                st - u.since >= crate::update::REQUEST_MAX_AGE + Duration::minutes(1)
            });
            let concerns = u.results.contains_key(host)
                || (up
                    && !ignored
                    && u.host.as_deref().is_none_or(|t| t == host)
                    && u.since <= h.ts);
            let age = now - u.since;
            if !concerns {
                continue;
            }
            let r = u.results.get(host);
            // A host that has not reported for a day is gone, not failing.
            let still_failed = now - h.ts < UPDATE_HOST_RECENT
                && r.is_some_and(|r| {
                    r.failed_on().is_some() && r.failed_on() == h.commit.as_deref()
                });
            if age >= UPDATE_FAILED && !still_failed {
                break;
            }
            let why = match r {
                Some(r) if !r.ok() => {
                    format!("failed: {}", r.error().unwrap_or("no error reported"))
                }
                None if age >= UPDATE_UNANSWERED => "not answered".to_string(),
                None => continue,
                Some(_) => break,
            };
            out.push(finding(
                "update",
                format!("host:{host}"),
                format!(
                    "self-update asked {} ago by {}: {why}",
                    ago(now, u.since),
                    u.by
                ),
            ));
            break;
        }
    }
    for (key, h) in &s.hung {
        let pids: Vec<String> = std::iter::once(h.pid)
            .chain(h.pids.iter().copied().filter(|&p| p != h.pid))
            .map(|p| p.to_string())
            .collect();
        let up = h
            .started
            .map(|t| format!(", up {}", ago(now, t)))
            .unwrap_or_default();
        out.push(finding(
            "hung",
            key.clone(),
            format!(
                "{} (pid {}{up}{}) hung {}: {} — observed PIDs: {}",
                h.command
                    .as_deref()
                    .map_or("?".into(), crate::watch::short_cmd),
                h.pid,
                h.agent
                    .as_deref()
                    .map(|a| format!(", {}", crate::host::short(a)))
                    .unwrap_or_default(),
                h.since.map_or("?".into(), |t| ago(now, t)),
                h.evidence.as_deref().unwrap_or("?"),
                pids.join(" ")
            ),
        ));
    }
    let workers = workers(s);
    for (key, w) in &s.worktrees {
        let st = &w.state;
        let running = s.worktree_procs.get(key).map_or(String::new(), |p| {
            format!(
                "; still runs {} ({}), {}",
                procs(p.procs.procs),
                p.procs.names.join(", "),
                mb(p.procs.rss_kb)
            )
        });
        let unsaved = st.unpushed > 0 || st.dirty > 0;
        let unchanged = now - w.since;
        let submodules = match st.dirty_submodules {
            0 => String::new(),
            n if n == st.dirty => " (only submodule pointers moved)".into(),
            n => format!(" ({n} of them submodule pointers)"),
        };
        // Only a worktree Fleet made is the fleet's to call forgotten: a main checkout
        // or a scratch worktree an agent once stood in is somebody's own.
        if !workers.contains_key(key) {
            if st.fleet_managed && unsaved && unchanged >= UNPUSHED {
                out.push(finding(
                    "forgotten",
                    key,
                    format!(
                        "no agent for {}, {} unpushed commits, {} dirty files{submodules}{running}",
                        ago(now, w.since),
                        st.unpushed,
                        st.dirty
                    ),
                ));
            } else if !unsaved
                && st.fleet_managed
                && (now - st.last_commit >= ABANDONED
                    || (!running.is_empty() && unchanged >= LEFTOVER))
            {
                let what = if running.is_empty() {
                    ": remove it"
                } else {
                    ""
                };
                out.push(finding(
                    "forgotten",
                    key,
                    format!(
                        "no agent, nothing unsaved{}, last commit {} ago{running}{what}",
                        if st.in_main {
                            ", all of it in main"
                        } else {
                            ""
                        },
                        ago(now, st.last_commit)
                    ),
                ));
            }
        } else if st.unpushed > 0 && now - st.last_commit >= UNPUSHED {
            out.push(finding(
                "unpushed",
                key,
                format!(
                    "{} commits on {} not on any remote for {}",
                    st.unpushed,
                    st.branch.as_deref().unwrap_or("a detached HEAD"),
                    dur((now - st.last_commit).num_milliseconds().max(0) as u64)
                ),
            ));
        }
    }
    for (key, l) in &s.limits {
        if l.until.is_some_and(|u| now >= u) {
            continue;
        }
        let held: Vec<(&String, &Hold)> = s
            .resources
            .values()
            .filter(|r| r.host == l.host && l.resources.contains(&r.resource))
            .filter_map(|r| Some((&r.resource, r.holder.as_ref()?)))
            .collect();
        let holders: std::collections::BTreeSet<String> =
            held.iter().map(|(_, h)| holder_of(s, &l.host, h)).collect();
        if holders.len() > l.max as usize {
            let what: Vec<String> = held
                .iter()
                .map(|(r, h)| format!("{r}: {}", hold(now, h)))
                .collect();
            out.push(finding(
                "breach",
                key,
                format!(
                    "{} hold {} at once, the rule allows {}: {}",
                    holders.len(),
                    l.resources.join(" / "),
                    l.max,
                    what.join("; ")
                ),
            ));
        }
    }
    // A refusal because the pid was already gone refused nothing.
    for k in s
        .refused_kills
        .iter()
        .filter(|k| now - k.ts < REFUSED && !k.reason.ends_with(crate::kill::GONE))
    {
        out.push(finding(
            "refused",
            &k.by,
            format!(
                "tried to kill pid {} ({}) on {} {} ago: {}",
                k.pid,
                k.name,
                k.host,
                ago(now, k.ts),
                k.reason
            ),
        ));
    }
    for p in s.refused_panes.iter().filter(|p| now - p.ts < REFUSED) {
        out.push(finding(
            "refused",
            &p.by,
            format!(
                "tried to type into {}'s pane {} on {} {} ago instead of `agent-fleet tell`: {}",
                p.agent,
                p.pane,
                p.host,
                ago(now, p.ts),
                p.command
            ),
        ));
    }
    // A pane agent no `spawn` made (started by hand): nothing retires or caps it. Listed once
    // its host rang the lead (`UNMANAGED`), like `unanswered`.
    for (id, a) in &s.agents {
        if s.idle.get(id).is_some_and(|e| e.unmanaged.is_some())
            && crate::spawn::find_spawn(s, id).is_none()
        {
            let wt = worktree_of(s, a)
                .map(|(_, w)| w.state.path.clone())
                .or_else(|| s.first_cwd.get(id).cloned())
                .unwrap_or_else(|| "?".into());
            out.push(finding(
                "unmanaged",
                id,
                format!("session with no spawn record, in {wt}"),
            ));
        }
    }
    for u in s.unmanaged.values() {
        out.push(finding(
            "unmanaged",
            format!("{}:pid {}", u.host, u.pid),
            format!(
                "{} running outside Fleet in {} for {}",
                u.program,
                u.cwd.as_deref().unwrap_or("?"),
                ago(now, u.since)
            ),
        ));
    }
    for (key, q) in &s.quotas {
        if q.exhausted {
            out.push(finding(
                "quota",
                key,
                format!("out of quota (read {} ago)", ago(now, q.read_at)),
            ));
        } else if let Some(w) = q
            .windows
            .iter()
            .find(|w| w.used_pct >= QUOTA_PCT && w.resets_at.is_some_and(|r| r > now))
        {
            out.push(finding(
                "quota",
                key,
                format!(
                    "{} {:.0}% used until {}",
                    w.name,
                    w.used_pct,
                    at(now, w.resets_at.unwrap())
                ),
            ));
        }
    }
    for sp in s.spawns.values() {
        match sp.result() {
            None if now - sp.since >= SPAWN_UNANSWERED => out.push(finding(
                "spawn",
                &sp.request.agent,
                format!(
                    "host {} has not picked it up ({} ago)",
                    sp.request.host,
                    ago(now, sp.since)
                ),
            )),
            Some(r)
                if !r.ok
                    && sp.answered().is_some_and(|t| now - t < SPAWN_FAILED)
                    && !spawned_since(s, &sp.request.agent, sp.since) =>
            {
                out.push(finding(
                    "spawn",
                    &r.agent,
                    format!("spawn failed: {}", r.error.as_deref().unwrap_or("?")),
                ));
            }
            _ => {}
        }
    }
    // Hosts that reported lately but run different builds: one of them missed an update.
    let hosts: Vec<_> = s
        .hosts
        .iter()
        .filter(|(_, h)| now - h.ts < HOST_LIVE)
        .collect();
    let live: Vec<(&String, Option<&str>)> = hosts
        .iter()
        .map(|(n, h)| (*n, h.commit.as_deref()))
        .collect();
    if live.iter().any(|(_, c)| *c != live[0].1) {
        for (name, commit) in &live {
            let others: Vec<String> = live
                .iter()
                .filter(|(n, _)| n != name)
                .map(|(n, c)| format!("{n} {}", short(*c)))
                .collect();
            out.push(finding(
                "build",
                *name,
                format!(
                    "runs {}; {} (agent-fleet self-update)",
                    short(*commit),
                    others.join(", ")
                ),
            ));
        }
    } else {
        // They agree, on a commit `origin/main` has moved past.
        for (name, h) in &hosts {
            if let Some(since) = h.behind_since.filter(|t| now - *t >= BEHIND) {
                out.push(finding(
                    "build",
                    *name,
                    format!(
                        "runs {}, behind origin/main for {} (agent-fleet self-update)",
                        short(h.commit.as_deref()),
                        ago(now, since)
                    ),
                ));
            }
        }
    }
    for (key, r) in &s.resources {
        for w in r.waiting.iter().filter(|w| now - w.since >= QUEUED) {
            let behind = r
                .holder
                .as_ref()
                .map_or("nobody".to_string(), |h| hold(now, h));
            out.push(finding(
                "queued",
                key,
                format!("{}, behind {behind}", hold(now, w)),
            ));
        }
    }
    // Per recipient (a `coordinator` tell counts for its holder): how many tells wait, the
    // oldest, and what the recipient is doing. A recipient that is not up has no host to ring
    // it; `tell` refuses such a recipient.
    let mut waiting: BTreeMap<&str, (usize, DateTime<Utc>)> = BTreeMap::new();
    for m in s.msgs().values().filter(|m| now - m.since >= UNDELIVERED) {
        let Some(r) = s.recipient(&m.to).filter(|r| s.agents.contains_key(r)) else {
            continue;
        };
        let w = waiting.entry(r).or_insert((0, m.since));
        w.0 += 1;
        w.1 = w.1.min(m.since);
    }
    for (to, (n, since)) in waiting {
        let a = &s.agents[to];
        let st = serde_json::to_value(a.state).unwrap_or_default();
        out.push(finding(
            "undelivered",
            to,
            format!(
                "{n} tell(s) waiting, oldest {}; recipient is {} for {}",
                ago(now, since),
                st.as_str().unwrap_or("?"),
                ago(now, a.since)
            ),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    /// `kill`'s attempt check: an explicit proof only through `may_kill`, legacy group
    /// evidence only for a process started by its table read, and neither refuses.
    #[test]
    fn a_kill_proof_names_only_its_own_process_attempt() {
        use super::*;
        use crate::proof::{ProofWrite, write};
        let t0: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let later = Some(t0 + chrono::Duration::seconds(1));
        let scan = |why: &str| {
            write(
                "h",
                42,
                None,
                ProofWrite::Scan {
                    started: Some(t0),
                    cwd: None,
                    why: Some(why.into()),
                    since: None,
                    at: t0,
                },
            )
        };
        let proof = |scan_proof, evidence_at| Killable {
            dir: None,
            scan_proof,
            evidence_at,
        };
        let orphan = proof(scan("worktree gone"), None);
        assert!(proof_attempt(&orphan, Some(t0)));
        assert!(!proof_attempt(&orphan, later), "reused pid");
        assert!(!proof_attempt(&orphan, None), "unreadable start");
        let stray = proof(scan(crate::scan::LIVE_WHY), Some(t0));
        assert!(
            !proof_attempt(&stray, Some(t0)),
            "a report-only proof is not widened by group evidence"
        );
        let group = proof(None, Some(t0));
        assert!(proof_attempt(&group, Some(t0)));
        assert!(
            !proof_attempt(&group, later),
            "started after the group's scan"
        );
        assert!(
            !proof_attempt(&proof(None, None), Some(t0)),
            "no evidence time"
        );
    }

    /// #458: a failed coordinator rotation is one `rotate` finding naming why.
    #[test]
    fn a_failed_rotation_is_one_finding() {
        use super::*;
        let now = Utc::now();
        let mut s = State::default();
        assert!(!findings(&s, now).iter().any(|f| f.kind == "rotate"));
        s.rotations.insert(
            "agent:h/s/coordinator".into(),
            crate::state::Rotation::Failed {
                session: "session-1".into(),
                attempt: 1,
                reason: "agent_pane_busy".into(),
                at: now - chrono::Duration::minutes(5),
                at_shell: false,
            },
        );
        let f: Vec<_> = findings(&s, now)
            .into_iter()
            .filter(|f| f.kind == "rotate")
            .collect();
        assert_eq!(f.len(), 1, "{f:?}");
        assert_eq!(f[0].subject, "agent:h/s/coordinator");
        assert!(f[0].detail.contains("agent_pane_busy"), "{}", f[0].detail);
    }

    #[tokio::test]
    async fn only_managed_sessions_missing_from_hub_suggest_adopt() {
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_lost", "lost", "h", "s", "test");
        fake.insert_session("ses_other", "b", "other", "s", "test");
        fake.insert_session("ses_known", "known", "h", "s", "test");
        fake.insert_session("ses_stale", "known", "h", "s", "test");
        fake.insert_unmanaged("ses_outside");
        let mut state = State::default();
        state.agents.insert(
            "agent:h/s/known".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: Some("ses_known".into()),
                state: AgentState::Idle,
                since: Utc::now(),
                worked: None,
                finished: None,
                session: "g".into(),
                usage: None,
            },
        );
        let got = unknown_sessions(&state, "h", "s", &fake.oc.list().await.unwrap());
        assert_eq!(got.len(), 2);
        assert!(
            got.iter()
                .any(|f| f.detail.ends_with("agent-fleet adopt ses_lost"))
        );
        assert!(
            got.iter()
                .any(|f| f.subject == "h:ses_stale" && !f.detail.contains("agent-fleet adopt"))
        );
    }

    use super::*;
    use crate::event::WorktreeState;
    use crate::state::{Usage, worktree_key};

    #[test]
    fn a_respawning_lead_is_still_addressed_and_only_a_dead_one_escalates() {
        // #534: `Requested` is not dead — a down lead with a spawn in flight keeps its
        // notices; only once that is answered does its own lead take them.
        let now = Utc::now();
        let role = |lead: Option<&str>| crate::state::Role {
            model_role: None,
            level: Level::Implementer,
            lead: lead.map(str::to_string),
            domain: None,
            by: "agent:h/s/root".into(),
            since: now,
        };
        let worker = "agent:h/s/w";
        let lead = "agent:h/s/lead";
        let root = "agent:h/s/root";
        let mut s = State::default();
        s.roles.insert(worker.into(), role(Some(lead)));
        s.roles.insert(lead.into(), role(Some(root)));
        s.roles.insert(root.into(), role(None));
        s.agents
            .insert(root.into(), agent(AgentState::Idle, now, "/w/r", 0, 1));
        s.agents
            .insert_away(lead.into(), now - Duration::minutes(2));
        let mut sp = crate::cache::tests::spawn(lead, "h", true);
        sp.set_answer_for_test(None, None);
        s.spawns.insert("sp".into(), sp);
        assert_eq!(escalate(&s, worker), Some(lead));
        // The respawn failed: now it is dead, and the notice goes up its chain.
        s.spawns.get_mut("sp").unwrap().set_result_for_test(Some(
            serde_json::from_value(serde_json::json!({"agent": lead, "ok": false})).unwrap(),
        ));
        assert_eq!(escalate(&s, worker), Some(root));
    }

    #[test]
    fn a_lead_whose_spawn_can_no_longer_run_is_dead() {
        // An unanswered request past `DEAD_AFTER` is dead:
        // the lead is dead for escalation rather than holding notices forever.
        let now = Utc::now();
        let worker = "agent:h/s/w";
        let lead = "agent:h/s/lead";
        let root = "agent:h/s/root";
        let mut s = State::default();
        let role = |lead: Option<&str>| crate::state::Role {
            model_role: None,
            level: Level::Implementer,
            lead: lead.map(str::to_string),
            domain: None,
            by: "agent:h/s/root".into(),
            since: now,
        };
        s.roles.insert(worker.into(), role(Some(lead)));
        s.roles.insert(lead.into(), role(Some(root)));
        s.roles.insert(root.into(), role(None));
        s.agents
            .insert(root.into(), agent(AgentState::Idle, now, "/w/r", 0, 1));
        // Never seen up: the request's age alone says it.
        let mut sp = crate::cache::tests::spawn(lead, "h", true);
        sp.set_answer_for_test(None, None);
        sp.since = now - Duration::minutes(70);
        s.spawns.insert("sp".into(), sp);
        assert_eq!(escalate(&s, worker), Some(root));
        // Answered ok and never booted, for longer than a boot takes.
        let mut sp = crate::cache::tests::spawn(lead, "h", true);
        sp.since = now - Duration::hours(2);
        sp.set_answered_for_test(Some(sp.since));
        s.spawns.insert("sp".into(), sp);
        assert_eq!(escalate(&s, worker), Some(root));
    }

    fn agent(state: AgentState, since: DateTime<Utc>, cwd: &str, cpu: u32, rss_kb: u64) -> Agent {
        Agent {
            life: String::new(),
            host: "h".into(),
            kind: None,
            pane: None,
            state,
            since,
            worked: None,
            finished: None,
            session: String::new(),
            usage: Some(Usage {
                rss_kb: Some(rss_kb),
                cpu_pct: Some(cpu),
                procs: Some(3),
                cwd: Some(cwd.into()),
                ts: since,
            }),
        }
    }

    fn tree(
        path: &str,
        files: &[&str],
        unpushed: u32,
        dirty: u32,
        since: DateTime<Utc>,
    ) -> Worktree {
        Worktree {
            state: WorktreeState {
                host: "h".into(),
                path: path.into(),
                repo: "/r/main".into(),
                branch: Some("b".into()),
                head: "abc".into(),
                unpushed,
                dirty,
                dirty_submodules: 0,
                files: files.iter().map(|f| f.to_string()).collect(),
                last_commit: since,
                in_main: false,
                fleet_managed: true,
            },
            since,
            orphaned: None,
        }
    }

    #[test]
    fn a_big_target_dir_is_reported_with_the_crates_clean() {
        let d = tempfile::tempdir().unwrap();
        let wt = d.path().join("w");
        std::fs::create_dir_all(wt.join("target/debug")).unwrap();
        std::fs::write(wt.join("Cargo.toml"), "[package]\nname = \"crab\"\n").unwrap();
        std::fs::write(wt.join("target/debug/x"), vec![0u8; 3000]).unwrap();
        let p = wt.display().to_string();
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", &p), tree(&p, &[], 0, 0, Utc::now()));
        let f = target_findings(&s, "h", 2000);
        assert_eq!(f.len(), 1);
        assert_eq!(
            (f[0].kind, f[0].subject.as_str()),
            ("target", format!("h:{p}").as_str())
        );
        assert!(
            f[0].detail.contains("`cargo clean -p crab`"),
            "{}",
            f[0].detail
        );
        assert!(target_findings(&s, "h", 4000).is_empty(), "under the limit");
        assert!(
            target_findings(&s, "other", 0).is_empty(),
            "another host's tree"
        );
    }

    #[test]
    fn tmp_reports_each_non_empty_scratch_dir_on_disk_up_agent_or_not() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let base = d.path();
        let put = |id: &str, bytes: usize| {
            let s = crate::tmpdir::dir_in(base, id).unwrap();
            std::fs::create_dir_all(&s).unwrap();
            if bytes > 0 {
                std::fs::write(s.join("x"), vec![0u8; bytes]).unwrap();
            }
        };
        // a: up, 3 MB; b: up, empty; c: no agent, left behind
        put("agent:h/s/a", 3 << 20);
        put("agent:h/s/b", 0);
        put("agent:h/s/c", 1 << 20);
        put("agent:h/other/d", 1 << 20); // another instance's session: not ours to judge
        std::fs::write(base.join("stray"), "not a session dir").unwrap();
        let mut s = State::default();
        for id in ["agent:h/s/a", "agent:h/s/b"] {
            s.agents
                .insert(id.into(), agent(AgentState::Idle, now, "/w", 0, 0));
        }
        let f = tmp_findings(&s, "h", base);
        assert_eq!(kinds(&f), [("tmp", "agent:h/s/a"), ("tmp", "agent:h/s/c")]);
        assert!(f[0].detail.starts_with("3 MB in "), "{}", f[0].detail);
        assert!(f[0].detail.ends_with("s/a"), "{}", f[0].detail);
        assert!(f[1].detail.contains("no agent up"), "{}", f[1].detail);
        assert!(!f[0].detail.contains("no agent up"), "{}", f[0].detail);
    }

    fn successful_cache_spawn(id: &str, now: DateTime<Utc>) -> crate::state::Spawn {
        crate::state::Spawn::requested(
            serde_json::from_value(serde_json::json!({
                "name": id.rsplit('/').next().unwrap(), "agent": id, "host": "h", "session": "s",
                "repo": "owner/repo", "branch": "b", "profile": "p", "brief": "x", "why": "t"
            }))
            .unwrap(),
            "x".into(),
            "p".into(),
            now,
        )
        .with_answer_for_test(
            Some(crate::event::SpawnResult {
                detail: None,
                agent: id.into(),
                ok: true,
                pane: None,
                worktree: None,
                error: None,
            }),
            Some(now),
        )
    }

    #[test]
    fn cache_reports_a_down_agents_named_cache_dirs_with_their_sizes() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        for (dir, bytes) in [
            ("dv-1-shots", 2usize << 20),
            ("dv-1.old", 1usize << 20),
            ("dv-2-book", 1usize << 20),
        ] {
            std::fs::create_dir(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("x"), vec![0u8; bytes]).unwrap();
        }
        let mut s = State::default();
        s.spawns
            .insert("a".into(), successful_cache_spawn("agent:h/s/dv-1", now));
        s.spawns
            .insert("b".into(), successful_cache_spawn("agent:h/s/dv-2", now));
        s.agents.insert(
            "agent:h/s/dv-2".into(),
            agent(AgentState::Working, now, "/w/dv-2", 0, 0),
        );

        let f = cache_findings(&s, "h", root);
        assert_eq!(
            kinds(&f),
            [("cache", "agent:h/s/dv-1"), ("cache", "agent:h/s/dv-1")],
            "only the down agent's dirs"
        );
        assert!(
            f.iter().any(|x| x.detail.starts_with("2 MB in ")
                && x.detail.ends_with("dv-1-shots; agent down")),
            "{f:#?}"
        );
        assert!(
            f.iter()
                .any(|x| x.detail.starts_with("1 MB in ")
                    && x.detail.ends_with("dv-1.old; agent down")),
            "{f:#?}"
        );
    }

    /// #455 done-when: an orphan with unpushed commits is asked about once, after 24 h.
    #[test]
    fn an_orphan_with_unpushed_commits_is_asked_about_after_a_day() {
        use crate::event::{Actor, ActorKind, Envelope, Known, WorktreeState};
        let t0 = Utc::now() - Duration::hours(30);
        let host = |body| {
            let mut e = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0;
            e
        };
        let w = tree("/w/gone", &[], 3, 0, t0).state;
        let clean = WorktreeState {
            path: "/w/clean".into(),
            unpushed: 0,
            ..w.clone()
        };
        let mine = WorktreeState {
            path: "/w/mine".into(),
            ..w.clone()
        };
        let merged = WorktreeState {
            path: "/w/merged".into(),
            in_main: true,
            ..w.clone()
        };
        let own = WorktreeState {
            path: "/w/own".into(),
            fleet_managed: false,
            ..w.clone()
        };
        let mut s = State::fold(&[
            host(Known::WorktreeState(w)),
            host(Known::WorktreeState(clean)),
            host(Known::WorktreeState(mine)),
            host(Known::WorktreeState(merged)),
            host(Known::WorktreeState(own)),
        ]);
        s.agents.insert(
            "agent:h/s/mine".into(),
            agent(AgentState::Working, t0, "/w/mine", 0, 0),
        );
        let due = |at| {
            orphan_asks(&s, "h", t0 + at)
                .into_iter()
                .map(|(k, _)| k.as_str())
                .collect::<Vec<_>>()
        };
        assert!(due(Duration::hours(23)).is_empty(), "not before a day");
        assert_eq!(due(Duration::hours(25)), ["h:/w/gone"]);
        assert!(orphan_asks(&s, "other", t0 + Duration::hours(25)).is_empty());
    }

    /// #455 part 3: the orphan clock is agentless-since: a tree unchanged for days whose worker
    /// went down an hour ago is not asked about until a day after that `agent.down`, and a
    /// change to its data does not restart the clock.
    #[test]
    fn an_orphan_is_counted_from_its_last_workers_down() {
        use crate::event::{Actor, ActorKind, AgentDown, Envelope, Known, WorktreeState};
        let t0 = Utc::now() - Duration::hours(100);
        let at = |h: i64, body| {
            let mut e = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + Duration::hours(h);
            e
        };
        let w = tree("/w/gone", &[], 3, 0, t0).state;
        let mut s = State::fold(&[at(0, Known::WorktreeState(w.clone()))]);
        let a = "agent:h/s/a";
        s.agents
            .insert(a.into(), agent(AgentState::Done, t0, "/w/gone/src", 0, 0));
        s.agents.get_mut(a).unwrap().session = "up1".into();
        let due = |s: &State, h| !orphan_asks(s, "h", t0 + Duration::hours(h)).is_empty();
        assert!(!due(&s, 90), "a worker holds it");
        s.apply(&at(
            80,
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
        ));
        assert_eq!(
            s.worktrees["h:/w/gone"].orphaned,
            Some(t0 + Duration::hours(80))
        );
        assert!(!due(&s, 100), "20 h agentless, though unchanged for 100 h");
        // New data (one more commit) keeps the clock.
        s.apply(&at(
            90,
            Known::WorktreeState(WorktreeState { unpushed: 4, ..w }),
        ));
        assert!(!due(&s, 103));
        assert!(due(&s, 105), "a day after its worker went down");
        // #477: a worker seen in the tree again restarts the clock there; leaving it without a
        // down leaves it counting from that last sight, not from the tree's old `since`.
        let b = "agent:h/s/b";
        s.agents
            .insert(b.into(), agent(AgentState::Working, t0, "/elsewhere", 0, 0));
        let usage = |cwd: &str| {
            Known::AgentUsage(crate::event::AgentUsage {
                agent: b.into(),
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some(cwd.into()),
                session: None,
            })
        };
        // First seen elsewhere: the tree is not its home.
        s.apply(&at(103, usage("/elsewhere")));
        s.apply(&at(
            104,
            Known::AgentUsage(crate::event::AgentUsage {
                agent: b.into(),
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some("/w/gone/src".into()),
                session: None,
            }),
        ));
        assert_eq!(
            s.worktrees["h:/w/gone"].orphaned,
            Some(t0 + Duration::hours(104))
        );
        assert!(!due(&s, 129), "a worker holds it");
        // It leaves without a down: the clock counts from its last sight in the tree.
        s.apply(&at(
            105,
            Known::AgentUsage(crate::event::AgentUsage {
                agent: b.into(),
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some("/w/other".into()),
                session: None,
            }),
        ));
        assert_eq!(
            s.worktrees["h:/w/gone"].orphaned,
            Some(t0 + Duration::hours(104))
        );
        assert!(!due(&s, 127), "a day from the last sight, not from since");
        assert!(due(&s, 129));
    }

    #[test]
    fn an_extra_worktree_left_by_a_down_agent_of_any_host_is_forgotten_with_its_size() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let mut s = State::default();
        // dv-1 ran on another host and ran its gates here over ssh (the cause of #361's
        // surviving `<cache>/<name>-gates`): no spawn on this host names it.
        let mut sp = successful_cache_spawn("agent:mac/s/dv-1", now);
        sp.request.host = "mac".into();
        s.spawns.insert("a".into(), sp);
        s.spawns
            .insert("b".into(), successful_cache_spawn("agent:h/s/dv-2", now));
        s.agents.insert(
            "agent:h/s/dv-2".into(),
            agent(AgentState::Working, now, "/w/dv-2", 0, 0),
        );
        for (dir, bytes) in [("co-check-dv-1", 2usize << 20), ("dv-2-check", 1 << 20)] {
            let p = d.path().join(dir);
            std::fs::create_dir(&p).unwrap();
            std::fs::write(p.join("x"), vec![0u8; bytes]).unwrap();
            let mut w = tree("/x", &[], 0, 0, now);
            w.state.path = p.to_string_lossy().into_owned();
            s.worktrees.insert(worktree_key("h", &w.state.path), w);
        }
        let f = extra_findings(&s, "h");
        let gone = d.path().join("co-check-dv-1");
        assert_eq!(
            kinds(&f),
            [("forgotten", format!("h:{}", gone.display()).as_str())],
            "only the down agent's tree: {f:#?}"
        );
        assert!(
            f[0].detail
                .starts_with("2 MB, agent:mac/s/dv-1's own worktree; agent down"),
            "{f:#?}"
        );
        assert!(extra_findings(&s, "mac").is_empty(), "another host's trees");
        // A main checkout whose name looks like one is somebody's own.
        let main = d.path().join("dv-1-main");
        std::fs::create_dir(&main).unwrap();
        let mut w = tree("/x", &[], 0, 0, now);
        w.state.path = main.to_string_lossy().into_owned();
        w.state.repo = w.state.path.clone();
        s.worktrees.insert(worktree_key("h", &w.state.path), w);
        assert_eq!(extra_findings(&s, "h").len(), 1, "not the main checkout");
        // A respawn of dv-1 in flight reuses its trees: not forgotten.
        let mut again = successful_cache_spawn("agent:mac/s/dv-1", now);
        again.request.host = "mac".into();
        again.set_result_for_test(None);
        s.spawns.insert("c".into(), again);
        assert!(extra_findings(&s, "h").is_empty(), "respawning");
    }

    #[test]
    fn a_compact_named_tmp_tree_of_a_second_clone_is_forgotten() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let mut s = State::default();
        let mut sp = successful_cache_spawn("agent:mac/s/dv-1050", now);
        sp.request.host = "mac".into();
        s.spawns.insert("a".into(), sp);
        let p = d.path().join("dv1050-check-1a2b3c4d");
        std::fs::create_dir(&p).unwrap();
        let mut w = tree("/x", &[], 0, 0, now);
        w.state.path = p.to_string_lossy().into_owned();
        w.state.repo = "/elsewhere/second-clone".into();
        s.worktrees.insert(worktree_key("h", &w.state.path), w);
        let f = extra_findings(&s, "h");
        assert_eq!(f.len(), 1, "{f:#?}");
        assert!(
            f[0].detail
                .contains("agent:mac/s/dv-1050's own worktree; agent down"),
            "{f:#?}"
        );
    }

    #[tokio::test]
    async fn cache_apply_removes_a_down_agents_dirs_and_leaves_a_live_agents() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        for dir in ["dv-1-shots", "dv-2-book"] {
            std::fs::create_dir(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("x"), vec![0u8; 1024]).unwrap();
        }
        let mut s = State::default();
        s.spawns
            .insert("a".into(), successful_cache_spawn("agent:h/s/dv-1", now));
        s.spawns
            .insert("b".into(), successful_cache_spawn("agent:h/s/dv-2", now));
        s.agents.insert(
            "agent:h/s/dv-2".into(),
            agent(AgentState::Working, now, "/w/dv-2", 0, 0),
        );

        let f = cache_apply(&s, "h", root).await;
        assert!(
            !root.join("dv-1-shots").exists(),
            "down agent's cache removed"
        );
        assert!(root.join("dv-2-book").exists(), "live agent's cache stays");
        assert!(f.iter().any(|x| x.detail.contains("; removed")), "{f:#?}");
    }

    #[tokio::test]
    async fn cache_apply_leaves_a_cache_whose_agent_is_being_respawned() {
        let now = Utc::now();
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        std::fs::create_dir(root.join("dv-3-shots")).unwrap();
        let mut s = State::default();
        s.spawns
            .insert("a".into(), successful_cache_spawn("agent:h/s/dv-3", now));
        let mut again = successful_cache_spawn("agent:h/s/dv-3", now);
        again.set_result_for_test(None);
        s.spawns.insert("b".into(), again);
        assert!(cache_findings(&s, "h", root).is_empty());
        assert!(cache_apply(&s, "h", root).await.is_empty());
        assert!(root.join("dv-3-shots").exists(), "the respawn reuses it");
    }

    fn kinds(f: &[Finding]) -> Vec<(&str, &str)> {
        f.iter().map(|f| (f.kind, f.subject.as_str())).collect()
    }

    #[test]
    fn a_failed_or_unanswered_update_is_a_finding_until_a_later_one_succeeds() {
        use crate::state::HostUpdate;
        let now = Utc::now();
        let ans = |ok: bool, error: Option<&str>| {
            let r = if ok {
                HostUpdate::Updated {
                    commit: Some("abc1234".into()),
                }
            } else {
                HostUpdate::Failed {
                    commit: None,
                    error: Some(error.unwrap_or("no").to_string()),
                }
            };
            ("mac".to_string(), r)
        };
        let up = |mins: i64,
                  host: Option<&str>,
                  results: Vec<(String, HostUpdate)>|
         -> crate::state::Update {
            crate::state::Update {
                by: "host:ops".into(),
                since: now - Duration::minutes(mins),
                host: host.map(String::from),
                results: results.into_iter().collect(),
            }
        };
        let mut s = State::default();
        s.hosts.insert(
            "mac".into(),
            crate::state::Host {
                disk_free: 50_000_000_000,
                disk_total: 100_000_000_000,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                ts: now,
                started: None,
            },
        );
        s.updates.insert(
            "a".into(),
            up(
                30,
                None,
                vec![ans(false, Some("a clone with uncommitted changes"))],
            ),
        );
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("update", "host:mac")], "{f:#?}");
        assert!(
            f[0].detail.contains("failed: a clone with uncommitted"),
            "{}",
            f[0].detail
        );
        // A later success clears it.
        s.updates
            .insert("b".into(), up(5, None, vec![ans(true, None)]));
        assert!(findings(&s, now).is_empty());
        // Never answered by a live host: a finding once old enough, not before.
        s.updates.clear();
        s.updates.insert("c".into(), up(3, Some("mac"), vec![]));
        assert!(findings(&s, now).is_empty(), "too soon");
        s.updates.insert("c".into(), up(80, Some("mac"), vec![]));
        let f = findings(&s, now);
        assert!(f[0].detail.contains("not answered"), "{f:#?}");
        // Asked of another host, or an hour old: nothing.
        s.updates.insert("c".into(), up(80, Some("other"), vec![]));
        assert!(findings(&s, now).is_empty());
        s.updates.insert("c".into(), up(150, Some("mac"), vec![]));
        assert!(findings(&s, now).is_empty());
    }

    #[test]
    fn a_young_request_does_not_hide_an_older_failure_and_a_quiet_host_is_not_blamed() {
        use crate::state::HostUpdate;
        let now = Utc::now();
        let host = |ago_min: i64| crate::state::Host {
            disk_free: 50_000_000_000,
            disk_total: 100_000_000_000,
            agents: 0,
            machine: None,
            disk: None,
            repos: Vec::new(),
            claude_untrusted: None,
            commit: None,
            behind_since: None,
            ts: now - Duration::minutes(ago_min),
            started: None,
        };
        let up = |mins: i64, results: Vec<(String, HostUpdate)>| crate::state::Update {
            by: "host:ops".into(),
            since: now - Duration::minutes(mins),
            host: None,
            results: results.into_iter().collect(),
        };
        let failed = HostUpdate::Failed {
            commit: None,
            error: Some("boom".into()),
        };
        let mut s = State::default();
        s.hosts.insert("mac".into(), host(0));
        s.updates.insert(
            "old".into(),
            up(30, vec![("mac".to_string(), failed.clone())]),
        );
        s.updates.insert("new".into(), up(2, vec![]));
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("update", "host:mac")], "{f:#?}");
        assert!(f[0].detail.contains("failed: boom"), "{}", f[0].detail);
        // A host quiet for 10 min is down, not ignoring the request.
        s.updates.insert("new".into(), up(45, vec![]));
        s.hosts.insert("mac".into(), host(10));
        s.updates.remove("old");
        assert!(findings(&s, now).is_empty(), "stale host");
        // A request newer than the host's last health: it may not have seen it yet.
        s.hosts.insert("mac".into(), host(0));
        s.updates.insert("new".into(), up(-1, vec![]));
        assert!(findings(&s, now).is_empty());
        // A success with nothing before it.
        s.updates.insert(
            "ok".into(),
            up(
                5,
                vec![(
                    "mac".to_string(),
                    HostUpdate::Updated {
                        commit: Some("abc1234".into()),
                    },
                )],
            ),
        );
        assert!(findings(&s, now).is_empty());
    }

    #[test]
    fn the_unanswered_limit_is_above_the_longest_an_update_takes_to_answer() {
        let longest = crate::update::LOCK_WAIT + crate::update::BUILD;
        assert!(UPDATE_UNANSWERED > Duration::from_std(longest).unwrap());
        assert!(UPDATE_FAILED > UPDATE_UNANSWERED);
    }

    #[test]
    fn a_failure_stays_a_finding_while_the_host_runs_the_commit_it_failed_on() {
        use crate::state::HostUpdate;
        let now = Utc::now();
        let mut s = State::default();
        let host = |commit: &str| crate::state::Host {
            disk_free: 50_000_000_000,
            disk_total: 100_000_000_000,
            agents: 0,
            machine: None,
            disk: None,
            repos: Vec::new(),
            claude_untrusted: None,
            commit: Some(commit.into()),
            behind_since: None,
            ts: now,
            started: None,
        };
        let failed = HostUpdate::Failed {
            commit: Some("aaa".into()),
            error: Some("cargo install: boom".into()),
        };
        let up = crate::state::Update {
            by: "host:ops".into(),
            since: now - Duration::hours(5),
            host: None,
            results: [("mac".to_string(), failed.clone())].into(),
        };
        s.updates.insert("a".into(), up.clone());
        s.hosts.insert("mac".into(), host("aaa"));
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            vec![("update", "host:mac")],
            "5 h on, still on aaa: {f:#?}"
        );
        // It moved on to another commit: the failure is history.
        s.hosts.insert("mac".into(), host("bbb"));
        assert!(findings(&s, now).is_empty());
        // An older host's failure names no commit: the time limit applies.
        s.hosts.insert("mac".into(), host("aaa"));
        let mut old = up;
        old.results.insert(
            "mac".to_string(),
            HostUpdate::Failed {
                commit: None,
                error: Some("cargo install: boom".into()),
            },
        );
        s.updates.insert("a".into(), old);
        assert!(findings(&s, now).is_empty());
    }

    #[test]
    fn a_later_success_clears_a_retained_failure_and_the_unanswered_limit_has_its_edges() {
        use crate::state::HostUpdate;
        let now = Utc::now();
        let mut s = State::default();
        s.hosts.insert(
            "mac".into(),
            crate::state::Host {
                disk_free: 50_000_000_000,
                disk_total: 100_000_000_000,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: Some("aaa".into()),
                behind_since: None,
                ts: now,
                started: Some(now - Duration::minutes(5)),
            },
        );
        let result = |ok: bool, commit: &str| {
            let r = if ok {
                HostUpdate::Updated {
                    commit: Some(commit.into()),
                }
            } else {
                HostUpdate::Failed {
                    commit: Some(commit.into()),
                    error: Some("no".into()),
                }
            };
            ("mac".to_string(), r)
        };
        let up = |mins: i64, results: Vec<(String, HostUpdate)>| crate::state::Update {
            by: "host:ops".into(),
            since: now - Duration::minutes(mins),
            host: None,
            results: results.into_iter().collect(),
        };
        s.updates
            .insert("old".into(), up(500, vec![result(false, "aaa")]));
        assert_eq!(findings(&s, now).len(), 1, "retained");
        s.updates
            .insert("new".into(), up(100, vec![result(true, "aaa")]));
        assert!(findings(&s, now).is_empty(), "a later success clears it");
        // Unanswered: quiet up to the limit, a finding after it. The host started after the
        // request, so the request (newer than its start) is not the "ignored" kind.
        s.updates.clear();
        s.hosts.get_mut("mac").unwrap().started = Some(now - Duration::minutes(600));
        s.updates.insert("r".into(), up(65, vec![]));
        assert!(
            findings(&s, now).is_empty(),
            "65 min: a build can still be running"
        );
        s.updates.insert("r".into(), up(80, vec![]));
        assert_eq!(findings(&s, now).len(), 1);
        // Exactly the request limit at host start: ignored; a minute less: not.
        s.hosts.get_mut("mac").unwrap().started = Some(now - Duration::minutes(64));
        s.updates.insert("r".into(), up(80, vec![]));
        assert!(findings(&s, now).is_empty(), "stale (16 min) at start");
        s.hosts.get_mut("mac").unwrap().started = Some(now - Duration::minutes(65));
        assert_eq!(
            findings(&s, now).len(),
            1,
            "15 min old at start: within the slack"
        );
        // A stale request that the host did answer still reports its result.
        s.hosts.get_mut("mac").unwrap().started = Some(now - Duration::minutes(65));
        s.updates
            .insert("r".into(), up(80, vec![result(false, "aaa")]));
        assert_eq!(findings(&s, now).len(), 1);
    }

    #[test]
    fn a_retained_failure_ends_when_its_host_has_not_reported_for_a_day() {
        use crate::state::HostUpdate;
        let now = Utc::now();
        let mut s = State::default();
        let host = |reported_ago: Duration| crate::state::Host {
            disk_free: 50_000_000_000,
            disk_total: 100_000_000_000,
            agents: 0,
            machine: None,
            disk: None,
            repos: Vec::new(),
            claude_untrusted: None,
            commit: Some("aaa".into()),
            behind_since: None,
            ts: now - reported_ago,
            started: None,
        };
        s.updates.insert(
            "a".into(),
            crate::state::Update {
                by: "host:ops".into(),
                since: now - Duration::hours(30),
                host: None,
                results: [(
                    "mac".to_string(),
                    HostUpdate::Failed {
                        commit: Some("aaa".into()),
                        error: Some("boom".into()),
                    },
                )]
                .into(),
            },
        );
        s.hosts.insert("mac".into(), host(Duration::hours(2)));
        assert_eq!(
            findings(&s, now).len(),
            1,
            "reported 2 h ago: still failing"
        );
        s.hosts.insert(
            "mac".into(),
            host(UPDATE_HOST_RECENT - Duration::minutes(1)),
        );
        assert_eq!(findings(&s, now).len(), 1, "just inside the day");
        s.hosts.insert("mac".into(), host(UPDATE_HOST_RECENT));
        assert!(findings(&s, now).is_empty(), "a day exactly: gone");
        s.hosts.insert("mac".into(), host(Duration::hours(25)));
        assert!(
            findings(&s, now).is_empty(),
            "silent for a day: gone, not failing"
        );
    }

    #[test]
    fn a_request_older_than_the_limit_when_the_host_started_was_ignored_not_unanswered() {
        let now = Utc::now();
        let mut s = State::default();
        let host = |started_min_ago: i64| crate::state::Host {
            disk_free: 50_000_000_000,
            disk_total: 100_000_000_000,
            agents: 0,
            machine: None,
            disk: None,
            repos: Vec::new(),
            claude_untrusted: None,
            commit: None,
            behind_since: None,
            ts: now,
            started: Some(now - Duration::minutes(started_min_ago)),
        };
        s.updates.insert(
            "r".into(),
            crate::state::Update {
                by: "host:ops".into(),
                since: now - Duration::minutes(90),
                host: None,
                results: Default::default(),
            },
        );
        // Started 60 min ago: the request was 30 min old then, past the limit: ignored.
        s.hosts.insert("mac".into(), host(60));
        assert!(findings(&s, now).is_empty());
        // Started 80 min ago: it was 10 min old, fresh: the host should have answered.
        s.hosts.insert("mac".into(), host(80));
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("update", "host:mac")], "{f:#?}");
    }

    #[test]
    fn each_kind_of_trouble_is_found() {
        let now = Utc::now();
        let h = |n| now - Duration::hours(n);
        let mut s = State::default();
        let mut add_tree = |w: Worktree| {
            s.worktrees.insert(worktree_key("h", &w.state.path), w);
        };
        add_tree(tree("/w/a", &["src/x.ts", "bun.lock"], 0, 0, h(2)));
        add_tree(tree("/w/b", &["src/x.ts", "bun.lock"], 0, 0, h(0)));
        add_tree(tree("/w/old", &[], 2, 1, h(5)));
        add_tree(tree("/w/clutter", &[], 0, 0, h(24 * 4)));
        add_tree(tree("/w/late", &[], 3, 0, h(2)));
        s.agents.insert(
            "agent:h/s/hung".into(),
            agent(AgentState::Working, h(1), "/w/a/src", 0, 1024),
        );
        s.agents.insert(
            "agent:h/s/busy".into(),
            agent(AgentState::Working, h(1), "/w/b", 250, 5 * 1024 * 1024),
        );
        s.agents.insert(
            "agent:h/s/idle".into(),
            agent(AgentState::Idle, h(3), "/w/late", 0, 1024),
        );
        proc_hung(&mut s, "agent:h/s/hung", 78, now);
        let f = findings(&s, now);
        let k = kinds(&f);
        assert!(k.contains(&("hung", "agent:h/s/hung")), "{f:#?}");
        assert!(
            !k.contains(&("hung", "agent:h/s/busy")),
            "its worktree just changed"
        );
        assert!(k.contains(&("heavy", "agent:h/s/busy")));
        assert!(k.contains(&("stale", "agent:h/s/idle")));
        assert!(k.contains(&("duplicate", "h:/w/a + h:/w/b")));
        let dup = f.iter().find(|f| f.kind == "duplicate").unwrap();
        assert!(!dup.detail.contains("bun.lock"), "{}", dup.detail);
        assert!(k.contains(&("forgotten", "h:/w/old")));
        assert!(k.contains(&("forgotten", "h:/w/clutter")));
        assert!(k.contains(&("unpushed", "h:/w/late")));
        // the agent-level hung and the process-level hung it needs
        assert_eq!(f.len(), 8, "{f:#?}");
    }

    #[test]
    fn an_idle_agents_unanswered_ask_is_a_finding() {
        let mut s = State::default();
        let a = "agent:h/s/a";
        s.agents.insert(
            a.into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: Utc::now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        s.waiting.insert(
            a.into(),
            crate::state::Waiting {
                id: "m".into(),
                to: "agent:h/s/lead".into(),
                kind: "BLOCKED".into(),
                text: "which way?".into(),
                since: Utc::now() - chrono::Duration::minutes(30),
                rung: true,
            },
        );
        let f = findings(&s, Utc::now());
        assert!(
            f.iter().any(|f| f.kind == "unanswered"
                && f.subject == a
                && f.detail.contains("which way?")),
            "{f:?}"
        );
    }

    #[test]
    fn orphans_and_processes_in_forgotten_worktrees() {
        use crate::event::WorktreeProcs;
        use crate::state::Procs;
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees.insert(
            worktree_key("h", "/w/old"),
            tree("/w/old", &[], 0, 0, now - Duration::days(5)),
        );
        let procs = |path: &str, orphaned| Procs {
            procs: WorktreeProcs {
                host: "h".into(),
                path: path.into(),
                procs: 2,
                rss_kb: 300 * 1024,
                cpu_pct: 1,
                names: vec!["bun".into(), "postgres".into()],
                pids: vec![41, 42],
                orphaned,
                read_at: Some(now),
            },
            ts: now,
        };
        s.worktree_procs
            .insert(worktree_key("h", "/w/old"), procs("/w/old", false));
        s.worktree_procs
            .insert(worktree_key("h", "/w/gone"), procs("/w/gone", true));
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            vec![("orphan", "h:/w/gone"), ("forgotten", "h:/w/old")]
        );
        assert!(
            f[0].detail.ends_with("observed PIDs 41 42"),
            "{}",
            f[0].detail
        );
        // Explicit proof state vetoes the legacy group proof in the kill line too:
        // a service-owned pid and a report-only stray are not advertised to `kill`.
        s.worktree_procs
            .get_mut(&worktree_key("h", "/w/gone"))
            .unwrap()
            .procs
            .pids
            .push(43);
        s.insert_test_service(crate::state::Service {
            host: "h".into(),
            pid: 41,
            unit: "example.service".into(),
            started: now,
            since: now,
        });
        s.insert_test_report_only_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 42,
            cwd: Some("/w/gone".into()),
            why: crate::scan::LIVE_WHY.into(),
            since: now,
            started: now,
        });
        s.insert_test_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 43,
            cwd: Some("/w/gone".into()),
            why: "worktree gone".into(),
            since: now,
            started: now,
        });
        let f = findings(&s, now);
        let orphan = f
            .iter()
            .find(|f| f.kind == "orphan" && f.subject == "h:/w/gone")
            .unwrap();
        assert!(
            orphan.detail.ends_with(": observed PIDs 43"),
            "{}",
            orphan.detail
        );
        let forgotten = f
            .iter()
            .find(|f| f.kind == "forgotten" && f.subject == "h:/w/old")
            .unwrap();
        assert!(
            forgotten
                .detail
                .contains("still runs 2 processes (bun, postgres), 300 MB"),
            "{}",
            forgotten.detail
        );
        assert!(
            !forgotten.detail.contains("remove it"),
            "stop what runs first: {}",
            forgotten.detail
        );
    }

    #[test]
    fn a_deleted_trees_record_holding_only_a_live_owners_pids_offers_no_kill() {
        // (#449): the host's publish filter dropped the live agent's detached job from
        // the orphaned group's pids and cleared `orphaned` — nothing in the record may
        // reach a kill line, `killable`, or `kill`'s `still_orphaned` proof.
        use crate::event::WorktreeProcs;
        use crate::state::Procs;
        let now = Utc::now();
        let mut s = State::default();
        let record = |path: &str, pids: Vec<u32>, orphaned: bool| Procs {
            procs: WorktreeProcs {
                host: "h".into(),
                path: path.into(),
                procs: pids.len() as u32,
                rss_kb: 1024,
                cpu_pct: 0,
                names: vec!["bun".into()],
                pids,
                orphaned,
                read_at: Some(now),
            },
            ts: now,
        };
        s.worktree_procs.insert(
            worktree_key("h", "/w/all-owned"),
            record("/w/all-owned", Vec::new(), false),
        );
        s.worktree_procs.insert(
            worktree_key("h", "/w/gone"),
            record("/w/gone", vec![41], true),
        );
        let f = findings(&s, now);
        assert!(
            f.iter().all(|x| x.subject != "h:/w/all-owned"),
            "no finding at all for the filtered-out group: {f:#?}"
        );
        assert_eq!(
            killable(&s, now, "h").keys().copied().collect::<Vec<_>>(),
            vec![41]
        );
    }

    #[test]
    fn a_group_pid_with_a_claim_or_scan_state_is_not_legacy_killable() {
        // The worktree group's pid list is legacy cwd-backed proof. Once the same key's
        // explicit proof state says report-only, kept or service, that state machine answer
        // wins and the legacy proof no longer permits a signal.
        use crate::event::WorktreeProcs;
        use crate::state::Procs;
        let now = Utc::now();
        let started = now - Duration::minutes(5);
        let mut s = State::default();
        s.worktree_procs.insert(
            worktree_key("h", "/w/gone"),
            Procs {
                procs: WorktreeProcs {
                    host: "h".into(),
                    path: "/w/gone".into(),
                    procs: 5,
                    rss_kb: 1024,
                    cpu_pct: 0,
                    names: vec!["server".into()],
                    pids: vec![41, 42, 43, 44, 45],
                    orphaned: true,
                    read_at: Some(now),
                },
                ts: now,
            },
        );
        s.insert_test_service(crate::state::Service {
            host: "h".into(),
            pid: 42,
            unit: "example.service".into(),
            started,
            since: now,
        });
        s.insert_test_report_only_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 43,
            cwd: Some("/w/live".into()),
            why: crate::scan::LIVE_WHY.into(),
            since: now,
            started,
        });
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 44,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: Some(now + Duration::hours(1)),
            started,
            cwd: None,
            since: now,
        });
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 45,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "finished review server".into(),
            until: Some(now - Duration::minutes(1)),
            started,
            cwd: None,
            since: now - Duration::minutes(2),
        });
        let found = killable(&s, now, "h");
        assert_eq!(
            found.keys().copied().collect::<Vec<_>>(),
            vec![41, 45],
            "only the pid with no contradicting proof state keeps legacy proof"
        );
        assert_eq!(
            found[&41].evidence_at,
            Some(now),
            "the conservative process-table read time is the legacy proof's attempt bound"
        );
        s.worktree_procs
            .get_mut(&worktree_key("h", "/w/gone"))
            .unwrap()
            .procs
            .read_at = None;
        assert!(
            killable(&s, now, "h").is_empty(),
            "legacy evidence from before read_at existed fails closed"
        );
    }

    #[test]
    fn a_cwdless_scan_proof_is_not_cwd_backed_but_a_group_proof_is() {
        let at = Utc::now();
        let orphan = crate::state::ProcProof {
            host: "h".into(),
            pid: 42,
            at,
            state: crate::proof::ProofState::Orphan(crate::proof::Orphan {
                host: "h".into(),
                pid: 42,
                cwd: None,
                why: "device gone".into(),
                since: at,
                started: at,
            }),
        };
        let scan = Killable {
            dir: None,
            scan_proof: Some(orphan),
            evidence_at: None,
        };
        assert!(proof_cwd_matches(&scan, None));
        let merged = Killable {
            dir: Some("/w/gone".into()),
            scan_proof: scan.scan_proof.clone(),
            evidence_at: Some(at),
        };
        assert!(
            proof_cwd_matches(&merged, Some("/elsewhere")),
            "the explicit proof's missing cwd, not the legacy group's directory, is its evidence"
        );
        let legacy = Killable {
            dir: Some("/w/gone".into()),
            scan_proof: None,
            evidence_at: Some(at),
        };
        assert!(proof_cwd_matches(&legacy, Some("/w/gone/server")));
        assert!(!proof_cwd_matches(&legacy, Some("/elsewhere")));
        assert!(
            !proof_cwd_matches(&legacy, None),
            "cwd-backed legacy proof cannot act where the live cwd is unreadable"
        );
    }

    fn leftover_state(agent_in_it: bool) -> (State, DateTime<Utc>) {
        use crate::event::WorktreeProcs;
        use crate::state::Procs;
        let now = Utc::now();
        let mut s = State::default();
        let key = worktree_key("h", "/w/fresh");
        let mut w = tree("/w/fresh", &[], 0, 0, now - Duration::hours(3));
        w.since = now - Duration::minutes(20);
        s.worktrees.insert(key.clone(), w);
        s.worktree_procs.insert(
            key,
            Procs {
                procs: WorktreeProcs {
                    host: "h".into(),
                    path: "/w/fresh".into(),
                    procs: 1,
                    rss_kb: 1024,
                    cpu_pct: 0,
                    names: vec!["server".into()],
                    pids: vec![77],
                    orphaned: false,
                    read_at: Some(now),
                },
                ts: now,
            },
        );
        if agent_in_it {
            s.agents.insert(
                "agent:h/s/a".into(),
                agent(AgentState::Working, now, "/w/fresh", 0, 1024),
            );
        }
        (s, now)
    }

    #[test]
    fn a_forgotten_trees_record_holding_only_a_live_owners_pids_offers_no_kill() {
        // (#449): a live agent's job can sit with its cwd in a tree no live agent
        // holds — a forgotten one. The host's publish filter drops it from the
        // group's pids before the record exists, so `killable` reads nothing for it;
        // only the genuinely unowned pid stays.
        let (mut s, now) = leftover_state(false);
        let p = s
            .worktree_procs
            .get_mut(&worktree_key("h", "/w/fresh"))
            .unwrap();
        // The record as the publish filter wrote it: pid 90 was a live agent's own
        // job and never reached the record — only the unowned 77 did.
        p.procs.pids = vec![77];
        p.procs.procs = 1;
        let k = killable(&s, now, "h");
        assert_eq!(k.keys().copied().collect::<Vec<_>>(), vec![77]);
        assert!(
            !k.contains_key(&90),
            "the live owner's pid was never published"
        );
    }

    #[test]
    fn a_clean_agentless_worktree_still_running_processes_is_found() {
        let (s, now) = leftover_state(false);
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("forgotten", "h:/w/fresh")], "{f:#?}");
        assert_eq!(
            killable(&s, now, "h")
                .get(&77)
                .and_then(|k| k.dir.as_deref()),
            Some("/w/fresh")
        );
        assert!(
            f[0].detail.contains("still runs 1 process"),
            "{}",
            f[0].detail
        );
        let (mut s, now) = leftover_state(false);
        s.worktrees.values_mut().for_each(|w| w.since = now);
        assert!(findings(&s, now).is_empty(), "inside the grace");
    }

    #[test]
    fn hosts_running_different_builds_are_a_finding() {
        let now = Utc::now();
        let mut s = State::default();
        let host = |s: &mut State, name: &str, commit: Option<&str>, age: i64| {
            let h = crate::state::Host {
                disk_free: 50_000_000_000,
                disk_total: 100_000_000_000,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: commit.map(str::to_string),
                behind_since: None,
                ts: now - Duration::minutes(age),
                started: None,
            };
            s.hosts.insert(name.into(), h);
        };
        host(&mut s, "a", Some("1111111aaaa"), 0);
        host(&mut s, "b", Some("1111111aaaa"), 1);
        host(&mut s, "gone", Some("0000000"), 60);
        assert!(
            findings(&s, now).is_empty(),
            "a long-silent host is not compared"
        );
        host(&mut s, "c", None, 0);
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            vec![("build", "a"), ("build", "b"), ("build", "c")],
            "{f:#?}"
        );
        assert_eq!(
            f[2].detail,
            "runs unknown; a 1111111, b 1111111 (agent-fleet self-update)"
        );
    }

    #[test]
    fn a_fleet_on_one_commit_behind_origin_main_is_a_finding_and_one_on_main_is_not() {
        let now = Utc::now();
        let mut s = State::default();
        let host = |s: &mut State, name: &str, behind_min: Option<i64>| {
            let h = crate::state::Host {
                disk_free: 50_000_000_000,
                disk_total: 100_000_000_000,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: Some("1111111aaaa".into()),
                behind_since: behind_min.map(|m| now - Duration::minutes(m)),
                ts: now,
                started: None,
            };
            s.hosts.insert(name.into(), h);
        };
        host(&mut s, "a", None);
        host(&mut s, "b", None);
        assert!(findings(&s, now).is_empty(), "on origin/main");
        host(&mut s, "a", Some(5));
        host(&mut s, "b", Some(4));
        assert!(findings(&s, now).is_empty(), "behind, the update has time");
        host(&mut s, "a", Some(40));
        host(&mut s, "b", Some(16));
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("build", "a"), ("build", "b")], "{f:#?}");
        assert_eq!(
            f[0].detail,
            "runs 1111111, behind origin/main for 40m (agent-fleet self-update)"
        );
    }

    #[test]
    fn a_watch_notice_initially_goes_to_a_live_agent_alone() {
        let now = Utc::now();
        let role = |level: Level, lead: Option<&str>| crate::state::Role {
            model_role: None,
            level,
            lead: lead.map(str::to_string),
            domain: None,
            by: "agent:h/s/root".into(),
            since: now,
        };
        let mut s = State::default();
        for id in ["agent:h/s/a", "agent:h/s/root"] {
            s.agents
                .insert(id.into(), agent(AgentState::Working, now, "/w/a", 0, 1));
        }
        s.roles
            .insert("agent:h/s/root".into(), role(Level::RootCoordinator, None));
        for (id, lead) in [
            ("agent:h/s/lead", Some("agent:h/s/root")),
            ("agent:h/s/a", Some("agent:h/s/lead")),
        ] {
            let level = if id.ends_with("lead") {
                Level::DomainLead
            } else {
                Level::Implementer
            };
            s.roles.insert(id.into(), role(level, lead));
        }
        let r = |s: &State, agent: Option<&str>| {
            crate::watch::notice_recipients(
                s,
                &[],
                agent,
                "ORPHAN",
                "h:30",
                now - Duration::minutes(1),
                now,
                None,
            )
        };
        assert_eq!(r(&s, Some("agent:h/s/a")), vec!["agent:h/s/a"]);
        // No declared lead and no spawn: the chain does not reach the root, so the pane is
        // outside the tree and the escalation hears at once.
        s.roles.get_mut("agent:h/s/a").unwrap().lead = None;
        assert_eq!(r(&s, Some("agent:h/s/a")), vec!["agent:h/s/root"]);
        assert_eq!(
            r(&s, None),
            vec!["agent:h/s/root"],
            "an orphan nobody claims"
        );
    }

    #[test]
    fn a_hung_process_is_a_finding_and_names_its_pids_for_kill() {
        let now = Utc::now();
        let mut s = State::default();
        s.hung.insert(
            "h:30".into(),
            crate::event::ProcessHung {
                host: "h".into(),
                pid: 30,
                pids: vec![30, 31],
                agent: Some("agent:h/s/o-1".into()),
                command: Some("bash scripts/e2e.sh".into()),
                started: Some(now - Duration::minutes(20)),
                evidence: Some("0% CPU, output not a file".into()),
                since: Some(now - Duration::minutes(4)),
                checked: Some(now - Duration::minutes(1)),
                notice: None,
            },
        );
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("hung", "h:30")], "{f:#?}");
        assert!(
            f[0].detail.contains("bash scripts/e2e.sh (pid 30")
                && f[0].detail.contains("o-1")
                && f[0].detail.contains("0% CPU")
                && f[0].detail.ends_with("observed PIDs: 30 31"),
            "{}",
            f[0].detail
        );
        let k = hung_pids(&s, "h", now);
        assert_eq!(k.keys().copied().collect::<Vec<_>>(), vec![30, 31]);
        assert_eq!(k[&31], now - Duration::minutes(4));
        assert!(hung_pids(&s, "other", now).is_empty());
        assert!(
            hung_pids(&s, "h", now + HUNG_FRESH).is_empty(),
            "a report nobody re-checked is no proof"
        );
        assert!(
            killable(&s, now, "h").is_empty(),
            "a hung report is no orphan proof"
        );
    }

    #[test]
    fn a_hog_is_a_finding_with_its_parent_chain_and_stop_status() {
        let now = Utc::now();
        let mut s = State::default();
        s.hogs.insert(
            "h:100".into(),
            crate::state::Hog {
                hog: crate::event::ProcessHog {
                    host: "h".into(),
                    pgid: 100,
                    procs: 2,
                    pids: vec![100, 101],
                    cpu_pct: Some(83),
                    chain: vec![
                        "launchd(1)".into(),
                        "bash(100)".into(),
                        "python(101)".into(),
                    ],
                    started: Some(now - Duration::minutes(30)),
                    since: Some(now - Duration::minutes(16)),
                    stopped: None,
                    stopped_at: None,
                },
                ts: now,
            },
        );
        for pid in [100, 101] {
            s.insert_test_orphan(crate::state::Orphan {
                host: "h".into(),
                pid,
                cwd: Some("/w/gone".into()),
                why: "worktree gone".into(),
                since: now,
                started: now,
            });
        }
        let f = findings(&s, now);
        let hog = f.iter().find(|f| f.kind == "hog").expect("hog finding");
        assert_eq!(hog.subject, "h:100");
        assert!(
            hog.detail.contains("83% CPU over 2 processes")
                && hog.detail.contains("launchd(1) → bash(100) → python(101)")
                && hog.detail.contains("observed PIDs: 100 101")
                && !hog.detail.contains("agent-fleet kill"),
            "{}",
            hog.detail
        );

        s.hogs.get_mut("h:100").unwrap().hog.procs = 3;
        let f = findings(&s, now);
        let hog = f.iter().find(|f| f.kind == "hog").expect("hog finding");
        assert!(
            !hog.detail.contains("agent-fleet kill"),
            "a truncated member list cannot be a kill command: {}",
            hog.detail
        );
        s.hogs.get_mut("h:100").unwrap().hog.procs = 2;

        s.make_test_orphan_report_only("h", 101);
        s.test_orphan_mut("h", 101).unwrap().why = crate::scan::LIVE_WHY.into();
        let f = findings(&s, now);
        let hog = f.iter().find(|f| f.kind == "hog").expect("hog finding");
        assert!(
            !hog.detail.contains("agent-fleet kill")
                && hog.detail.contains("no orphan proof: report only"),
            "a stray in a live worktree is no kill proof: {}",
            hog.detail
        );
        s.test_orphan_mut("h", 101).unwrap().why = "worktree gone".into();

        s.hogs.get_mut("h:100").unwrap().hog.cpu_pct = None;
        s.hogs.get_mut("h:100").unwrap().hog.stopped = Some("TERM 100, 101".into());
        s.hogs.get_mut("h:100").unwrap().hog.stopped_at = Some(now - Duration::minutes(5));
        let f = findings(&s, now);
        let hog = f
            .iter()
            .find(|f| f.kind == "hog")
            .expect("stopped hog finding");
        assert!(
            hog.detail.contains("stopped: TERM 100, 101"),
            "{}",
            hog.detail
        );

        s.hogs.get_mut("h:100").unwrap().hog.stopped_at = Some(now - Duration::hours(2));
        assert!(
            findings(&s, now).iter().all(|f| f.kind != "hog"),
            "a stopped hog is history, not a current finding"
        );
    }

    #[test]
    fn a_kept_process_is_shown_with_its_reason_and_no_kill_hint() {
        let mut s = State::default();
        let now = Utc::now();
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 55,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "serving the review build".into(),
            until: Some(now + Duration::hours(2)),
            started: now - Duration::minutes(5),
            cwd: None,
            since: now - Duration::minutes(5),
        });
        let f = findings(&s, now);
        let kept = f.iter().find(|f| f.kind == "kept").expect("kept finding");
        assert_eq!(kept.subject, "h:55");
        assert!(
            kept.detail.contains("agent:h/s/a")
                && kept.detail.contains("serving the review build")
                && !kept.detail.contains("agent-fleet kill"),
            "{}",
            kept.detail
        );
        // a keep written by the reportee's lead says so
        s.test_keep_mut("h", 55).unwrap().by = "agent:h/s/lead".into();
        let f = findings(&s, now);
        let kept = f.iter().find(|f| f.kind == "kept").unwrap();
        assert!(kept.detail.contains("agent:h/s/lead"), "{}", kept.detail);
        // an expired keep is no finding
        s.test_keep_mut("h", 55).unwrap().until = Some(now - Duration::minutes(1));
        assert!(findings(&s, now).iter().all(|f| f.kind != "kept"));
        // kept pids are never killable proof
        assert!(killable(&s, now, "h").is_empty());
        // a keep with no `until` holds while its owner is up
        s.test_keep_mut("h", 55).unwrap().until = None;
        assert!(findings(&s, now).iter().all(|f| f.kind != "kept"));
        s.agents.insert(
            "agent:h/s/a".into(),
            agent(AgentState::Idle, now - Duration::minutes(10), "/w", 0, 0),
        );
        assert!(findings(&s, now).iter().any(|f| f.kind == "kept"));
        // A scan proof of the same attempt cannot sit beside the keep: the proof state
        // machine makes that overlap impossible (the reducer tests cover the race).
    }

    #[test]
    fn a_process_under_a_live_keep_is_never_an_orphan_nor_killable() {
        // #435: the gate's demo backend — `make` reparented to init in the repo's main
        // checkout and its `bun run` child below it — is covered while the keep lives.
        let mut s = State::default();
        let now = Utc::now();
        let t0 = now - Duration::minutes(30);
        s.agents.insert(
            "agent:h/s/gate".into(),
            agent(AgentState::Working, t0, "/repo", 0, 0),
        );
        // proofs folded before the keep covered them: the kept pid itself, a descendant
        // inside its declared cwd tree, a stray that started before it, and one started
        // after it but not under the kept pid
        for (pid, cwd, started) in [
            (60, "/repo", t0),
            (61, "/repo/backend", t0 + Duration::minutes(1)),
            (70, "/repo/tmp", t0 - Duration::minutes(1)),
            (71, "/repo/also", t0 + Duration::minutes(2)),
        ] {
            s.insert_test_orphan(crate::state::Orphan {
                host: "h".into(),
                pid,
                cwd: Some(cwd.into()),
                why: "group leader dead".into(),
                since: now,
                started,
            });
        }
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 60,
            agent: "agent:h/s/gate".into(),
            by: "agent:h/s/gate".into(),
            why: "release-gate demo backend".into(),
            until: None,
            started: t0,
            cwd: Some("/repo".into()),
            since: t0,
        });
        // doctor has no process table: only the kept pid's own record is answered here —
        // every stray inside the tree, before or after the keep, keeps proving until the
        // host's scan (real parentage) clears a covered descendant's record
        let f = findings(&s, now);
        let orphans = f
            .iter()
            .filter(|f| f.kind == "orphan")
            .map(|f| f.subject.as_str())
            .collect::<Vec<_>>();
        assert_eq!(orphans, ["h:61", "h:70", "h:71"], "{f:?}");
        assert_eq!(
            killable(&s, now, "h").keys().copied().collect::<Vec<_>>(),
            vec![61, 70, 71]
        );
        assert!(crate::ui::ps(&s, now, &Default::default()).contains("KEPT"));
        // the host's scan spares what the keep truly covers and clears the covered
        // descendant's record; the kept pid itself was never both keep and orphan
        s.remove_test_proof("h", 61);
        let f = findings(&s, now);
        let orphans = f
            .iter()
            .filter(|f| f.kind == "orphan")
            .map(|f| f.subject.as_str())
            .collect::<Vec<_>>();
        assert_eq!(orphans, ["h:70", "h:71"], "{f:?}");
        assert_eq!(
            killable(&s, now, "h").keys().copied().collect::<Vec<_>>(),
            vec![70, 71]
        );
        // a transient owner down inside the grace still covers: a restart or a reboot
        // gap proves nothing
        s.agents.remove("agent:h/s/gate");
        s.agents.insert_away(
            "agent:h/s/gate".into(),
            now - crate::state::KEEP_DOWN_GRACE / 2,
        );
        assert!(crate::ui::ps(&s, now, &Default::default()).contains("KEPT"));
        // past the grace the keep lapses: ORPHAN returns with the kill lines, and `ps`
        // drops the KEPT line
        s.agents.insert_away(
            "agent:h/s/gate".into(),
            now - crate::state::KEEP_DOWN_GRACE - Duration::minutes(1),
        );
        for (pid, cwd, started) in [
            (60, "/repo", t0),
            (61, "/repo/backend", t0 + Duration::minutes(1)),
        ] {
            s.insert_test_orphan(crate::state::Orphan {
                host: "h".into(),
                pid,
                cwd: Some(cwd.into()),
                why: "group leader dead".into(),
                since: now,
                started,
            });
        }
        let f = findings(&s, now);
        let orphans = f
            .iter()
            .filter(|f| f.kind == "orphan")
            .map(|f| f.subject.as_str())
            .collect::<Vec<_>>();
        assert_eq!(orphans, ["h:60", "h:61", "h:70", "h:71"], "{f:?}");
        assert_eq!(
            killable(&s, now, "h").keys().copied().collect::<Vec<_>>(),
            vec![60, 61, 70, 71]
        );
        assert!(!crate::ui::ps(&s, now, &Default::default()).contains("KEPT"));
    }

    #[test]
    fn a_live_agents_marked_orphan_reads_as_a_fleet_bug_not_a_kill() {
        // #449's tripwire: a killable orphan finding for a pid whose environment names a
        // live agent means attribution broke — the line says "fleet bug", never a kill.
        let mut s = State::default();
        let now = Utc::now();
        s.agents.insert(
            "agent:h/s/r-1".into(),
            agent(AgentState::Working, now - Duration::minutes(30), "/w", 0, 0),
        );
        s.insert_test_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 42,
            cwd: Some("/tmp".into()),
            why: "worktree gone".into(),
            since: now,
            started: now - Duration::minutes(5),
        });
        let env = |pid: u32| {
            (pid == 42).then_some(crate::scan::Marks {
                agent: Some("agent:h/s/r-1".into()),
                pane: None,
            })
        };
        let mut f = findings(&s, now);
        assert!(f.iter().any(|x| x.kind == "orphan" && x.subject == "h:42"));
        self_check_in(&s, "h", &mut f, &crate::scan::Procs::default(), &env);
        let bug = f.iter().find(|x| x.subject == "h:42").unwrap();
        assert_eq!(bug.kind, "bug");
        assert!(
            bug.detail.contains("fleet bug") && !bug.detail.contains("agent-fleet kill"),
            "{bug:?}"
        );
        // The marker may sit on an ancestor: a child whose own env is unreadable still
        // attributes through its marked parent.
        let mut procs = crate::scan::Procs::default();
        procs.0.insert(
            50,
            crate::scan::Proc {
                ppid: 1,
                cpu_ms: 0,
                rss_kb: 0,
                name: "p".into(),
                cwd: None,
                deleted: false,
                args: None,
                started: None,
                pgid: Some(50),
                sid: None,
                zombie: false,
                service: None,
            },
        );
        procs.0.insert(
            44,
            crate::scan::Proc {
                ppid: 50,
                ..procs.0[&50].clone()
            },
        );
        let env2 = |pid: u32| {
            (pid == 50).then_some(crate::scan::Marks {
                agent: Some("agent:h/s/r-1".into()),
                pane: None,
            })
        };
        let mut f = vec![finding(
            "orphan",
            "h:44",
            "reparented 44, worktree gone — kill: agent-fleet kill 44".into(),
        )];
        self_check_in(&s, "h", &mut f, &procs, &env2);
        assert_eq!(f[0].kind, "bug", "{f:?}");
        // A stray in the live agent's own tree is expected, not a bug; another host's
        // orphan keeps its finding — its environment is not here to read.
        let mut f = vec![
            finding(
                "orphan",
                "h:43",
                "reparented 43, stray in a live worktree".into(),
            ),
            finding(
                "orphan",
                "other:42",
                "reparented 42, worktree gone — kill: agent-fleet kill 42".into(),
            ),
        ];
        s.insert_test_report_only_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 43,
            cwd: Some("/w".into()),
            why: crate::scan::LIVE_WHY.into(),
            since: now,
            started: now - Duration::minutes(5),
        });
        s.insert_test_orphan(crate::state::Orphan {
            host: "other".into(),
            pid: 42,
            cwd: None,
            why: "worktree gone".into(),
            since: now,
            started: now,
        });
        self_check_in(&s, "h", &mut f, &crate::scan::Procs::default(), &env);
        assert!(f.iter().all(|x| x.kind == "orphan"), "{f:?}");
    }

    #[test]
    fn a_service_owned_process_is_a_kept_finding_naming_its_unit() {
        let mut s = State::default();
        let now = Utc::now();
        s.insert_test_service(crate::state::Service {
            host: "h".into(),
            pid: 100,
            unit: "x.service".into(),
            started: now - Duration::minutes(5),
            since: now - Duration::minutes(5),
        });
        let f = findings(&s, now);
        let kept = f.iter().find(|f| f.kind == "kept").expect("kept finding");
        assert_eq!(kept.subject, "h:100");
        assert_eq!(kept.detail, "kept 100, service x.service");
        assert!(!kept.detail.contains("agent-fleet kill"));
        // a service pid is never killable proof
        assert!(killable(&s, now, "h").is_empty());
        // A scan proof cannot sit beside the service claim: one proof state names the
        // process attempt.
    }

    #[test]
    fn an_occupied_worktree_running_processes_is_not_found() {
        let (s, now) = leftover_state(true);
        assert!(findings(&s, now).is_empty());
        assert!(killable(&s, now, "h").is_empty());
    }

    #[test]
    fn only_a_fleet_made_worktree_is_forgotten() {
        // A main checkout, or a linked worktree outside Fleet's directory (a scratchpad): the
        // host reports neither as Fleet's, dirty or clean, with processes or without.
        for main in [true, false] {
            for dirty in [2, 0] {
                let (mut s, now) = leftover_state(false);
                let w = s.worktrees.values_mut().next().unwrap();
                if main {
                    w.state.repo = w.state.path.clone();
                }
                w.state.fleet_managed = false;
                w.state.dirty = dirty;
                w.state.last_commit = now - Duration::days(5);
                w.since = now - Duration::hours(2);
                let f = findings(&s, now);
                assert!(f.is_empty(), "main {main}, dirty {dirty}: {f:#?}");
                assert!(killable(&s, now, "h").is_empty());
            }
        }
    }

    #[test]
    fn a_worktree_dirty_only_by_submodule_pointers_says_so() {
        let now = Utc::now();
        let mut s = State::default();
        let mut w = tree("/w/sub", &[], 0, 1, now - Duration::hours(2));
        w.state.dirty_submodules = 1;
        s.worktrees.insert(worktree_key("h", "/w/sub"), w);
        let mut w = tree("/w/mix", &[], 0, 3, now - Duration::hours(2));
        w.state.dirty_submodules = 1;
        s.worktrees.insert(worktree_key("h", "/w/mix"), w);
        let f = findings(&s, now);
        let detail = |p: &str| &f.iter().find(|f| f.subject == p).unwrap().detail;
        assert!(
            detail("h:/w/sub").contains("1 dirty files (only submodule pointers moved)"),
            "{f:#?}"
        );
        assert!(
            detail("h:/w/mix").contains("3 dirty files (1 of them submodule pointers)"),
            "{f:#?}"
        );
    }

    #[test]
    fn a_clean_agentless_worktree_without_processes_is_unchanged() {
        let (mut s, now) = leftover_state(false);
        s.worktree_procs.clear();
        assert!(findings(&s, now).is_empty());
    }

    #[test]
    fn two_agents_in_one_worktree_is_duplicate_work() {
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", "/w/a"), tree("/w/a", &[], 0, 0, now));
        for name in ["agent:h/s/x", "agent:h/s/y"] {
            s.agents
                .insert(name.into(), agent(AgentState::Working, now, "/w/a", 50, 1));
        }
        assert_eq!(kinds(&findings(&s, now)), vec![("duplicate", "h:/w/a")]);
    }

    /// #569: a READY reviewer works in its author's tree on purpose; the pair is no duplicate.
    #[test]
    fn an_author_and_its_borrowing_reviewer_in_one_worktree_are_not_duplicate_work() {
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", "/w/a"), tree("/w/a", &[], 0, 0, now));
        for name in ["agent:h/s/x", "agent:h/s/s-rv12-01234567"] {
            s.agents
                .insert(name.into(), agent(AgentState::Working, now, "/w/a", 50, 1));
        }
        let req: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv12-01234567", "agent": "agent:h/s/s-rv12-01234567", "host": "h",
            "session": "s", "repo": "o/r", "branch": "x", "profile": "sonnet", "brief": "",
            "worktree": "/w/a",
            "why": "agent:h/s/x READY o/r#12 at 01234567; profile devin has review = \"sonnet\""
        }))
        .unwrap();
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(req, "host:h".into(), "r".into(), now),
        );
        assert!(
            kinds(&findings(&s, now)).is_empty(),
            "{:?}",
            kinds(&findings(&s, now))
        );
    }

    #[test]
    fn an_agent_measured_only_by_its_cwd_is_placed_and_never_hung() {
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees.insert(
            worktree_key("h", "/w/a"),
            tree("/w/a", &[], 0, 0, now - Duration::hours(2)),
        );
        let mut a = agent(AgentState::Working, now - Duration::hours(1), "/w/a", 0, 0);
        let u = a.usage.as_mut().unwrap();
        (u.rss_kb, u.cpu_pct, u.procs) = (None, None, None);
        s.agents.insert("agent:h/s/mac".into(), a.clone());
        assert_eq!(worktree_of(&s, &a).map(|(k, _)| k.as_str()), Some("h:/w/a"));
        assert!(findings(&s, now).is_empty(), "no CPU reading is not 0% CPU");
    }

    /// The host's watch proved a process of `agent` hung, just now.
    fn proc_hung(s: &mut State, agent: &str, pid: u32, now: DateTime<Utc>) {
        s.hung.insert(
            format!("h:{pid}"),
            crate::event::ProcessHung {
                host: "h".into(),
                pid,
                pids: vec![],
                agent: Some(agent.into()),
                command: None,
                started: None,
                evidence: None,
                since: None,
                checked: Some(now),
                notice: None,
            },
        );
    }

    #[test]
    fn an_agent_at_zero_cpu_without_a_hung_process_is_not_hung() {
        // 24 processes at 0% CPU for 38 min: a check tree waiting under load (s-c844, 18 Nov).
        let now = Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/queued".into(),
            agent(
                AgentState::Working,
                now - Duration::hours(1),
                "/w/a",
                0,
                1024,
            ),
        );
        assert!(findings(&s, now).iter().all(|f| f.kind != "hung"));
    }

    #[test]
    fn a_macos_sampled_agent_can_be_hung() {
        // On macOS the numbers now come from `ps`, so the low-CPU read is real.
        let now = Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/mac".into(),
            agent(
                AgentState::Working,
                now - Duration::hours(1),
                "/w/a",
                0,
                1024,
            ),
        );
        proc_hung(&mut s, "agent:h/s/mac", 77, now);
        let f = findings(&s, now);
        let k = kinds(&f);
        assert!(k.contains(&("hung", "agent:h/s/mac")), "{k:?}");
    }

    #[test]
    fn an_agent_at_zero_cpu_is_hung_only_when_proven_or_for_three_times_as_long() {
        let now = Utc::now();
        let at = |since: Duration, proven: bool| {
            let mut s = State::default();
            s.agents.insert(
                "agent:h/s/q".into(),
                agent(AgentState::Working, now - since, "/w/a", 0, 1024),
            );
            if proven {
                proc_hung(&mut s, "agent:h/s/q", 77, now);
            }
            kinds(&findings(&s, now)).contains(&("hung", "agent:h/s/q"))
        };
        assert!(
            !at(Duration::minutes(40), false),
            "s-c844: 40 min queued, unproven"
        );
        assert!(at(Duration::minutes(40), true), "proven hung at 40 min");
        assert!(
            at(Duration::minutes(100), false),
            "100 min of nothing is hung"
        );
        assert!(
            !at(Duration::minutes(20), true),
            "proven but not yet long enough"
        );
    }

    #[test]
    fn a_stuck_finding_says_who_was_told() {
        use crate::state::Role;
        let now = Utc::now();
        let mut s = State::default();
        let role = |level: Level, lead: Option<&str>| Role {
            model_role: None,
            level,
            lead: lead.map(str::to_string),
            domain: None,
            by: "agent:h/s/root".into(),
            since: now,
        };
        let mut a = agent(AgentState::Idle, now - Duration::minutes(20), "/w/a", 0, 1);
        a.worked = Some(now - Duration::minutes(40));
        s.agents.insert("agent:h/s/a".into(), a);
        let detail = |s: &State| {
            findings(s, now)
                .into_iter()
                .find(|f| f.kind == "stalled" && f.subject == "agent:h/s/a")
                .map(|f| f.detail)
        };
        assert_eq!(
            detail(&s).as_deref(),
            Some("idle for 20m since it worked; nobody to tell")
        );
        s.roles.insert(
            "agent:h/s/a".into(),
            role(Level::Implementer, Some("agent:h/s/lead")),
        );
        assert_eq!(
            detail(&s).as_deref(),
            Some("idle for 20m since it worked; agent:h/s/lead told"),
            "the lead wins over any root"
        );
        // No lead: an up root-coordinator is told; it is never the agent itself.
        s.roles.get_mut("agent:h/s/a").unwrap().lead = None;
        let mut root = agent(AgentState::Idle, now - Duration::minutes(20), "/w/b", 0, 1);
        root.worked = Some(now - Duration::minutes(40));
        s.agents.insert("agent:h/s/root".into(), root);
        s.roles
            .insert("agent:h/s/root".into(), role(Level::RootCoordinator, None));
        assert_eq!(
            detail(&s).as_deref(),
            Some("idle for 20m since it worked; agent:h/s/root told")
        );
        let f = findings(&s, now);
        let r = f.iter().find(|f| f.subject == "agent:h/s/root").unwrap();
        assert_eq!(r.detail, "idle for 20m since it worked; nobody to tell");
    }

    #[test]
    fn a_parked_agent_is_stale_never_stalled() {
        let now = Utc::now();
        // Reached `done` and idle since: parked awaiting work — `stale` names it, `stalled` does not.
        let mut a = agent(AgentState::Idle, now - Duration::minutes(20), "/w/a", 0, 1);
        a.worked = Some(now - Duration::minutes(40));
        a.finished = Some(now - Duration::minutes(25));
        assert_eq!(stalled(&a, now, STALLED), None);
        // Working again after the finish re-arms the stall: a long idle then is one.
        a.worked = Some(now - Duration::minutes(15));
        assert!(stalled(&a, now, STALLED).is_some());
    }

    #[test]
    fn a_capacity_rule_counts_worktrees_and_a_long_wait_is_queued() {
        use crate::event::ResourceLimit;
        use crate::state::Resource;
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", "/w/a"), tree("/w/a", &[], 0, 0, now));
        let at = |pid, cwd: &str, mins| Hold {
            pid,
            cwd: Some(cwd.into()),
            scope: None,
            since: now - Duration::minutes(mins),
        };
        let mut put = |name: &str, holder: Option<Hold>, waiting: Vec<Hold>| {
            s.resources.insert(
                worktree_key("h", name),
                Resource {
                    host: "h".into(),
                    resource: name.into(),
                    holder,
                    waiting,
                },
            );
        };
        put("sim", Some(at(1, "/w/a", 30)), vec![at(3, "/w/b", 12)]);
        put("build.1", Some(at(2, "/w/a/src/mobile", 5)), vec![]);
        let rule = |max, until| ResourceLimit {
            host: "h".into(),
            name: "native".into(),
            resources: vec!["sim".into(), "build.1".into()],
            max,
            until,
        };
        s.limits.insert("h:native".into(), rule(1, None));
        assert_eq!(
            kinds(&findings(&s, now)),
            vec![("queued", "h:sim")],
            "one worktree holding both is one holder"
        );
        s.resources.get_mut("h:build.1").unwrap().holder = Some(at(2, "/w/c", 5));
        assert_eq!(
            kinds(&findings(&s, now)),
            vec![("breach", "h:native"), ("queued", "h:sim")]
        );
        s.limits
            .insert("h:native".into(), rule(1, Some(now - Duration::minutes(1))));
        assert_eq!(
            kinds(&findings(&s, now)),
            vec![("queued", "h:sim")],
            "expired"
        );
    }

    #[test]
    fn a_role_finding_when_the_lead_is_down() {
        use crate::state::Role;
        let now = Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/worker".into(),
            agent(AgentState::Working, now, "/w/a", 50, 1),
        );
        s.roles.insert(
            "agent:h/s/worker".into(),
            Role {
                model_role: None,
                level: Level::Implementer,
                lead: Some("agent:h/s/lead".into()),
                domain: None,
                by: "agent:h/s/lead".into(),
                since: now,
            },
        );
        // A role for an agent that is not up is no finding on its own.
        s.roles.insert(
            "agent:h/s/ghost".into(),
            Role {
                model_role: None,
                level: Level::Implementer,
                lead: Some("agent:h/s/lead".into()),
                domain: None,
                by: "agent:h/s/lead".into(),
                since: now,
            },
        );
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("role", "agent:h/s/worker")]);
        assert_eq!(f[0].detail, "its lead agent:h/s/lead is down");
    }

    #[test]
    fn a_role_finding_when_the_lead_is_not_above() {
        use crate::state::Role;
        let now = Utc::now();
        let mut s = State::default();
        for id in ["agent:h/s/worker", "agent:h/s/lead"] {
            s.agents
                .insert(id.into(), agent(AgentState::Working, now, "/w/a", 50, 1));
        }
        let role = |lead: Option<&str>| Role {
            model_role: None,
            level: Level::DomainLead,
            lead: lead.map(str::to_string),
            domain: None,
            by: "agent:h/s/root".into(),
            since: now,
        };
        s.roles
            .insert("agent:h/s/worker".into(), role(Some("agent:h/s/lead")));
        s.roles.insert("agent:h/s/lead".into(), role(None));
        let f = findings(&s, now);
        assert_eq!(kinds(&f), vec![("role", "agent:h/s/worker")]);
        assert_eq!(
            f[0].detail,
            "reports to agent:h/s/lead, a domain-lead, but is a domain-lead"
        );
    }

    #[test]
    fn a_role_finding_for_each_extra_root_coordinator() {
        use crate::state::Role;
        let now = Utc::now();
        let mut s = State::default();
        for id in ["agent:h/s/root-a", "agent:h/s/root-b", "agent:h/s/root-c"] {
            s.agents
                .insert(id.into(), agent(AgentState::Working, now, "/w/a", 50, 1));
            s.roles.insert(
                id.into(),
                Role {
                    model_role: None,
                    level: Level::RootCoordinator,
                    lead: None,
                    domain: None,
                    by: "agent:h/s/root-a".into(),
                    since: now,
                },
            );
        }
        let f = findings(&s, now);
        let subjects: Vec<&str> = f.iter().map(|f| f.subject.as_str()).collect();
        assert_eq!(subjects, ["agent:h/s/root-b", "agent:h/s/root-c"]);
        assert!(f[0].detail.contains("3 root coordinators are up"));
    }

    #[test]
    fn a_pane_agent_with_no_spawn_record_is_unmanaged_with_its_worktree() {
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Working,
                since: Utc::now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        s.first_cwd.insert("agent:h/s/a".into(), "/w/x".into());
        assert!(
            findings(&s, Utc::now())
                .iter()
                .all(|f| f.kind != "unmanaged")
        );
        s.idle.entry("agent:h/s/a".into()).or_default().unmanaged = Some(Utc::now());
        let f = findings(&s, Utc::now());
        let u = f.iter().find(|f| f.kind == "unmanaged").unwrap();
        assert_eq!(u.subject, "agent:h/s/a");
        assert!(u.detail.contains("/w/x"), "{}", u.detail);
    }

    #[test]
    fn an_unmanaged_agent_is_a_finding() {
        let now = Utc::now();
        let mut s = State::default();
        s.unmanaged.insert(
            "h:77".into(),
            crate::state::Unmanaged {
                host: "h".into(),
                pid: 77,
                program: "devin".into(),
                cwd: Some("/w/x".into()),
                since: now - Duration::minutes(10),
            },
        );
        let f = findings(&s, now);
        let u = f.iter().find(|f| f.kind == "unmanaged").unwrap();
        assert_eq!(u.subject, "h:pid 77");
        assert!(u.detail.contains("devin") && u.detail.contains("/w/x"));
    }

    #[test]
    fn a_quota_finding_when_exhausted_or_nearly_full() {
        use crate::event::QuotaWindow;
        use crate::state::Quota;
        let now = Utc::now();
        let mut s = State::default();
        let quota = |exhausted, windows: Vec<(&str, f64, Option<DateTime<Utc>>)>| Quota {
            windows: windows
                .into_iter()
                .map(|(name, used_pct, resets_at)| QuotaWindow {
                    name: name.into(),
                    used_pct,
                    resets_at,
                })
                .collect(),
            plan: None,
            exhausted,
            read_at: now,
            ts: now,
            exhausted_since: exhausted.then_some(now),
        };
        s.quotas.insert(
            "h:claude".into(),
            quota(false, vec![("5h", 95.0, Some(now + Duration::hours(1)))]),
        );
        s.quotas
            .insert("h:codex".into(), quota(true, vec![("5h", 100.0, None)]));
        // Nearly full but already reset: no finding.
        s.quotas.insert(
            "h2:claude".into(),
            quota(false, vec![("5h", 99.0, Some(now - Duration::minutes(1)))]),
        );
        // Nearly full with no reset known: no finding.
        s.quotas
            .insert("h3:claude".into(), quota(false, vec![("day", 99.0, None)]));
        // Room to run: no finding.
        s.quotas.insert(
            "h:devin".into(),
            quota(false, vec![("week", 50.0, Some(now + Duration::days(3)))]),
        );
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            vec![("quota", "h:claude"), ("quota", "h:codex")],
            "{f:#?}"
        );
        assert!(f[0].detail.contains("5h 95% used until"), "{}", f[0].detail);
        assert!(f[1].detail.contains("out of quota"), "{}", f[1].detail);
    }

    #[test]
    fn a_quiet_fleet_has_no_findings() {
        let now = Utc::now();
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", "/w/a"), tree("/w/a", &["f"], 1, 0, now));
        s.agents.insert(
            "agent:h/s/x".into(),
            agent(AgentState::Working, now, "/w/a", 80, 1),
        );
        assert!(findings(&s, now).is_empty());
    }

    #[test]
    fn a_held_task_and_a_resource_wait_are_neither_stalled_nor_hung() {
        let now = Utc::now();
        let h = |n| now - Duration::hours(n);
        let mut s = State::default();
        s.worktrees
            .insert(worktree_key("h", "/w/a"), tree("/w/a", &[], 0, 0, h(1)));
        let mut a = agent(AgentState::Idle, h(1), "/w/a", 0, 1024);
        a.worked = Some(h(1));
        s.agents.insert("agent:h/s/held".into(), a);
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test(
                "p",
                "t",
                crate::event::TaskState::Working,
                Some("agent:h/s/held".into()),
                h(1),
            ),
        );
        s.blockers.insert(
            "b1".into(),
            crate::state::Blocker {
                task: Some("task:p/1".into()),
                what: "waits for the perf run".into(),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
                by: "agent:h/s/x".into(),
                since: h(1),
            },
        );
        assert_eq!(
            held(&s, "agent:h/s/held").as_deref(),
            Some("held: waits for the perf run")
        );
        let f = findings(&s, now);
        assert!(
            f.iter()
                .any(|x| x.kind == "held" && x.subject == "agent:h/s/held"),
            "{f:#?}"
        );
        assert!(
            !f.iter()
                .any(|x| x.kind == "stalled" && x.subject == "agent:h/s/held")
        );
        // a working agent 1st in the sim queue behind a "~21m" e2e is a legitimate wait
        s.agents.insert(
            "agent:h/s/q".into(),
            agent(AgentState::Working, h(1), "/w/a", 0, 1024),
        );
        s.resources.insert(
            "h:sim".into(),
            crate::state::Resource {
                host: "h".into(),
                resource: "sim".into(),
                holder: Some(Hold {
                    pid: 1,
                    cwd: Some("/w/other".into()),
                    scope: Some("e2e, ~21m".into()),
                    since: h(1),
                }),
                waiting: vec![Hold {
                    pid: 2,
                    cwd: Some("/w/a/x".into()),
                    scope: None,
                    since: now - Duration::minutes(10),
                }],
            },
        );
        let q = s.agents.get("agent:h/s/q").unwrap();
        let (detail, _, eta) = resource_wait(&s, q).unwrap();
        assert!(
            detail.contains("waiting for sim behind e2e, ~21m") || detail.contains("~21m"),
            "{detail}"
        );
        assert_eq!(eta, Some(Duration::minutes(21)));
        assert!(
            hung(&s, "q", q, now).is_none(),
            "a queued agent is not hung"
        );
        let f = findings(&s, now);
        assert!(
            !f.iter()
                .any(|x| x.kind == "stalled" && x.subject == "agent:h/s/q")
        );
    }

    #[test]
    fn a_refusal_of_a_gone_pid_is_no_finding() {
        let now = Utc::now();
        let mut s = State::default();
        for (pid, reason) in [
            (7, format!("pid 7: {}", crate::kill::GONE)),
            (8, "pid 8 (node) is not yours".to_string()),
        ] {
            s.refused_kills.push(crate::state::RefusedKill {
                by: "agent:h/s/a".into(),
                host: "h".into(),
                pid,
                name: "node".into(),
                reason,
                ts: now,
            });
        }
        let f = findings(&s, now);
        assert_eq!(f.len(), 1, "{f:#?}");
        assert!(
            f[0].kind == "refused" && f[0].detail.contains("pid 8"),
            "{f:#?}"
        );
    }

    #[test]
    fn a_refused_pane_write_is_a_finding_for_an_hour() {
        let now = Utc::now();
        let mut s = State::default();
        for (pane, ts) in [("wA:p1", now), ("wB:p1", now - REFUSED)] {
            s.refused_panes.push(crate::state::RefusedPane {
                by: "agent:h/s/coordinator".into(),
                host: "h".into(),
                pane: pane.into(),
                agent: "dv".into(),
                command: format!("opencode prompt {pane} hi"),
                ts,
            });
        }
        let f = findings(&s, now);
        assert_eq!(f.len(), 1, "{f:#?}");
        assert_eq!(f[0].kind, "refused");
        assert_eq!(f[0].subject, "agent:h/s/coordinator");
        assert!(f[0].detail.contains("dv's pane wA:p1"), "{f:#?}");
        assert!(f[0].detail.contains("agent-fleet tell"), "{f:#?}");
    }

    #[test]
    fn a_failed_spawn_clears_once_the_agent_works_or_a_later_spawn_succeeds() {
        let now = Utc::now();
        let id = "agent:h/s/a";
        let spawn = |ok, since: DateTime<Utc>| {
            crate::state::Spawn::requested(
                serde_json::from_value(serde_json::json!({
                    "name": "a", "agent": id, "host": "h", "session": "s", "repo": "r",
                    "branch": "b", "profile": "p", "brief": "x", "why": "t"
                }))
                .unwrap(),
                "x".into(),
                "p".into(),
                since,
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    detail: None,
                    agent: id.into(),
                    ok,
                    pane: None,
                    worktree: None,
                    error: (!ok).then(|| "no pane".into()),
                }),
                Some(since),
            )
        };
        let failed = now - Duration::minutes(10);
        let mut s = State::default();
        s.spawns.insert("e1".into(), spawn(false, failed));
        assert_eq!(kinds(&findings(&s, now)), [("spawn", id)], "still failed");
        let mut a = agent(AgentState::Working, now, "/w/a", 0, 0);
        a.worked = Some(failed - Duration::minutes(1));
        s.agents.insert(id.into(), a.clone());
        assert_eq!(
            kinds(&findings(&s, now)),
            [("spawn", id)],
            "worked before it"
        );
        a.worked = Some(now);
        s.agents.insert(id.into(), a);
        assert_eq!(kinds(&findings(&s, now)), [], "it works now");
        s.agents.clear();
        s.spawns
            .insert("e0".into(), spawn(true, failed - Duration::minutes(1)));
        assert_eq!(
            kinds(&findings(&s, now)),
            [("spawn", id)],
            "an older ok spawn"
        );
        s.spawns.insert("e2".into(), spawn(true, now));
        assert_eq!(kinds(&findings(&s, now)), [], "a later spawn succeeded");
    }

    #[test]
    fn a_host_over_spawn_limits_is_a_finding_with_the_disk_breakdown() {
        let now = Utc::now();
        let mut s = State::default();
        s.hosts.insert(
            "h".into(),
            crate::state::Host {
                disk_free: 1_000_000_000,
                disk_total: 100_000_000_000,
                agents: 0,
                machine: Some(crate::event::MachineStats {
                    load1: 30.0,
                    load5: 30.0,
                    load15: 30.0,
                    cores: 8,
                    memory_used: 1_000_000_000,
                    memory_total: 32_000_000_000,
                    swap_used: 0,
                    swap_total: 0,
                }),
                disk: Some(crate::event::DiskReport {
                    sampled_at: now,
                    breakdown_at: Some(now),
                    breakdown: vec![crate::event::DiskEntry {
                        root: "home".into(),
                        path: "/u/big".into(),
                        bytes: 8_000_000_000,
                        agent: None,
                    }],
                }),
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                ts: now,
                started: None,
            },
        );
        let f = findings(&s, now);
        assert_eq!(kinds(&f), [("host", "h")]);
        assert!(
            f[0].detail.contains("5-minute load 30.0 on 8 cores")
                && f[0].detail.contains("disk free 1.0 GB below 5.0 GB")
                && f[0].detail.contains("largest: /u/big 8.0 GB"),
            "{}",
            f[0].detail
        );
        // A silent host is already reported by the update checks as unreachable/absent; pressure
        // is a live-host finding, not another reason to blame a dead one.
        s.hosts.get_mut("h").unwrap().ts = now - Duration::minutes(11);
        assert!(
            !findings(&s, now).iter().any(|f| f.kind == "host"),
            "no pressure finding for a silent host"
        );
    }

    #[test]
    fn a_tell_waiting_on_a_busy_agent_is_an_undelivered_finding() {
        let now = Utc::now();
        let id = "agent:h/s/a";
        let msg = |since| crate::state::Msg {
            from: "agent:h/s/c".into(),
            to: id.into(),
            kind: "OK".into(),
            reference: "r".into(),
            text: "go".into(),
            since,
        };
        let mut s = State::default();
        s.agents
            .insert(id.into(), agent(AgentState::Working, now, "/w/a", 0, 0));
        s.mail.insert(
            "m1".into(),
            crate::tell::Mail::sent(msg(now - UNDELIVERED + Duration::minutes(1))),
        );
        assert_eq!(kinds(&findings(&s, now)), [], "fresh tell is not late yet");
        s.mail.insert(
            "m2".into(),
            crate::tell::Mail::sent(msg(now - UNDELIVERED - Duration::minutes(3))),
        );
        s.mail.insert(
            "m3".into(),
            crate::tell::Mail::sent(msg(now - UNDELIVERED - Duration::minutes(1))),
        );
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            [("undelivered", id)],
            "one finding per recipient"
        );
        assert!(
            f[0].detail.starts_with("2 tell(s) waiting"),
            "{}",
            f[0].detail
        );
        assert!(f[0].detail.contains("working"), "{}", f[0].detail);
    }

    #[test]
    fn a_coordinator_tell_counts_for_its_holder() {
        use crate::state::Msg;
        let now = Utc::now();
        let id = "agent:h/s/c";
        let mut s = State::default();
        s.agents
            .insert(id.into(), agent(AgentState::Working, now, "/w/c", 0, 0));
        s.roles.insert(
            id.into(),
            crate::state::Role {
                model_role: None,
                level: Level::RootCoordinator,
                lead: None,
                domain: None,
                by: id.into(),
                since: now,
            },
        );
        for (k, to) in [("m1", "coordinator"), ("m2", id)] {
            s.mail.insert(
                k.into(),
                crate::tell::Mail::sent(Msg {
                    from: "agent:h/s/x".into(),
                    to: to.into(),
                    kind: "OK".into(),
                    reference: "r".into(),
                    text: "t".into(),
                    since: now - UNDELIVERED - Duration::minutes(1),
                }),
            );
        }
        assert_eq!(s.pending_for(id).0, 2);
        assert_eq!(s.pending_for("coordinator").0, 2);
        let f = findings(&s, now);
        assert_eq!(
            kinds(&f),
            [("undelivered", id)],
            "one finding, for the holder"
        );
        assert!(f[0].detail.starts_with("2 tell(s)"), "{}", f[0].detail);
    }

    #[test]
    fn a_devin_without_its_post_compaction_hook_is_reported() {
        let mut s = State::default();
        let e = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            crate::event::Known::AgentUp(crate::event::AgentUp {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                kind: Some("devin".into()),
                state: crate::event::AgentState::Idle,
                pane: None,
            }),
        )
        .into_event();
        s.apply(&e);
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join(".config/devin");
        std::fs::create_dir_all(&dir).unwrap();
        let wire = |cmd: &str| {
            let v = serde_json::json!({ "hooks": { "PostCompaction": [cmd] } });
            std::fs::write(dir.join("config.json"), v.to_string()).unwrap();
        };
        wire("something else");
        assert!(devin_hooks(&s, "h", home.path()).is_some());
        assert!(devin_hooks(&s, "other", home.path()).is_none());
        wire("agent-fleet hook signal || true");
        assert!(devin_hooks(&s, "h", home.path()).is_none());
    }
}
