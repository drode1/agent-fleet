//! `dev ls` and `dev clean`: the worktrees and local branches of every repository
//! connected on this machine, and which of them are finished.
//!
//! A local branch is stale when its tip is safe somewhere else: it is the head of one of your
//! merged or closed PRs (`pr`), an ancestor of the default branch (`in main`), or contained in
//! `origin/<branch>` (`pushed`). A branch with an open PR is never stale, and local-only commits
//! are never deleted. Only `pr` retires a worktree: one just made off main is `in main` too.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use serde::Deserialize;

use crate::scan::Procs;
use crate::state::{State, worktree_key};
use crate::tui::Fleet;

/// One of your PRs, as `gh pr list --json headRefName,state,headRefOid,number` gives it.
#[derive(Debug, Clone, Deserialize)]
pub struct Pr {
    #[serde(rename = "headRefName")]
    pub branch: String,
    /// `OPEN`, `MERGED` or `CLOSED`.
    pub state: String,
    #[serde(rename = "headRefOid")]
    pub tip: String,
    pub number: u64,
}

/// Why `branch` at `tip` may be deleted, or `None` to keep it. `in_main`: the tip is an ancestor
/// of the default branch; `pushed`: `origin/<branch>` contains it.
pub fn stale(
    branch: &str,
    tip: &str,
    prs: &[Pr],
    in_main: bool,
    pushed: bool,
) -> Option<&'static str> {
    let mine = || prs.iter().filter(|p| p.branch == branch);
    if mine().any(|p| p.state == "OPEN") {
        None
    } else if mine().any(|p| p.tip == tip) {
        // Before `in main`: a PR merged with a merge commit has its tip in main too, and is done.
        Some("pr")
    } else if in_main {
        Some("in main")
    } else if pushed {
        Some("pushed")
    } else {
        None
    }
}

/// The tree at `path`, as the ownership table sees it (`tree.rs`): held while a worker is in it;
/// else read from the spawn records that name it and the persisted retirement state, so a tree
/// a spawn claims or boots, or a retire owns, is not dead however empty its worker list is. A
/// tree no spawn names is the user's own: dead as of now (a branch finished by hand has no
/// death time to wait for).
fn tree_at(
    s: &State,
    host: &str,
    path: &str,
    agents: &[String],
    now: chrono::DateTime<chrono::Utc>,
) -> crate::tree::Tree {
    use crate::tree::Tree;
    if !agents.is_empty() {
        return Tree::Held {
            owners: agents.iter().cloned().collect(),
        };
    }
    let mut owners: Vec<String> = Vec::new();
    for sp in s.spawns.values().filter(|sp| sp.request.host == host) {
        let named = |w: Option<&str>| w.is_some_and(|w| crate::scan::real(w) == path);
        if (named(sp.request.worktree.as_deref())
            || named(sp.result().and_then(|r| r.worktree.as_deref())))
            && !owners.contains(&sp.request.agent)
        {
            owners.push(sp.request.agent.clone());
        }
    }
    let derived = if owners.is_empty() {
        Tree::Dead { since: now }
    } else {
        crate::tree::tree_of(s, &owners, now)
    };
    crate::tree::owned(s, host, path, derived)
}

/// Why the worktree at `path` must stay even when its branch is finished; `None` when it may go.
/// `lock` is already said (`lock_note`); `guarded` are processes clean must not stop.
fn blocked(
    main: bool,
    here: bool,
    lock: Option<String>,
    tree: &crate::tree::Tree,
    dirty: usize,
    guarded: &[String],
) -> Option<String> {
    if main {
        Some("main checkout".into())
    } else if lock.is_some() {
        lock
    } else if here {
        Some("you are in it".into())
    } else if !crate::tree::may_retire(tree, chrono::Utc::now(), chrono::Duration::zero()) {
        Some(match tree {
            crate::tree::Tree::Held { owners } => {
                let names: Vec<&str> = owners.iter().map(|a| crate::host::short(a)).collect();
                format!("{} works in it", names.join(", "))
            }
            crate::tree::Tree::Claimed { .. } | crate::tree::Tree::Booting { .. } => {
                "a spawn claims it".into()
            }
            crate::tree::Tree::Retiring { .. } => "a retire owns it".into(),
            _ => "its owner is not proven dead".into(),
        })
    } else if dirty > 0 {
        Some(format!("{dirty} uncommitted files"))
    } else if !guarded.is_empty() {
        Some(format!(
            "{} runs in it (an agent's or yours)",
            guarded.join(", ")
        ))
    } else {
        None
    }
}

/// `path` → lock reason (maybe empty) of each locked worktree in `git worktree list --porcelain`.
fn locks(list: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for block in list.split("\n\n") {
        let path = block.lines().find_map(|l| l.strip_prefix("worktree "));
        let lock = block
            .lines()
            .find_map(|l| (l == "locked").then_some("").or(l.strip_prefix("locked ")));
        if let (Some(p), Some(r)) = (path, lock) {
            out.insert(p.to_string(), r.to_string());
        }
    }
    out
}

/// What keeps a locked worktree. A lock whose reason names a pid that is gone (Claude Code locks
/// a subagent's as `claude agent <id> (pid N start S)`) is stale: the note gives the unlock
/// command, and clean never unlocks or forces by itself.
fn lock_note(reason: &str, repo: &Path, path: &str, alive: impl Fn(u32) -> bool) -> String {
    let pid = reason.split("pid ").nth(1).and_then(|r| {
        let digits: String = r.chars().take_while(char::is_ascii_digit).collect();
        digits.parse::<u32>().ok()
    });
    match pid {
        Some(pid) if !alive(pid) => format!(
            "locked, stale (pid {pid} gone): git -C {} worktree unlock {path}",
            repo.display()
        ),
        _ if reason.is_empty() => "locked".into(),
        _ => format!("locked: {reason}"),
    }
}

/// The processes whose cwd is in `path`: the leftovers clean stops, and the names of those it
/// must not: the fleet (`scan::fleet_pids` — the multiplexer, `agent-fleet` and agent
/// programs — and everything under them), and the caller and its ancestors (`mine`).
fn leftovers(
    procs: &Procs,
    path: &str,
    mine: &HashSet<u32>,
) -> (Vec<crate::scan::Leftover>, Vec<String>) {
    let path = &crate::scan::real(path);
    let fleet = crate::scan::fleet_pids(procs);
    let (mut stop, mut guarded) = (Vec::new(), BTreeSet::new());
    for (&pid, p) in &procs.0 {
        if !p
            .cwd
            .as_deref()
            .is_some_and(|c| crate::scan::inside(c, path))
        {
            continue;
        }
        if p.zombie {
            continue;
        }
        if p.service.is_some()
            || fleet.contains(&pid)
            || procs.under_any(pid, &fleet)
            || mine.contains(&pid)
        {
            guarded.insert(p.name.clone());
        } else {
            stop.push(crate::scan::Leftover {
                pid,
                started: p.started,
                command: p.args.clone().unwrap_or_else(|| p.name.clone()),
            });
        }
    }
    stop.sort_by_key(|l| l.pid);
    (stop, guarded.into_iter().collect())
}

/// The repositories to look at: the machine's `[repos]`, the main checkouts of the worktrees
/// `host` reports (the `host --repo` ones and those agents work in) and `here`, the checkout you
/// are in; or only `only` of them.
pub fn repos(
    registered: BTreeMap<String, PathBuf>,
    s: &State,
    host: &str,
    here: Option<PathBuf>,
    only: Option<&str>,
) -> Result<Vec<(String, PathBuf)>> {
    let mut seen: BTreeSet<PathBuf> = registered.values().cloned().collect();
    let mut out: Vec<(String, PathBuf)> = registered.into_iter().collect();
    let reported = s.worktrees.values().filter(|w| w.state.host == host);
    for dir in reported.map(|w| PathBuf::from(&w.state.repo)).chain(here) {
        if seen.insert(dir.clone()) {
            let slug = crate::spawn::slug_of(&dir).unwrap_or_else(|| dir.display().to_string());
            out.push((slug, dir));
        }
    }
    if let Some(only) = only {
        out.retain(|(slug, _)| slug == only);
        if out.is_empty() {
            bail!("{only} is not connected here: agent-fleet repo add {only} <checkout>");
        }
    }
    Ok(out)
}

pub(crate) fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn ancestor(dir: &Path, tip: &str, of: &str) -> bool {
    git(dir, &["merge-base", "--is-ancestor", tip, of]).is_some()
}

/// Your PRs in `slug`: one `gh pr list`. `AGENT_FLEET_GH` names the binary.
pub fn prs(slug: &str) -> Result<Vec<Pr>> {
    if !crate::github_repo(slug) {
        bail!("GitHub PR lookup is unavailable for this project");
    }
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    let out = std::process::Command::new(&gh)
        .args([
            "pr", "list", "-R", slug, "--state", "all", "--author", "@me",
        ])
        .args([
            "--limit",
            "1000",
            "--json",
            "headRefName,state,headRefOid,number",
        ])
        .output()?;
    if !out.status.success() {
        bail!("{}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

/// A worktree and what `clean` does with it.
struct Row {
    path: String,
    branch: Option<String>,
    pr: String,
    ahead: String,
    dirty: usize,
    /// `retire (pr)`, `keep: <why>`, `keep (<reason>)` or `-`.
    verdict: String,
    reason: Option<&'static str>,
    retire: bool,
    /// The processes clean stops before it retires this worktree.
    stops: Vec<crate::scan::Leftover>,
    /// Its `dev` slot, ports and running services (`dev::line`).
    dev: Option<String>,
}

/// One repository, read: its worktrees and the stale branches no worktree has out.
struct Scan {
    rows: Vec<Row>,
    delete: Vec<(String, &'static str)>,
    kept: usize,
    /// What could not be read, said once above the rows.
    notes: Vec<String>,
}

/// `procs`: `None` when no cwd could be read; every worktree is then kept.
fn scan(
    slug: &str,
    dir: &Path,
    s: &State,
    host: &str,
    here: &Path,
    procs: Option<&Procs>,
    groups: &Procs,
) -> Result<Scan> {
    let mut notes = Vec::new();
    if git(dir, &["fetch", "origin", "--prune", "--quiet"]).is_none() {
        notes.push("fetch failed, origin may be stale".into());
    }
    let base = git(dir, &["rev-parse", "--abbrev-ref", "origin/HEAD"])
        .unwrap_or_else(|| "origin/main".into());
    let default = base.trim_start_matches("origin/").to_string();
    let prs = prs(slug).unwrap_or_else(|e| {
        notes.push(format!("gh failed, PR checks skipped: {e:#}"));
        Vec::new()
    });
    let Some(list) = git(dir, &["worktree", "list", "--porcelain"]) else {
        bail!("{} is not a git checkout", dir.display());
    };
    let workers = crate::doctor::workers(s);
    let mine = procs.map_or_else(HashSet::new, |p| {
        crate::scan::lineage(p, std::process::id())
    });
    let locks = locks(&list);
    let why = |b: &str, tip: &str| {
        let remote = format!("refs/remotes/origin/{b}");
        let pushed = git(dir, &["rev-parse", "-q", "--verify", &remote]).is_some()
            && ancestor(dir, tip, &remote);
        stale(b, tip, &prs, ancestor(dir, tip, &base), pushed)
    };
    let mut rows = Vec::new();
    for (i, (path, tip, branch)) in crate::scan::parse_worktrees(&list).into_iter().enumerate() {
        let key = worktree_key(host, &path);
        let (stops, guarded) = match procs {
            Some(procs) => leftovers(procs, &path, &mine),
            None => (vec![], vec![]),
        };
        let lock = locks
            .get(&path)
            .map(|r| lock_note(r, dir, &path, crate::scan::alive));
        let agents = workers.get(&key).cloned().unwrap_or_default();
        let dirty =
            git(Path::new(&path), &["status", "--porcelain"]).map_or(0, |o| o.lines().count());
        let tree = tree_at(s, host, &path, &agents, chrono::Utc::now());
        let block = blocked(
            i == 0,
            here.starts_with(&path),
            lock,
            &tree,
            dirty,
            &guarded,
        );
        let block = block.or_else(|| procs.is_none().then(|| "processes unknown".to_string()));
        let reason = branch.as_deref().and_then(|b| why(b, &tip));
        let (verdict, retire) = match (reason, block) {
            (Some("pr"), None) => ("retire (pr)".into(), true),
            (_, Some(why)) => (format!("keep: {why}"), false),
            (Some(r), None) => (format!("keep ({r})"), false),
            (None, None) => ("-".into(), false),
        };
        let pr = branch
            .as_deref()
            .and_then(|b| prs.iter().find(|p| p.branch == b))
            .map_or("-".into(), |p| {
                format!("#{} {}", p.number, p.state.to_lowercase())
            });
        let ahead = branch
            .as_deref()
            .and_then(|b| git(dir, &["rev-list", "--count", &format!("{base}..{b}")]))
            .unwrap_or_else(|| "-".into());
        let dev = crate::dev::line(Path::new(&path), i == 0, groups);
        rows.push(Row {
            path,
            branch,
            pr,
            ahead,
            dirty,
            verdict,
            reason,
            retire,
            stops: if retire { stops } else { vec![] },
            dev,
        });
    }
    let out: BTreeSet<&str> = rows.iter().filter_map(|r| r.branch.as_deref()).collect();
    let (mut delete, mut kept) = (Vec::new(), 0);
    let refs = git(
        dir,
        &[
            "for-each-ref",
            "--format=%(refname:short) %(objectname)",
            "refs/heads",
        ],
    )
    .unwrap_or_default();
    for (b, tip) in refs.lines().filter_map(|l| l.split_once(' ')) {
        if b == default || out.contains(b) {
            continue;
        }
        match why(b, tip) {
            Some(r) => delete.push((b.to_string(), r)),
            None => kept += 1,
        }
    }
    Ok(Scan {
        rows,
        delete,
        kept,
        notes,
    })
}

/// `dev ls` (`clean` false) or `dev clean [--execute]`, over `repos`; the report.
pub async fn run(
    fleet: &impl Fleet,
    repos: &[(String, PathBuf)],
    s: &State,
    clean: bool,
    execute: bool,
) -> String {
    run_inner(fleet, repos, s, clean, execute, None).await
}

pub(crate) async fn run_with_client(
    fleet: &impl Fleet,
    repos: &[(String, PathBuf)],
    s: &State,
    clean: bool,
    execute: bool,
    client: &crate::client::Client,
    project: &str,
) -> String {
    run_inner(fleet, repos, s, clean, execute, Some((client, project))).await
}

async fn run_inner(
    fleet: &impl Fleet,
    repos: &[(String, PathBuf)],
    s: &State,
    clean: bool,
    execute: bool,
    remote: Option<(&crate::client::Client, &str)>,
) -> String {
    let here = std::env::current_dir().unwrap_or_default();
    let host = fleet.host();
    let procs = crate::scan::table();
    // Process groups and start times, which every platform reports: what `dev` records.
    let groups = Procs::read();
    let mut out = String::new();
    if procs.is_none() {
        out += "processes unknown (no cwd from /proc or lsof): every worktree is kept\n";
    }
    // One diagnostic line per process holding a candidate worktree.
    let stops = |r: &Row| -> String {
        r.stops
            .iter()
            .map(|l| {
                let cmd: String = l.command.chars().take(100).collect();
                format!("      process {} {cmd} (not stopped)\n", l.pid)
            })
            .collect()
    };
    for (slug, dir) in repos {
        out += &format!("{slug} {}\n", dir.display());
        let sc = match scan(slug, dir, s, &host, &here, procs.as_ref(), &groups) {
            Ok(sc) => sc,
            Err(e) => {
                out += &format!("  skipped: {e:#}\n");
                continue;
            }
        };
        for n in &sc.notes {
            out += &format!("  {n}\n");
        }
        if !clean {
            out += &format!(
                "  {:<28} {:<14} {:>5} {:>5} {:<30} WORKTREE\n",
                "BRANCH", "PR", "AHEAD", "DIRTY", "CLEAN"
            );
            for r in &sc.rows {
                out += &format!(
                    "  {:<28} {:<14} {:>5} {:>5} {:<30} {}\n",
                    r.branch.as_deref().unwrap_or("-"),
                    r.pr,
                    r.ahead,
                    r.dirty,
                    r.verdict,
                    r.path
                );
                if let Some(d) = &r.dev {
                    out += &format!("      {d}\n");
                }
                out += &stops(r);
            }
            continue;
        }
        let retire: Vec<&Row> = sc.rows.iter().filter(|r| r.retire).collect();
        for r in &sc.rows {
            if r.retire {
                let b = r.branch.as_deref().unwrap_or("-");
                out += &format!("  retire {} [{b}: pr]\n", r.path);
                if let Some(d) = &r.dev {
                    out += &format!("      services (not stopped): {d}\n");
                }
                out += &stops(r);
            } else if r.reason == Some("pr") {
                out += &format!("  keep worktree {}: {}\n", r.path, &r.verdict[6..]);
            }
        }
        for (b, why) in &sc.delete {
            out += &format!("  delete {b} ({why})\n");
        }
        out += &format!(
            "  {} worktrees, {} branches; {} kept (open PR or local-only commits)\n",
            retire.len(),
            sc.delete.len(),
            sc.kept
        );
        if !execute {
            continue;
        }
        if remote.is_none() {
            out += "  cleanup not executed: a live host-owned worktree request is required\n";
            continue;
        }
        let mut branches: Vec<&str> = sc.delete.iter().map(|(b, _)| b.as_str()).collect();
        let mut remote_verified = remote.is_none();
        let mut remote_ok = true;
        for r in retire {
            // A shared OpenCode server and its children cannot be attributed safely to a
            // single session. Do not release services or signal processes during cleanup.
            if r.dev.is_some() || !r.stops.is_empty() {
                remote_ok = false;
                out += &format!(
                    "  {} has services or processes; automatic stopping is disabled; kept\n",
                    r.path
                );
                continue;
            }
            let (ok, text) = if let Some((client, project)) = remote {
                match crate::retire::request_path(client, project, &host, &r.path, None).await {
                    Ok(result) => {
                        remote_verified = true;
                        remote_ok &= result.ok;
                        (result.ok, result.text)
                    }
                    Err(e) => {
                        remote_ok = false;
                        (false, format!("{e:#}"))
                    }
                }
            } else {
                remote_ok = false;
                (false, "live host required".into())
            };
            if ok {
                out += &format!("  {text}\n");
                branches.extend(r.branch.as_deref());
            } else {
                out += &format!("  could not remove {}: {text}; branch kept\n", r.path);
            }
        }
        if !remote_verified || !remote_ok {
            out += "  branch cleanup skipped: the live host did not confirm every path request\n";
            continue;
        }
        for b in branches {
            // `git branch <b> <sha>` restores one: the sha is in the line it prints.
            match git(dir, &["branch", "-D", b]) {
                Some(line) => out += &format!("  {line}\n"),
                None => out += &format!("  could not delete {b}\n"),
            }
        }
    }
    if clean && !execute {
        out += "dry run; the same command with --execute does it\n";
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{AgentState, WorktreeState};
    use crate::state::{Agent, Usage, Worktree};
    use chrono::Utc;

    fn pr(branch: &str, state: &str, tip: &str) -> Pr {
        Pr {
            branch: branch.into(),
            state: state.into(),
            tip: tip.into(),
            number: 1,
        }
    }

    fn dead() -> crate::tree::Tree {
        crate::tree::Tree::Dead {
            since: Utc::now() - chrono::Duration::hours(2),
        }
    }

    fn folded(bodies: Vec<crate::event::Known>) -> State {
        use crate::event::{Actor, ActorKind, Envelope};
        let evs: Vec<crate::event::Event> = bodies
            .into_iter()
            .map(|b| {
                Envelope::new(
                    Actor {
                        kind: ActorKind::Host,
                        id: "host:h".into(),
                    },
                    "p",
                    b,
                )
                .into_event()
            })
            .collect();
        State::fold(&evs)
    }

    #[test]
    fn a_tree_a_spawn_or_a_retire_owns_is_not_removable_by_clean() {
        use crate::event::{Known, SpawnRequested, WorktreeRetiring};
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/a"
        }))
        .unwrap();
        let ask = Known::SpawnRequested(Box::new(req));
        let removable = |s: &State, path: &str| {
            let tree = tree_at(s, "h", path, &[], Utc::now());
            blocked(false, false, None, &tree, 0, &[])
        };
        let s = folded(vec![]);
        assert_eq!(removable(&s, "/w/a"), None, "control: nobody's tree");
        let s = folded(vec![ask.clone()]);
        assert_eq!(removable(&s, "/w/a").unwrap(), "a spawn claims it");
        assert_eq!(removable(&s, "/w/other"), None, "another path");
        let retire = Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: "/w/b".into(),
            by: "h".into(),
            at: Utc::now(),
            agent: None,
        });
        let s = folded(vec![retire]);
        assert_eq!(removable(&s, "/w/b").unwrap(), "a retire owns it");
    }

    /// `agent:h/s/a`'s spawn asked into `asked`, answered ok into `landed`, then `after`.
    fn spawned(asked: Option<&str>, landed: &str, after: Vec<crate::event::Known>) -> State {
        use crate::event::{Actor, ActorKind, Envelope, Known, SpawnRequested, SpawnResult};
        let mut req = serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        });
        if let Some(w) = asked {
            req["worktree"] = w.into();
        }
        let req: SpawnRequested = serde_json::from_value(req).unwrap();
        let host = |b: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                b,
            )
        };
        let request = host(Known::SpawnRequested(Box::new(req)));
        let result = host(Known::SpawnResult(SpawnResult {
            detail: None,
            agent: "agent:h/s/a".into(),
            ok: true,
            pane: Some("p".into()),
            worktree: Some(landed.into()),
            error: None,
        }))
        .re(&request.id);
        let mut evs = vec![request, result];
        evs.extend(after.into_iter().map(host));
        let evs: Vec<crate::event::Event> = evs.into_iter().map(Envelope::into_event).collect();
        State::fold(&evs)
    }

    fn removable_at(s: &State, path: &str, now: chrono::DateTime<Utc>) -> Option<String> {
        blocked(false, false, None, &tree_at(s, "h", path, &[], now), 0, &[])
    }

    #[test]
    fn a_booting_tree_is_not_removable_by_clean() {
        let s = spawned(Some("/w/a"), "/w/a", vec![]);
        assert!(matches!(
            tree_at(&s, "h", "/w/a", &[], Utc::now()),
            crate::tree::Tree::Booting { .. }
        ));
        assert_eq!(
            removable_at(&s, "/w/a", Utc::now()).unwrap(),
            "a spawn claims it"
        );
    }

    #[test]
    fn a_spawn_named_only_in_its_result_blocks_its_tree() {
        let s = spawned(None, "/w/c", vec![]);
        assert_eq!(
            removable_at(&s, "/w/c", Utc::now()).unwrap(),
            "a spawn claims it"
        );
    }

    #[test]
    fn a_tree_whose_owner_is_dead_past_dead_after_is_removable() {
        use crate::event::{AgentDown, AgentUp, Known};
        let later = Utc::now() + crate::tree::DEAD_AFTER + chrono::Duration::minutes(1);
        let up = Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: None,
            state: AgentState::Working,
            pane: None,
        });
        let down = Known::AgentDown(AgentDown {
            agent: "agent:h/s/a".into(),
            reason: None,
            session: None,
        });
        let went = spawned(Some("/w/a"), "/w/a", vec![up, down]);
        assert_eq!(
            removable_at(&went, "/w/a", later),
            None,
            "its agent went down"
        );
        // A claim nobody answered for DEAD_AFTER is dead too, read at the time asked.
        let ask: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/a"
        }))
        .unwrap();
        let s = folded(vec![Known::SpawnRequested(Box::new(ask))]);
        assert_eq!(
            removable_at(&s, "/w/a", Utc::now()).unwrap(),
            "a spawn claims it"
        );
        assert_eq!(
            removable_at(&s, "/w/a", later),
            None,
            "a stale claim holds nothing"
        );
    }

    #[test]
    fn the_rules() {
        let prs = [
            pr("merged", "MERGED", "t1"),
            pr("closed", "CLOSED", "t2"),
            pr("open", "OPEN", "t3"),
            pr("open", "MERGED", "t3"),
            pr("moved", "MERGED", "old"),
        ];
        assert_eq!(stale("merged", "t1", &prs, false, false), Some("pr"));
        assert_eq!(
            stale("merged", "t1", &prs, true, true),
            Some("pr"),
            "merge commit"
        );
        assert_eq!(stale("closed", "t2", &prs, false, false), Some("pr"));
        assert_eq!(
            stale("open", "t3", &prs, true, true),
            None,
            "an open PR is kept"
        );
        assert_eq!(
            stale("moved", "new", &prs, false, false),
            None,
            "commits after the PR"
        );
        assert_eq!(stale("moved", "new", &prs, false, true), Some("pushed"));
        assert_eq!(stale("fresh", "t", &prs, true, false), Some("in main"));
        assert_eq!(
            stale("local", "t", &prs, false, false),
            None,
            "local-only commits"
        );
    }

    #[test]
    fn what_keeps_a_worktree() {
        let none: [String; 0] = [];
        assert_eq!(blocked(false, false, None, &dead(), 0, &none), None);
        assert_eq!(
            blocked(true, false, None, &dead(), 0, &none).unwrap(),
            "main checkout"
        );
        assert_eq!(
            blocked(false, true, None, &dead(), 0, &none).unwrap(),
            "you are in it"
        );
        assert_eq!(
            blocked(false, false, None, &dead(), 2, &none).unwrap(),
            "2 uncommitted files"
        );
        let lock = Some("locked".to_string());
        assert_eq!(
            blocked(false, true, lock, &dead(), 2, &none).unwrap(),
            "locked",
            "lock first"
        );
        let bun = ["bun".to_string()];
        assert_eq!(
            blocked(false, false, None, &dead(), 0, &bun).unwrap(),
            "bun runs in it (an agent's or yours)"
        );
    }

    #[test]
    fn a_lock_is_said_and_a_stale_one_gets_its_unlock_command() {
        let list = "worktree /r\nHEAD a\nbranch refs/heads/main\n\n\
                    worktree /w/sub\nHEAD b\nbranch refs/heads/x\n\
                    locked claude agent a1 (pid 42 start 9)\n\n\
                    worktree /w/bare\nHEAD c\ndetached\nlocked\n";
        let l = locks(list);
        assert_eq!(l.len(), 2, "{l:?}");
        assert_eq!(l["/w/bare"], "");
        let reason = &l["/w/sub"];
        let repo = Path::new("/r");
        assert_eq!(
            lock_note(reason, repo, "/w/sub", |_| false),
            "locked, stale (pid 42 gone): git -C /r worktree unlock /w/sub"
        );
        assert_eq!(
            lock_note(reason, repo, "/w/sub", |p| p == 42),
            "locked: claude agent a1 (pid 42 start 9)"
        );
        assert_eq!(lock_note("", repo, "/w/bare", |_| false), "locked");
    }

    fn proc(ppid: u32, name: &str, cwd: &str) -> crate::scan::Proc {
        crate::scan::Proc {
            ppid,
            cpu_ms: 0,
            rss_kb: 0,
            name: name.into(),
            cwd: Some(cwd.into()),
            deleted: false,
            args: Some(format!("{name} --flag")),
            started: None,
            pgid: None,
            sid: None,
            zombie: false,
            service: None,
        }
    }

    #[test]
    fn leftovers_are_stopped_but_never_an_agents_a_panes_or_the_callers() {
        let procs = Procs(std::collections::HashMap::from([
            (1, proc(0, "init", "/")),
            (10, proc(1, "bun", "/w/done/web")), // left behind: stopped
            (20, proc(1, "opencode", "/w/done")),
            (21, proc(20, "zsh", "/w/done")), // a pane's shell
            (30, proc(1, "claude", "/w/other")),
            (31, proc(30, "bash", "/w/other")),
            (32, proc(31, "cargo", "/w/done")), // an agent elsewhere runs it here
            (40, proc(1, "sh", "/w/done")),     // the caller's ancestor
            (41, proc(40, "agent-fleet", "/w/done")),
            (50, proc(1, "vite", "/w/donee")), // a sibling directory
        ]));
        let mine = crate::scan::lineage(&procs, 41);
        assert_eq!(mine, HashSet::from([41, 40, 1]));
        let (stop, guarded) = leftovers(&procs, "/w/done", &mine);
        let pids: Vec<u32> = stop.iter().map(|l| l.pid).collect();
        assert_eq!(pids, [10]);
        assert_eq!(stop[0].command, "bun --flag");
        assert_eq!(guarded, ["agent-fleet", "cargo", "opencode", "sh", "zsh"]);
        assert_eq!(
            blocked(false, false, None, &dead(), 0, &guarded[1..2]).unwrap(),
            "cargo runs in it (an agent's or yours)"
        );
    }

    #[test]
    fn leftovers_never_stop_a_service_or_a_zombie() {
        let mut service = proc(1, "fileserver", "/w/done/srv");
        service.service = Some("files.service".into());
        let mut zombie = proc(1, "old-worker", "/w/done");
        zombie.zombie = true;
        let procs = Procs(std::collections::HashMap::from([
            (1, proc(0, "init", "/")),
            (10, service),
            (11, zombie),
        ]));
        let (stop, guarded) = leftovers(&procs, "/w/done", &HashSet::new());
        assert!(
            stop.is_empty(),
            "service-owned and dead processes are not leftovers"
        );
        assert_eq!(guarded, ["fileserver"]);
    }

    #[tokio::test]
    async fn a_leftover_is_stopped_and_a_reused_pid_is_not_hit() {
        let dir = tempfile::tempdir().unwrap();
        // The worktree path names a symlink; the process's cwd is the resolved directory.
        let (target, link) = (dir.path().join("real"), dir.path().join("link"));
        std::fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let path = link.to_str().unwrap().to_string();
        // Orphaned, as a leftover is: not under the agent that may be running this test.
        let out = std::process::Command::new("sh")
            .args(["-c", "sleep 60 >/dev/null 2>&1 & echo $!"])
            .current_dir(&path)
            .output()
            .unwrap();
        let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        let procs = crate::scan::table().expect("cwds readable");
        let (them, _) = leftovers(&procs, &path, &HashSet::new());
        assert!(them.iter().any(|l| l.pid == pid), "{them:?}");
        let mut reused = them.clone();
        for l in &mut reused {
            l.started = l.started.map(|t| t - chrono::Duration::seconds(5));
        }
        assert_eq!(
            crate::scan::stop(&reused, &path, crate::scan::GRACE)
                .await
                .unwrap(),
            "stopped "
        );
        assert!(crate::scan::alive(pid), "another start time: not hit");
        let line = crate::scan::stop(&them, &path, crate::scan::GRACE)
            .await
            .unwrap();
        assert!(line.contains(&format!("{pid} TERM")), "{line}");
    }

    #[tokio::test]
    async fn a_sweep_takes_a_leftovers_group_but_never_a_child_in_its_own_session() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let (im, g1, g2, inner) = (
            dir.path().join("im"),
            dir.path().join("g1"),
            dir.path().join("g2"),
            dir.path().join("inner.sh"),
        );
        // The leftover must be reparented — anything still parented to the test is under an
        // agent's own tree and correctly guarded — so a launching shell spawns it and dies.
        // `POSIX::setsid` rather than setsid(8): the binary does not exist on macOS.
        std::fs::write(
            &inner,
            format!(
                "#!/bin/sh\necho $$ > {}\nsleep 60 & echo $! > {}\nperl -MPOSIX -e 'POSIX::setsid(); exec \"sleep\",\"60\"' & echo $! > {}\nexec sleep 60\n",
                im.display(),
                g1.display(),
                g2.display()
            ),
        )
        .unwrap();
        std::process::Command::new("sh")
            .args(["-c", &format!("sh {} &", inner.display())])
            .current_dir(&path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .unwrap();
        let mark = |f: &std::path::Path| {
            for _ in 0..100 {
                // The shell creates the file before it writes the pid: an empty read is a retry.
                if let Some(pid) = std::fs::read_to_string(f)
                    .ok()
                    .and_then(|s| s.trim().parse().ok())
                {
                    return pid;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            panic!("the child never wrote its pid");
        };
        let (leftover, group_child, own_session) = (mark(&im), mark(&g1), mark(&g2));
        // The mark lands at spawn — perl still has to reach POSIX::setsid before its group
        // is its own. Wait for the table to show it, or the sweep reads it as a group-mate.
        let procs = {
            let mut found = None;
            for _ in 0..100 {
                let t = crate::scan::table().expect("cwds readable");
                if t.0
                    .get(&own_session)
                    .is_some_and(|p| p.pgid == Some(own_session))
                {
                    found = Some(t);
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            found.expect("the own-session child never made its own group")
        };
        let started = procs.0.get(&leftover).and_then(|p| p.started);
        let them = vec![crate::scan::Leftover {
            pid: leftover,
            started,
            command: "sleep".into(),
        }];
        let line = crate::scan::stop(&them, &path, crate::scan::GRACE)
            .await
            .unwrap();
        assert!(line.contains(&group_child.to_string()), "{line}");
        assert!(!line.contains(&own_session.to_string()), "{line}");
        assert!(
            crate::scan::alive(own_session),
            "a descendant that made its own session is a tree of its own"
        );
        // cleanup: kill the surviving session's whole group (its leader is the pid itself).
        // SAFETY: killpg only sends a signal, to the session the child made for itself.
        unsafe { libc::killpg(own_session as i32, libc::SIGKILL) };
    }

    fn state_with(path: &str, cwd: &str) -> State {
        let now = Utc::now();
        let mut s = State::default();
        let w = Worktree {
            state: WorktreeState {
                host: "h".into(),
                path: path.into(),
                repo: "/r/main".into(),
                branch: Some("b".into()),
                head: "abc".into(),
                unpushed: 0,
                dirty: 0,
                dirty_submodules: 0,
                files: vec![],
                last_commit: now,
                in_main: true,
                fleet_managed: true,
            },
            since: now,
            orphaned: None,
        };
        s.worktrees.insert(worktree_key("h", path), w);
        s.agents.insert(
            "agent:h/s/c-1".into(),
            Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Working,
                since: now,
                worked: None,
                finished: None,
                session: String::new(),
                usage: Some(Usage {
                    rss_kb: None,
                    cpu_pct: None,
                    procs: None,
                    cwd: Some(cwd.into()),
                    ts: now,
                }),
            },
        );
        s
    }

    #[test]
    fn a_live_agents_worktree_is_kept_and_named() {
        let s = state_with("/w/c-1", "/w/c-1/src");
        let agents = crate::doctor::workers(&s)
            .remove(&worktree_key("h", "/w/c-1"))
            .unwrap();
        assert_eq!(
            blocked(
                false,
                false,
                None,
                &crate::tree::Tree::Held {
                    owners: agents.iter().cloned().collect()
                },
                0,
                &[]
            )
            .unwrap(),
            "c-1 works in it"
        );
        let s = state_with("/w/c-1", "/elsewhere");
        assert!(crate::doctor::workers(&s).is_empty());
    }

    #[test]
    fn repos_are_the_connected_ones_and_the_hosts() {
        let s = state_with("/w/c-1", "/w/c-1");
        let reg = BTreeMap::from([("o/a".to_string(), PathBuf::from("/r/a"))]);
        let here = Some(PathBuf::from("/r/here"));
        let all = repos(reg.clone(), &s, "h", here.clone(), None).unwrap();
        let dirs: Vec<&Path> = all.iter().map(|(_, d)| d.as_path()).collect();
        assert_eq!(
            dirs,
            [
                Path::new("/r/a"),
                Path::new("/r/main"),
                Path::new("/r/here")
            ]
        );
        assert_eq!(
            repos(reg.clone(), &s, "other", None, None).unwrap().len(),
            1
        );
        assert_eq!(
            repos(reg.clone(), &s, "h", None, Some("o/a"))
                .unwrap()
                .len(),
            1
        );
        assert!(repos(reg, &s, "h", here, Some("o/b")).is_err());
    }
}
