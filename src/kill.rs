//! `agent-fleet kill`, and `hook bash`, which refuses raw kills, agents started outside herdr and
//! herdr writes into another agent's pane. A process is killed only when it
//! is the caller's own, an orphan doctor proved, or a process the watch reported hung and `kill`'s
//! own sample finds idle; never an agent, a multiplexer pane, the fleet's own daemons, or anything
//! above one of them.

use std::collections::HashMap;

use anyhow::{Context, Result, bail};

#[derive(Debug, Clone)]
pub struct Proc {
    pub ppid: u32,
    pub name: String,
    /// Its argv, space-joined, where it was read: `table` reads it for `agent-fleet` processes
    /// only, which `stray_host` needs.
    pub args: Option<String>,
    /// The service manager unit that owns it (`table` fills it): never killable.
    pub service: Option<String>,
}

/// The subcommand of an `agent-fleet` argv (`agent-fleet --as X host …` → `host`): the first
/// word after the binary that is no flag. Every global flag takes a value.
pub fn fleet_subcommand(args: &str) -> Option<&str> {
    let mut words = args.split_whitespace().skip(1);
    loop {
        match words.next() {
            Some(f) if f.starts_with('-') => {
                if !f.contains('=') {
                    words.next();
                }
            }
            other => return other,
        }
    }
}

/// An `agent-fleet host` that is not this machine's host: one run from a cargo `target/` build
/// (`target/debug/agent-fleet host …`, an agent's throwaway test host), or one inside an agent's
/// process tree. This machine's host is the installed binary, started by its service manager
/// outside every agent; a test host's `timeout` wrapper is reparented to init once the agent's
/// shell exits, so the build path is what still tells them apart (#302). It may deliver real
/// tells into live panes, so it is a stray `agent-fleet kill` accepts; every other
/// `agent-fleet` process, and one whose argv is unread, is protected.
pub fn stray_host(t: &Table, pid: u32) -> bool {
    let Some(args) = t
        .get(&pid)
        .filter(|p| p.name == "agent-fleet")
        .and_then(|p| p.args.as_deref())
    else {
        return false;
    };
    let built = args
        .split_whitespace()
        .next()
        .is_some_and(|bin| bin.contains("target/debug/") || bin.contains("target/release/"));
    fleet_subcommand(args) == Some("host") && (built || agent_of(t, pid).is_some())
}

/// Every process on this machine: pid → parent and name.
pub type Table = HashMap<u32, Proc>;

/// Programs that are agents wherever they run.
/// The agent programs: anything running one of these outside a herdr pane is unmanaged.
pub(crate) const AGENTS: &[&str] = &["claude", "devin", "codex", "agy"];
/// Terminal multiplexers whose panes hold agents.
const MUX: &[&str] = &["herdr"];

/// `ps -A -o pid= -o ppid= -o comm=`, on Linux and macOS alike.
pub fn table() -> Result<Table> {
    let out = std::process::Command::new("ps")
        .args(["-A", "-o", "pid=", "-o", "ppid=", "-o", "comm="])
        .output()
        .context("run ps")?;
    if !out.status.success() {
        bail!("ps failed: {}", String::from_utf8_lossy(&out.stderr));
    }
    let mut t = parse_ps(&String::from_utf8_lossy(&out.stdout));
    #[cfg(target_os = "linux")]
    {
        // The unit this command itself runs in never exempts a pid from refusal's
        // mirror image: the host's own service must not shield a leftover.
        let own = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|s| crate::scan::service_unit(&s));
        for (&pid, p) in t.iter_mut() {
            p.service = crate::scan::unless_own(
                std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
                    .ok()
                    .and_then(|s| crate::scan::service_unit(&s)),
                own.as_deref(),
            );
        }
    }
    #[cfg(target_os = "macos")]
    {
        let units = std::process::Command::new("launchctl")
            .arg("list")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| crate::scan::launchd_units(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        for (&pid, p) in t.iter_mut() {
            p.service = units.get(&pid).cloned();
        }
    }
    for (&pid, p) in t.iter_mut() {
        if p.name == "agent-fleet" {
            p.args = crate::scan::args_of(pid).ok().flatten();
        }
    }
    Ok(t)
}

/// `cmd` run to the end, or its whole process group killed after `limit`: the direct child
/// alone is never the whole story — a script's children outlive it and reparent to init, the
/// orphan a timed-out tool call used to leave (#230). `cmd` gets `kill_on_drop` and its own
/// process group (`process_group(0)`), and whatever stdio `.output()` would set.
pub async fn limited(
    mut cmd: tokio::process::Command,
    limit: std::time::Duration,
) -> Result<std::process::Output> {
    cmd.process_group(0);
    run(cmd, limit, true).await
}

/// `limited`, but each of the child's stdout and stderr is truncated at `cap` bytes: a
/// runaway writer cannot fill the host's memory.
pub async fn limited_cap(
    mut cmd: tokio::process::Command,
    limit: std::time::Duration,
    cap: u64,
) -> Result<std::process::Output> {
    use tokio::io::AsyncReadExt;
    cmd.process_group(0);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    cmd.kill_on_drop(true);
    let mut child = cmd.spawn().context("spawn")?;
    let pid = child.id();
    let collect = async {
        let mut stdout = child.stdout.take().unwrap().take(cap);
        let mut stderr = child.stderr.take().unwrap().take(cap);
        let (mut o, mut e) = (Vec::new(), Vec::new());
        let (ro, re) = tokio::join!(stdout.read_to_end(&mut o), stderr.read_to_end(&mut e));
        ro.context("stdout")?;
        re.context("stderr")?;
        let status = child.wait().await.context("wait")?;
        Ok(std::process::Output {
            status,
            stdout: o,
            stderr: e,
        })
    };
    match tokio::time::timeout(limit, collect).await {
        Ok(out) => out,
        Err(_) => {
            if let Some(pid) = pid {
                // SAFETY: kill only sends a signal; the negative pid is the child's own
                // process group, never another tree's.
                unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
            }
            bail!(
                "timed out after {}s, its process group killed",
                limit.as_secs()
            )
        }
    }
}

/// `limited`, but the child shares the caller's process group — the `retire` hook, which
/// holds the retire lock's fd: in its own group a signal sent to the caller's group (a
/// Ctrl-C, a group kill) would leave it running and holding the lock. A timeout then kills
/// the child alone — `kill_on_drop` — since there is no group of its own to killpg.
pub async fn limited_in_group(
    cmd: tokio::process::Command,
    limit: std::time::Duration,
) -> Result<std::process::Output> {
    run(cmd, limit, false).await
}

async fn run(
    mut cmd: tokio::process::Command,
    limit: std::time::Duration,
    grouped: bool,
) -> Result<std::process::Output> {
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    cmd.kill_on_drop(true);
    let child = cmd.spawn().context("spawn")?;
    let pid = child.id();
    match tokio::time::timeout(limit, child.wait_with_output()).await {
        Ok(out) => Ok(out.context("wait")?),
        Err(_) => {
            if grouped && let Some(pid) = pid {
                // SAFETY: kill only sends a signal; the negative pid is the child's own
                // process group, never another tree's.
                unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
            }
            bail!(
                "timed out after {}s, {} killed",
                limit.as_secs(),
                if grouped {
                    "its process group"
                } else {
                    "the child"
                }
            )
        }
    }
}

pub fn parse_ps(s: &str) -> Table {
    s.lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let pid = f.next()?.parse().ok()?;
            let ppid = f.next()?.parse().ok()?;
            let comm = f.collect::<Vec<_>>().join(" ");
            // macOS gives a path, and a login shell is `-zsh`.
            let name = comm.rsplit('/').next()?.trim_start_matches('-').to_string();
            Some((
                pid,
                Proc {
                    ppid,
                    name,
                    args: None,
                    service: None,
                },
            ))
        })
        .collect()
}

fn name(t: &Table, pid: u32) -> &str {
    t.get(&pid).map_or("?", |p| p.name.as_str())
}

fn parent(t: &Table, pid: u32) -> Option<u32> {
    t.get(&pid).map(|p| p.ppid).filter(|&p| p != pid && p > 0)
}

/// Parent, grandparent… up to the root. Bounded, so a cycle in a racy table cannot hang it.
fn ancestors(t: &Table, pid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let mut at = pid;
    while let Some(p) = parent(t, at) {
        if out.contains(&p) || out.len() > 512 {
            break;
        }
        out.push(p);
        at = p;
    }
    out
}

fn is_mux(t: &Table, pid: u32) -> bool {
    MUX.contains(&name(t, pid))
}

/// A shell a multiplexer opened for a pane.
fn is_pane(t: &Table, pid: u32) -> bool {
    parent(t, pid).is_some_and(|p| is_mux(t, p))
}

/// An agent: a known agent program, or whatever a pane's shell runs.
fn is_agent(t: &Table, pid: u32) -> bool {
    AGENTS.contains(&name(t, pid)) || parent(t, pid).is_some_and(|p| is_pane(t, p))
}

/// The agent whose process tree holds `pid`: its nearest agent ancestor.
fn agent_of(t: &Table, pid: u32) -> Option<u32> {
    ancestors(t, pid).into_iter().find(|&a| is_agent(t, a))
}

/// The command `pid` is part of: the shell an agent runs it in (`pid` or its nearest ancestor
/// right under an agent); `None` when no agent is above it.
pub fn command_of(t: &Table, pid: u32) -> Option<u32> {
    std::iter::once(pid)
        .chain(ancestors(t, pid))
        .find(|&p| parent(t, p).is_some_and(|a| is_agent(t, a)))
}

/// Why no caller may ever signal `pid`: an agent, a pane, a multiplexer or daemon, or anything
/// above one. What the watch reports hung must pass this, or its own `kill` line is refused.
pub fn never_killable(t: &Table, pid: u32) -> Option<String> {
    protected(t, 0, pid)
}
/// Why `pid` must never be signalled by `me`, if it must not.
fn protected(t: &Table, me: u32, pid: u32) -> Option<String> {
    let what = |p: u32| -> Option<&'static str> {
        if is_mux(t, p) {
            Some("a terminal multiplexer")
        } else if is_pane(t, p) {
            Some("a multiplexer pane's shell")
        } else if is_agent(t, p) {
            Some("an agent")
        } else if name(t, p) == "agent-fleet" && p != me && !stray_host(t, p) {
            Some("an agent-fleet daemon")
        } else {
            None
        }
    };
    if pid <= 1 {
        return Some(format!("pid {pid} is the system's"));
    }
    if pid == me {
        return Some("that is this command".into());
    }
    if ancestors(t, me).contains(&pid) {
        let chain: Vec<&str> = ancestors(t, me)
            .into_iter()
            .take_while(|&a| a != pid)
            .chain([pid])
            .map(|a| name(t, a))
            .collect();
        return Some(format!(
            "pid {pid} ({}) is your own ancestor ({}): killing it kills you",
            name(t, pid),
            chain.join(" → ")
        ));
    }
    if let Some(w) = what(pid) {
        return Some(format!("pid {pid} ({}) is {w}", name(t, pid)));
    }
    if let Some(unit) = t.get(&pid).and_then(|x| x.service.as_deref()) {
        return Some(format!(
            "pid {pid} ({}) is service-managed by {unit}",
            name(t, pid)
        ));
    }
    t.keys()
        .copied()
        .filter(|&p| what(p).is_some())
        .find_map(|p| {
            ancestors(t, p).contains(&pid).then(|| {
                format!(
                    "pid {pid} ({}) is an ancestor of {} {p} ({})",
                    name(t, pid),
                    what(p).unwrap_or_default(),
                    name(t, p)
                )
            })
        })
}

/// Whether `me` may signal `pid`. `proved(foreign)` asks whether the log proves `pid` may go:
/// outside every agent's tree (`foreign` false) an orphan doctor proved or a hung report
/// counts; inside another agent's tree (`foreign` true) only a hung report does.
#[cfg(test)]
fn judge(
    t: &Table,
    me: u32,
    pid: u32,
    proved: impl Fn(bool) -> bool,
) -> std::result::Result<(), String> {
    judge_in(t, me, pid, proved, &Homes::default(), &|_| None)
}

/// Why `pid` is never signalled when it or an ancestor is an ssh ControlMaster: the master and
/// its ProxyCommand serve every session on its socket, a remote bridge included, though init is
/// the master's parent. `args` reads a pid's argv (`scan::args_of`); one it cannot read refuses.
pub fn ssh_master_refusal(
    t: &Table,
    pid: u32,
    args: &dyn Fn(u32) -> std::result::Result<Option<String>, String>,
) -> Option<String> {
    for p in std::iter::once(pid).chain(ancestors(t, pid)) {
        match args(p) {
            Err(e) => {
                return Some(format!(
                    "pid {pid}: the argv of {p} is unreadable ({e}), so it may be an ssh \
                     ControlMaster's"
                ));
            }
            Ok(a) if crate::scan::ssh_master(a.as_deref()) => {
                let what = if p == pid {
                    "is".to_string()
                } else {
                    format!("runs under {p}, which is")
                };
                return Some(format!(
                    "pid {pid} ({}) {what} an ssh ControlMaster: killing it cuts every session \
                     on its socket",
                    name(t, pid)
                ));
            }
            Ok(_) => {}
        }
    }
    None
}

/// An orphan: its parent is init, or a user's service manager.
fn is_orphan(t: &Table, pid: u32) -> bool {
    t.get(&pid).is_some_and(|p| {
        p.ppid == 1 || (p.ppid > 1 && matches!(name(t, p.ppid), "systemd" | "launchd"))
    })
}

fn inside(dir: &str, root: &str) -> bool {
    dir == root || dir.strip_prefix(root).is_some_and(|r| r.starts_with('/'))
}

/// Where the fleet assigned agents to work (their spawn worktrees, or where their host first saw a
/// hand-started one), never where the caller or its pane stands now: a caller that `cd`s
/// into another agent's worktree gains nothing.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Homes {
    /// The caller's recorded worktree; `None` fails closed.
    pub mine: Option<String>,
    /// Worktrees recorded for other agents.
    pub others: Vec<String>,
    /// Trees on this host the caller holds besides `mine` (`held_trees`): a process whose
    /// cwd is in one is the caller's own, whatever its ancestry (a job it started over ssh).
    pub held: Vec<String>,
    /// Login shells on this host (`login_shells`): a person's session, never held ground.
    pub sessions: Vec<u32>,
    /// Pids attribution gives the caller (#224/#449): its env-marked processes, its
    /// `run --detach` groups' members, and everything under either — its detached jobs
    /// wherever they reparented, and the leftovers of a tree it killed (#143).
    pub marked: std::collections::HashSet<u32>,
    /// The caller's declared role: a domain-lead or the root-coordinator may kill a proven
    /// orphan whose cwd is in no worktree recorded for another agent, as `keep` already allows.
    pub level: Option<crate::event::Level>,
}

/// Every login shell here: argv[0] starts with `-` (`-bash`, `-zsh`), as sshd and terminals
/// start one for a person. `ps`'s `comm` drops the dash on Linux, so argv is read.
pub fn login_shells() -> Result<Vec<u32>> {
    let out = std::process::Command::new("ps")
        .args(["-A", "-ww", "-o", "pid=", "-o", "args="])
        .output()
        .context("run ps")?;
    if !out.status.success() {
        bail!("ps failed: {}", String::from_utf8_lossy(&out.stderr));
    }
    Ok(parse_logins(&String::from_utf8_lossy(&out.stdout)))
}

fn parse_logins(s: &str) -> Vec<u32> {
    s.lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let pid = f.next()?.parse().ok()?;
            f.next()?.starts_with('-').then_some(pid)
        })
        .collect()
}

/// The trees among `trees` (this host's linked worktrees) that `me` holds: one whose spawn
/// record or marker names `me` (`recorded`), or, with no record or marker, one under herdr's
/// worktree dir `herdr_root` named for `me`'s short name and for no other of the `live`
/// agents, on any host (`scan::owner_name`, as #317 decided for orphans).
pub fn held_trees(
    me: &str,
    trees: &[String],
    recorded: &dyn Fn(&str) -> Option<String>,
    herdr_root: Option<&str>,
    live: &[&str],
) -> Vec<String> {
    let short = |id: &str| id.rsplit('/').next().unwrap_or(id).to_string();
    let names: Vec<String> = live.iter().map(|id| short(id)).collect();
    let mine = short(me);
    trees
        .iter()
        .filter(|t| match recorded(t) {
            Some(owner) => owner == me,
            None => {
                live.contains(&me)
                    && herdr_root.is_some_and(|r| inside(t, r) && t.as_str() != r)
                    && std::path::Path::new(t.as_str())
                        .file_name()
                        .and_then(|f| f.to_str())
                        .and_then(|dir| {
                            crate::scan::owner_name(dir, names.iter().map(String::as_str))
                        })
                        == Some(mine.as_str())
            }
        })
        .cloned()
        .collect()
}

/// The trees among `trees` (this host's linked worktrees) that no spawn record or marker gives to
/// anyone (`recorded`) and whose directory name gives to `me`, or to an agent `me` leads (`leads`),
/// through `named` (`cache::tree_owner`: full or compact name, any host, up or down): a gate tree
/// the agent's job over ssh left here. Another agent's tree on this host still wins (`held_in`).
pub fn named_trees(
    me: &str,
    trees: &[String],
    recorded: &dyn Fn(&str) -> Option<String>,
    named: &dyn Fn(&str) -> Option<String>,
    leads: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    trees
        .iter()
        .filter(|t| recorded(t).is_none())
        .filter(|t| named(t).is_some_and(|o| o == me || leads(&o)))
        .cloned()
        .collect()
}

/// Whether `pid` is, or runs under, a person's session: a login shell (`-bash`, `-zsh`: what
/// sshd or a terminal starts for someone who logs in) or a `tmux`/`screen` server. An agent's
/// remote job is `ssh host cmd`, a non-login shell; a held tree never makes a person's shell,
/// or what they run in it, the agent's.
fn interactive(t: &Table, pid: u32, sessions: &[u32]) -> bool {
    std::iter::once(pid)
        .chain(ancestors(t, pid))
        .any(|p| sessions.contains(&p) || matches!(name(t, p), "tmux" | "screen"))
}

/// The held tree (`Homes::held`) a cwd lies in, the deepest; None when it lies in none, or
/// when another agent's recorded tree holds it at the same depth or deeper.
pub fn held_in(homes: &Homes, at: Option<&str>) -> Option<String> {
    let at = at?;
    let tree = homes
        .held
        .iter()
        .filter(|h| inside(at, h))
        .max_by_key(|h| h.len())?;
    (!homes
        .others
        .iter()
        .any(|o| inside(at, o) && o.len() >= tree.len()))
    .then(|| tree.clone())
}

/// The worktree a recorded agent cwd lies in: the longest of `worktrees` containing it.
fn home_in<'a>(cwd: &str, worktrees: &'a [String]) -> Option<&'a String> {
    worktrees
        .iter()
        .filter(|w| inside(cwd, w))
        .max_by_key(|w| w.len())
}

/// `agents` are (id, assigned worktree, in-place) on this host; `worktrees` the paths the
/// fleet knows here, `mains` those of them that are a repository's main checkout. A main
/// checkout is never the caller's root except when its `--in-place` spawn recorded that checkout
/// as its home; otherwise its processes may be the human's (as in `doctor::killable`). The same
/// rule holds in `others`: a hand-started agent first seen in a main checkout claims nothing
/// there, so a lead can still kill a proven orphan in it (#358); a live `--in-place` agent still
/// protects its checkout. Another agent's assigned path that no fleet-known tree holds yet
/// counts in `others`, as `tree_owner` already rules for `keep`.
pub fn homes(
    me: &str,
    agents: &[(String, Option<String>, bool)],
    worktrees: &[String],
    mains: &[String],
) -> Homes {
    let home = |cwd: &Option<String>| cwd.as_deref().and_then(|c| home_in(c, worktrees)).cloned();
    Homes {
        held: Vec::new(),
        sessions: Vec::new(),
        marked: std::collections::HashSet::new(),
        level: None,
        mine: agents
            .iter()
            .find(|(id, _, _)| id == me)
            .and_then(|(_, c, in_place)| home(c).filter(|w| *in_place || !mains.contains(w))),
        others: agents
            .iter()
            .filter(|(id, _, _)| id != me)
            .filter_map(|(_, c, in_place)| match home(c) {
                Some(w) => (*in_place || !mains.contains(&w)).then_some(w),
                None => c.clone(),
            })
            .collect(),
    }
}

/// `homes` over paths as the disk reports them. `worktrees` are this host's (path, repo)
/// pairs as the state stores them; every tree and assigned cwd is resolved through
/// `scan::real` before the match, and a tree counts as a main checkout when its resolved
/// path is its resolved repo — a symlinked stored path and a process cwd that spell the
/// same place differently still meet, or `home_in` finds no tree and neither the
/// main-checkout rule nor the caller's own root ever fires (#360).
pub fn homes_real(
    me: &str,
    agents: &[(String, Option<String>, bool)],
    worktrees: &[(String, String)],
) -> Homes {
    let real = |p: &String| crate::scan::real(p);
    let trees: Vec<String> = worktrees.iter().map(|(p, _)| real(p)).collect();
    let mains: Vec<String> = worktrees
        .iter()
        .filter(|(p, r)| real(p) == real(r))
        .map(|(p, _)| real(p))
        .collect();
    let agents: Vec<(String, Option<String>, bool)> = agents
        .iter()
        .map(|(id, w, in_place)| (id.clone(), w.as_ref().map(real), *in_place))
        .collect();
    homes(me, &agents, &trees, &mains)
}

/// Which agent a path belongs to: the one whose worktree is the deepest to contain it.
/// `assigned` are (agent id, recorded path) on this host as `State::assigned_worktrees`
/// reports them — a spawn's worktree root or a hand-started agent's first-seen cwd —
/// resolved to a tree through `worktrees`, the fleet-known roots, when one holds it.
pub fn tree_owner(
    assigned: &[(String, Option<String>)],
    worktrees: &[String],
    at: &str,
) -> Option<String> {
    assigned
        .iter()
        .filter_map(|(id, w)| {
            let w = w.as_deref()?;
            let root = home_in(w, worktrees).map_or(w, String::as_str);
            inside(at, root).then_some((root.len(), id))
        })
        .max_by_key(|(n, _)| *n)
        .map(|(_, id)| id.clone())
}

/// A keep's writer and owner must be agents the hub knows (`known`: up in this instance),
/// on any host: an agent whose pane is on another host keeps the job it started here over ssh
/// (#328). Who may keep what is `keep_owner`'s to decide.
pub fn keep_parties(
    me: &str,
    owner: &str,
    known: &dyn Fn(&str) -> bool,
) -> std::result::Result<(), String> {
    if !known(me) {
        return Err(format!(
            "{me} is no agent the hub knows up; who is keeping?"
        ));
    }
    if !known(owner) {
        return Err(format!(
            "the keep's owner {owner} is no agent the hub knows up"
        ));
    }
    Ok(())
}

/// Why a kill of a pid that no longer exists is refused: nothing was there to kill.
pub const GONE: &str = "no such process";

/// The agent a `keep` names as the process's owner. An owned pid keeps the worktree rule:
/// only its owner or a lead may keep it, and `--for` has no meaning there. A pid no
/// worktree owns is recorded for `--for` or, by default, the caller itself — but only the
/// named agent itself, a domain-lead or the root-coordinator may write that keep. `me_level`
/// is the caller's declared `agent.role` level, `is_lead_of` the owner's chain.
pub fn keep_owner(
    pid: u32,
    owner: Option<String>,
    for_agent: Option<&str>,
    me: &str,
    me_level: Option<crate::event::Level>,
    is_lead_of: impl Fn(&str) -> bool,
) -> std::result::Result<String, String> {
    use crate::event::Level;
    match owner {
        Some(owner) => {
            if let Some(named) = for_agent {
                return Err(format!(
                    "--for {named} names an owner only for a process no worktree owns; \
                     pid {pid} belongs to {owner}"
                ));
            }
            if me == owner || is_lead_of(&owner) {
                Ok(owner)
            } else {
                Err(format!(
                    "pid {pid} belongs to {owner}; only it or its lead may keep it"
                ))
            }
        }
        None => {
            let named = for_agent.unwrap_or(me);
            let standing = matches!(me_level, Some(Level::DomainLead | Level::RootCoordinator));
            if named == me || standing {
                Ok(named.to_string())
            } else {
                Err(format!(
                    "pid {pid} is owned by no worktree; only {named} itself, a domain-lead \
                     or the root-coordinator may keep it"
                ))
            }
        }
    }
}

/// Whether the orphan tree rooted at `proof` belongs in the caller's recorded worktree.
/// `pid` is the process the caller named; the proof may be that pid or one of its ancestors.
fn orphan_in_worktree(
    t: &Table,
    pid: u32,
    proof: u32,
    homes: &Homes,
    cwd: &dyn Fn(u32) -> Option<String>,
) -> std::result::Result<(), String> {
    let at = cwd(proof);
    let relation = if proof == pid {
        "it is an orphan".to_string()
    } else {
        format!("it descends from orphan {proof} ({})", name(t, proof))
    };
    let root = homes.mine.as_deref();
    let at = at.as_deref();
    if let Some(o) = at.and_then(|at| {
        homes
            .others
            .iter()
            .find(|o| Some(o.as_str()) != root && inside(at, o))
    }) {
        let what = if proof == pid {
            format!("is an orphan in {o}")
        } else {
            format!("descends from orphan {proof} ({}) in {o}", name(t, proof))
        };
        return Err(format!(
            "pid {pid} ({}) {what}, a worktree recorded for another agent",
            name(t, pid)
        ));
    }
    if let (Some(root), Some(at)) = (root, at)
        && inside(at, root)
    {
        return Ok(());
    }
    let lead = matches!(
        homes.level,
        Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
    );
    if lead && at.is_some() {
        return Ok(());
    }
    if at.is_none() {
        return Err(if proof == pid {
            format!(
                "pid {pid} ({}) is not yours: an orphan whose working directory is unknown",
                name(t, pid)
            )
        } else {
            format!(
                "pid {pid} ({}) is not yours: orphan {proof} ({}) has an unknown working directory",
                name(t, pid),
                name(t, proof)
            )
        });
    }
    let Some(root) = root else {
        return Err(format!(
            "pid {pid} ({}) is not yours: {relation}, but the fleet records no \
             worktree for you to attribute it to",
            name(t, pid)
        ));
    };
    let what = if proof == pid {
        "an orphan".to_string()
    } else {
        format!("in the tree of orphan {proof} ({})", name(t, proof))
    };
    Err(format!(
        "pid {pid} ({}) is not yours: {what} outside your worktree {root}",
        name(t, pid)
    ))
}

/// `judge`, plus the caller's recorded worktree (`homes`) and a working-directory lookup: a dev server the
/// agent backgrounded outlives its Bash shell and is adopted by init, so no ancestry ties it to
/// the agent any more; an orphan tree whose root's cwd is inside `tree` still is the caller's.
pub fn judge_in(
    t: &Table,
    me: u32,
    pid: u32,
    proved: impl Fn(bool) -> bool,
    homes: &Homes,
    cwd: &dyn Fn(u32) -> Option<String>,
) -> std::result::Result<(), String> {
    if !t.contains_key(&pid) {
        return Err(format!("pid {pid}: {GONE}"));
    }
    if let Some(why) = protected(t, me, pid) {
        return Err(why);
    }
    let mine = agent_of(t, me);
    // Outside any agent (a person's shell, ssh), what that shell started is the caller's own.
    let shell = parent(t, me).filter(|_| mine.is_none());
    match agent_of(t, pid) {
        Some(a) if Some(a) == mine => Ok(()),
        Some(_) if proved(true) => Ok(()),
        Some(a) => Err(format!(
            "pid {pid} ({}) belongs to another agent's process tree: {} {a}",
            name(t, pid),
            name(t, a)
        )),
        None if shell.is_some_and(|sh| ancestors(t, pid).contains(&sh)) => Ok(()),
        None if proved(false) => Ok(()),
        None if !interactive(t, pid, &homes.sessions)
            && (held_in(homes, cwd(pid).as_deref()).is_some() || homes.marked.contains(&pid)) =>
        {
            Ok(())
        }
        None => {
            let orphan = std::iter::once(pid)
                .chain(ancestors(t, pid))
                .find(|&p| is_orphan(t, p));
            let Some(proof) = orphan else {
                return Err(format!(
                    "pid {pid} ({}) is not yours: no process of yours started it, doctor has not \
                     proved it an orphan and the watch has not reported it hung",
                    name(t, pid)
                ));
            };
            orphan_in_worktree(t, pid, proof, homes, cwd)
        }
    }
}

/// The words of each simple command in a shell line, roughly: quotes group words, separators
/// (`;` `&` `|` newline, parentheses, backticks) split commands.
/// The `EOF` of `<<EOF`, `<<-EOF`, `<< EOF` or `cat<<EOF` — the word is already unquoted.
/// `<<<` (here-string) has no body, and `<<` inside a quoted word is not a redirect.
fn heredoc_marker(w: &str) -> Option<Option<String>> {
    let i = w.find("<<")?;
    let rest = &w[i + 2..];
    if rest.starts_with('<') || rest.starts_with(' ') {
        return None;
    }
    let rest = rest.strip_prefix('-').unwrap_or(rest);
    if rest.is_empty() {
        Some(None) // `<< EOF`: the delimiter is the next word
    } else if rest
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'|'))
    {
        Some(Some(rest.to_string()))
    } else {
        None
    }
}

fn commands(line: &str) -> Vec<Vec<String>> {
    let (mut cmds, mut cmd, mut word) = (Vec::new(), Vec::new(), String::new());
    let mut quoted = false;
    // Heredoc delimiters queued by `<<` markers; while set, whole lines are body, not commands.
    let mut heredoc: std::collections::VecDeque<String> = Default::default();
    let mut chars = line.chars().peekable();
    let end_word = |cmd: &mut Vec<String>, word: &mut String, quoted: &mut bool| {
        if !word.is_empty() || *quoted {
            cmd.push(std::mem::take(word));
        }
        *quoted = false;
    };
    loop {
        if let Some(d) = heredoc.front() {
            // The whole line is heredoc body (or the delimiter that ends it).
            let mut l = String::new();
            for c in chars.by_ref() {
                if c == '\n' {
                    break;
                }
                l.push(c);
            }
            if l.trim_start_matches('\t') == *d {
                heredoc.pop_front();
            }
            continue;
        }
        let Some(c) = chars.next() else {
            break;
        };
        match c {
            '\'' => {
                quoted = true;
                for c in chars.by_ref() {
                    if c == '\'' {
                        break;
                    }
                    word.push(c);
                }
            }
            '"' => {
                quoted = true;
                while let Some(c) = chars.next() {
                    match c {
                        '"' => break,
                        '\\' => word.extend(chars.next()),
                        _ => word.push(c),
                    }
                }
            }
            '\\' => word.extend(chars.next()),
            ' ' | '\t' => end_word(&mut cmd, &mut word, &mut quoted),
            ';' | '&' | '|' | '\n' | '(' | ')' | '`' | '{' | '}' => {
                if c == '(' && word == "$" {
                    word.clear();
                }
                end_word(&mut cmd, &mut word, &mut quoted);
                if !cmd.is_empty() {
                    let mut it = cmd
                        .iter()
                        .skip_while(|w| !matches!(heredoc_marker(w), Some(Some(_)) | Some(None)));
                    while let Some(w) = it.next() {
                        match heredoc_marker(w) {
                            Some(Some(d)) => heredoc.push_back(d),
                            Some(None) => {
                                if let Some(n) = it.next() {
                                    heredoc.push_back(n.clone());
                                }
                            }
                            _ => {}
                        }
                    }
                    cmds.push(std::mem::take(&mut cmd));
                }
            }
            _ => word.push(c),
        }
    }
    end_word(&mut cmd, &mut word, &mut quoted);
    if !cmd.is_empty() {
        cmds.push(cmd);
    }
    cmds
}

const KILLERS: &[&str] = &["kill", "pkill", "killall"];
/// Wrapper options that take the next word as their value, per wrapper (`sudo -n` is a flag,
/// `nice -n 5` takes one).
fn value_opts(wrapper: &str) -> &'static [&'static str] {
    match wrapper {
        "timeout" => &["-k", "-s"],
        "nice" => &["-n"],
        "exec" => &["-a"],
        "sudo" | "doas" => &["-u", "-g", "-h", "-p", "-C"],
        "env" => &["-u", "-S", "-C"],
        "stdbuf" => &["-i", "-o", "-e"],
        "xargs" => &["-n", "-s", "-P", "-I", "-i", "-L", "-d"],
        _ => &[],
    }
}

/// `timeout`'s duration: `10`, `10.5s`, `2m`, `1h`, `1d`.
fn is_duration(w: &str) -> bool {
    let (num, unit) = w
        .find(|c: char| c.is_ascii_alphabetic())
        .map_or((w, ""), |i| w.split_at(i));
    !num.is_empty() && num.parse::<f64>().is_ok() && matches!(unit, "" | "s" | "m" | "h" | "d")
}
/// Words that run the command after them.
const WRAPPERS: &[&str] = &[
    "sudo", "doas", "nohup", "command", "builtin", "exec", "env", "nice", "setsid", "time",
    "timeout", "xargs", "stdbuf", "then", "do", "else", "if", "elif", "while", "until", "!",
];
const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh", "fish"];

fn base(w: &str) -> &str {
    w.rsplit('/').next().unwrap_or(w)
}

fn is_assignment(w: &str) -> bool {
    w.split_once('=').is_some_and(|(k, _)| {
        !k.is_empty()
            && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !k.starts_with(|c: char| c.is_ascii_digit())
    })
}

/// Each simple command in `line` gets `hit` on its argv stripped of assignments and wrappers, and
/// whether it runs on another machine (inside `ssh <host>`);
/// `hit` also sees what `sh -c`, `eval`, `ssh <host>` and `find -exec` hide inside, recursed 4
/// deep. Best effort, not a sandbox: it guards against a slip.
fn scan_cmds<T>(
    line: &str,
    depth: u32,
    remote: bool,
    hit: &impl Fn(&[String], bool) -> Option<T>,
) -> Option<T> {
    if depth > 4 {
        return None;
    }
    for words in commands(line) {
        let mut w: &[String] = &words;
        loop {
            match w.first().map(|s| base(s)) {
                Some(f) if is_assignment(f) => w = &w[1..],
                // `command -v|-V` asks where a program lives; it runs nothing.
                Some("command") if matches!(w.get(1).map(String::as_str), Some("-v" | "-V")) => {
                    break;
                }
                Some(f) if WRAPPERS.contains(&f) => {
                    let opts = value_opts(f);
                    w = &w[1..];
                    while let Some(a) = w.first() {
                        if a.starts_with('-') {
                            // Options that take a value lose it too: `sudo -u bob`, `exec -a x`,
                            // `env -u FOO`, `timeout -k 2`.
                            w = &w[if opts.contains(&a.as_str()) { 2 } else { 1 }.min(w.len())..];
                        } else if is_assignment(a) || a.parse::<f64>().is_ok() || is_duration(a) {
                            w = &w[1..];
                        } else {
                            break;
                        }
                    }
                }
                _ => break,
            }
        }
        let Some(first) = w.first().map(|s| base(s)) else {
            continue;
        };
        if let Some(found) = hit(w, remote) {
            return Some(found);
        }
        let inner: Vec<String> = if SHELLS.contains(&first) {
            w.iter()
                .position(|a| a.starts_with('-') && !a.starts_with("--") && a.contains('c'))
                .and_then(|i| w.get(i + 1))
                .into_iter()
                .cloned()
                .collect()
        } else if first == "eval" {
            vec![w[1..].join(" ")]
        } else if first == "ssh" {
            let mut i = 1;
            while let Some(a) = w.get(i).filter(|a| a.starts_with('-')) {
                let takes = a.len() == 2 && "bcDEeFIiJLlmOopQRSWw".contains(&a[1..]);
                i += if takes { 2 } else { 1 };
            }
            vec![w.get(i + 1..).unwrap_or_default().join(" ")]
        } else {
            w.iter()
                .enumerate()
                .filter(|(_, a)| matches!(a.as_str(), "-exec" | "-execdir" | "-ok"))
                .map(|(i, _)| w[i + 1..].join(" "))
                .collect()
        };
        let remote = remote || first == "ssh";
        if let Some(found) = inner
            .iter()
            .find_map(|s| scan_cmds(s, depth + 1, remote, hit))
        {
            return Some(found);
        }
    }
    None
}

/// The first raw kill in a shell line: `kill`, `pkill` or `killall` run as a command, also behind
/// `sudo`/`xargs`/`timeout`…, inside `sh -c`, `eval`, `find -exec` and `ssh <host> …`. `kill -0`
/// and `kill -l` signal nothing and pass.
pub fn raw_kill(line: &str) -> Option<String> {
    scan_cmds(line, 0, false, &|w: &[String], _| {
        let first = base(&w[0]);
        let harmless = first == "kill"
            && w.get(1)
                .is_some_and(|a| matches!(a.as_str(), "-0" | "-l" | "-L"));
        (KILLERS.contains(&first) && !harmless).then(|| w.join(" "))
    })
}

/// The read-only and admin forms of an agent program — anything else starts a session.
fn agent_admin(args: &[String]) -> bool {
    match args {
        [] => false,
        [f] => matches!(
            f.as_str(),
            "--version" | "-V" | "-v" | "version" | "--help" | "-h" | "help" | "doctor" | "models"
        ),
        [f, r, ..] => match f.as_str() {
            "doctor" | "models" => true,
            "auth" => r == "status",
            "mcp" => r == "list" || r == "get",
            "update" => r == "--check",
            _ => false,
        },
    }
}

/// A one-shot run that answers and exits: `claude -p|--print …`, `codex exec …`, `agy -p|--print|--prompt …`.
fn agent_oneshot(w: &[String]) -> bool {
    match base(&w[0]) {
        "claude" => w[1..].iter().any(|a| a == "-p" || a == "--print"),
        "codex" => first_arg(&w[1..]).is_some_and(|a| a == "exec"),
        "agy" => w[1..]
            .iter()
            .any(|a| matches!(a.as_str(), "-p" | "--print" | "--prompt")),
        _ => false,
    }
}

/// `npx`/`bunx`/`pnpm|bun|yarn dlx` running an agent package still starts it outside herdr.
fn agent_pkg(w: &[String]) -> bool {
    let known = |pkg: Option<&String>| {
        pkg.is_some_and(|p| {
            let name = match p.rfind('@') {
                Some(i) if i > 0 => &p[..i],
                _ => p.as_str(),
            };
            matches!(name, "@anthropic-ai/claude-code" | "@openai/codex")
        })
    };
    match base(&w[0]) {
        "npx" | "bunx" | "pnpx" => known(first_arg(&w[1..])),
        "pnpm" | "bun" | "yarn" => {
            w.get(1).is_some_and(|s| s == "dlx") && known(first_arg(&w[2..]))
        }
        _ => false,
    }
}

/// The first word that is not an option.
fn first_arg(w: &[String]) -> Option<&String> {
    w.iter().find(|a| !a.starts_with('-'))
}

/// A command that starts an agent program outside herdr — `claude`, `devin`, `codex` or `agy` run for a
/// session, or an agent package via npx/bunx/dlx, wherever it hides. `herdr agent start` and the
/// admin forms pass, and so do one-shot runs from a caller that is itself in herdr.
pub fn agent_start(line: &str, in_herdr: bool) -> Option<String> {
    scan_cmds(line, 0, false, &|w: &[String], _| {
        let program = AGENTS.contains(&base(&w[0]))
            && !agent_admin(&w[1..])
            && !(in_herdr && agent_oneshot(w));
        (program || agent_pkg(w)).then(|| w.join(" "))
    })
}

pub const HOOK_REFUSAL: &str = "agent-fleet: raw kill, pkill and killall are blocked for fleet agents. \
Use `agent-fleet kill <pid>...` (find pids with pgrep): it refuses agents, their panes and \
everything above them, your own ancestors and other agents' processes, and kills your own \
processes, the orphans `agent-fleet doctor` proved and the processes the watch reported hung, TERM then KILL. `kill -0` passes.";

pub const UNMANAGED_REFUSAL: &str = "agent-fleet: every agent runs in herdr. Spawn one with \
`agent-fleet spawn <owner/repo>#<issue>`, or start it in a pane with \
`herdr agent start <name> --kind <program> --pane <pane>`. The read-only and admin forms \
(--version, --help, auth status, doctor, models, mcp list|get, update --check) pass, and so \
do one-shot `claude -p`, `codex exec` and `agy -p` from an agent that is itself in herdr.";

/// The PreToolUse hook for Claude Code and Devin CLI (same format): the tool call on stdin,
/// refused with exit 2 when it is a shell command running a raw kill or starting an agent
/// program outside herdr. Anything it cannot read passes.
pub fn hook(stdin: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(stdin).ok()?;
    // Claude Code's shell tool is `Bash`, Devin CLI's is `exec`; both put the line in `command`.
    if !matches!(v["tool_name"].as_str(), Some("Bash" | "exec")) {
        return None;
    }
    let line = v["tool_input"]["command"].as_str()?;
    if let Some(hit) = raw_kill(line) {
        return Some(format!("{HOOK_REFUSAL}\nBlocked: {hit}"));
    }
    let hit = agent_start(line, crate::pane::in_pane().is_some())?;
    Some(format!("{UNMANAGED_REFUSAL}\nBlocked: {hit}"))
}

/// A herdr command that types into a pane: `pane send-text|send-keys|run` or
/// `agent prompt|send-keys`, with its `--session` and target as written, and its argv joined.
#[derive(Debug, PartialEq)]
pub struct HerdrWrite {
    pub session: Option<String>,
    pub target: String,
    pub cmd: String,
}

/// Every herdr write in a shell line, in order, wherever it hides (as `raw_kill` finds kills).
/// A write to `--current` is the caller's own pane, and one sent to another machine
/// (`--machine`, `--remote`, `ssh <host> herdr …`) is out of this hook's reach: both pass.
pub fn herdr_writes(line: &str) -> Vec<HerdrWrite> {
    let found = std::cell::RefCell::new(Vec::new());
    scan_cmds(line, 0, false, &|w: &[String], remote| {
        if let Some(hit) = (!remote).then(|| herdr_argv(w)).flatten() {
            found.borrow_mut().push(hit);
        }
        None::<()>
    });
    found.into_inner()
}

/// The keys `send-keys` may press in another agent's pane: they repair its input, typing nothing.
const REPAIR_KEYS: &[&str] = &[
    "enter",
    "return",
    "esc",
    "escape",
    "tab",
    "backspace",
    "up",
    "down",
    "left",
    "right",
];

fn herdr_argv(w: &[String]) -> Option<HerdrWrite> {
    if base(&w[0]) != "herdr" {
        return None;
    }
    let mut session = None;
    let mut i = 1;
    while let Some(a) = w.get(i).filter(|a| a.starts_with('-')) {
        if let Some(v) = a.strip_prefix("--session=") {
            session = Some(v.to_string());
        } else if a == "--session" {
            session = w.get(i + 1).cloned();
            i += 1;
        } else if a.starts_with("--machine") || a.starts_with("--remote") {
            return None;
        }
        i += 1;
    }
    let verb = (w.get(i)?.as_str(), w.get(i + 1)?.as_str());
    if !matches!(
        verb,
        ("pane", "send-text" | "send-keys" | "run") | ("agent", "prompt" | "send-keys")
    ) {
        return None;
    }
    // herdr takes these global options after the verb too: `pane send-text p1 x --session s1`.
    let mut tail = Vec::new();
    let mut it = w[i + 2..].iter();
    while let Some(a) = it.next() {
        if let Some(v) = a.strip_prefix("--session=") {
            session = Some(v.to_string());
        } else if a == "--session" {
            session = it.next().cloned();
        } else if a.starts_with("--machine") || a.starts_with("--remote") {
            return None;
        } else {
            tail.push(a);
        }
    }
    let mut rest = tail.into_iter();
    let target = loop {
        let a = rest.next()?;
        match a.as_str() {
            "--current" => return None,
            // The options of these verbs that take a value.
            "--timeout" | "--until" => {
                rest.next();
            }
            _ if !a.starts_with('-') => break a.clone(),
            _ => {}
        }
    };
    // Repairing a terminal's input (a queued message's Enter, a stray dialog's Esc) sends keys
    // and no text: it passes.
    let mut keys = rest.filter(|a| !a.starts_with('-')).peekable();
    if verb.1 == "send-keys"
        && keys.peek().is_some()
        && keys.all(|k| REPAIR_KEYS.contains(&k.to_ascii_lowercase().as_str()))
    {
        return None;
    }
    Some(HerdrWrite {
        session,
        target,
        cmd: w.join(" "),
    })
}

/// The socket of herdr session `target`, from the caller's own: the default session's sits at
/// `<root>/herdr.sock`, a named one's at `<root>/sessions/<name>/herdr.sock`.
pub fn session_socket(
    own: &std::path::Path,
    own_session: &str,
    target: &str,
) -> Option<std::path::PathBuf> {
    if target == own_session {
        return Some(own.to_path_buf());
    }
    let dir = own.parent()?;
    let root = if own_session == "default" {
        dir
    } else {
        dir.parent()?.parent()?
    };
    Some(if target == "default" {
        root.join("herdr.sock")
    } else {
        root.join("sessions").join(target).join("herdr.sock")
    })
}

/// The agent and pane `w` would type into, from herdr's `agent.get` answer for its target, when
/// that pane is not the caller's own (`me`: its session and pane). A pane no agent holds passes.
pub fn pane_holder(
    me: Option<(&str, &str)>,
    w: &HerdrWrite,
    got: &serde_json::Value,
) -> Option<(String, String)> {
    let a = crate::host::running_agent(got)?;
    let pane = a["pane_id"].as_str()?;
    let mine = me.is_some_and(|(session, own)| {
        own == pane && w.session.as_deref().is_none_or(|s| s == session)
    });
    (!mine).then(|| {
        (
            a["name"].as_str().unwrap_or("<agent>").to_string(),
            pane.to_string(),
        )
    })
}

pub fn pane_refusal(w: &HerdrWrite, agent: &str, pane: &str) -> String {
    format!(
        "agent-fleet: typing into another agent's pane is blocked. Tell it instead: \
`agent-fleet tell {agent} TYPE ref \"…\"` (queued, rung on its doorbell and acked when read). \
Your own pane (`--current`) passes, and so does `send-keys` of named keys only, to repair its \
input (`herdr agent send-keys {agent} enter`: {}); a spawn's first prompt comes from the host.\n\
Blocked: {} (agent {agent} holds pane {pane})",
        REPAIR_KEYS.join(" "),
        w.cmd
    )
}

/// The pane half of `hook bash`: the first write in the line into a pane another agent holds,
/// as the pane backend answers `agent.get` (`--session <name>` asks that session). A caller
/// without a session is in the default one. No backend, no answer, or no agent there: the
/// write passes; every lookup together gets a second.
pub async fn herdr_hook(stdin: &str) -> Option<(HerdrWrite, String, String)> {
    let v: serde_json::Value = serde_json::from_str(stdin).ok()?;
    if !matches!(v["tool_name"].as_str(), Some("Bash" | "exec")) {
        return None;
    }
    let writes = herdr_writes(v["tool_input"]["command"].as_str()?);
    if writes.is_empty() {
        return None;
    }
    let in_pane = crate::pane::in_pane()?;
    let session = in_pane.session.as_str();
    let me = Some((session, in_pane.pane.as_str()));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        for w in writes {
            let target = w.session.as_deref().unwrap_or(session);
            // `--session <name>` asks that session's backend: another herdr socket on the
            // same root, the same tmux server under another session name.
            let backend = match (&in_pane.backend, target == session) {
                (crate::pane::Backend::Herdr(own), false) => {
                    match session_socket(own, session, target) {
                        Some(s) => crate::pane::Backend::Herdr(s),
                        None => continue,
                    }
                }
                (b, true) => b.clone(),
                (b, false) => b.with_session(target),
            };
            let params = serde_json::json!({ "target": w.target });
            let Ok(got) = backend.call("agent.get", params).await else {
                continue;
            };
            if let Some((agent, pane)) = pane_holder(me, &w, &got) {
                return Some((w, agent, pane));
            }
        }
        None
    })
    .await
    .ok()?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Level;
    use serde_json::json;

    #[test]
    fn an_ssh_control_master_and_its_proxy_are_never_killable() {
        let t: Table = [
            (
                1,
                Proc {
                    ppid: 0,
                    name: "launchd".into(),
                    args: None,
                    service: None,
                },
            ),
            (
                45,
                Proc {
                    ppid: 1,
                    name: "ssh".into(),
                    args: None,
                    service: None,
                },
            ),
            (
                46,
                Proc {
                    ppid: 45,
                    name: "nc".into(),
                    args: None,
                    service: None,
                },
            ),
            (
                47,
                Proc {
                    ppid: 1,
                    name: "ssh".into(),
                    args: None,
                    service: None,
                },
            ),
        ]
        .into();
        let args = |p: u32| -> std::result::Result<Option<String>, String> {
            Ok(match p {
                45 => Some("ssh: /tmp/cm/a1b2c3 [mux]".into()),
                46 => Some("nc host 22".into()),
                47 => Some("/usr/bin/ssh host true".into()),
                _ => None,
            })
        };
        let why = ssh_master_refusal(&t, 45, &args).unwrap();
        assert!(
            why.contains("pid 45") && why.contains("ControlMaster"),
            "{why}"
        );
        let why = ssh_master_refusal(&t, 46, &args).unwrap();
        assert!(why.contains("pid 46") && why.contains("45"), "{why}");
        assert_eq!(ssh_master_refusal(&t, 47, &args), None);
        // An argv kill cannot read fails closed.
        let blind = |_: u32| -> std::result::Result<Option<String>, String> { Err("ps".into()) };
        assert!(ssh_master_refusal(&t, 47, &blind).is_some());
    }

    /// herdr → pane shell → claude → Bash tool shell → script → agent-fleet kill, a second agent
    /// in another pane, and an unrelated daemon.
    fn fleet() -> Table {
        parse_ps(
            "1 0 /sbin/launchd
             100 1 /opt/homebrew/bin/herdr
             101 100 -zsh
             102 101 /Users/u/.local/bin/claude
             103 102 /bin/zsh
             104 103 bash
             105 104 agent-fleet
             106 102 node
             107 106 sleep
             201 100 -zsh
             202 201 devin-cli
             203 202 xcodebuild
             300 1 postgres
             301 1 agent-fleet
             500 1 herdr
             501 500 zsh",
        )
    }

    const ME: u32 = 105;

    #[test]
    fn the_incident_killing_the_parent_of_your_script_is_refused() {
        let t = fleet();
        for pid in [104, 103, 102] {
            let why = judge(&t, ME, pid, |_| true).unwrap_err();
            assert!(why.contains("your own ancestor"), "{pid}: {why}");
        }
        assert!(
            judge(&t, ME, 102, |_| true)
                .unwrap_err()
                .contains("bash → zsh → claude")
        );
    }

    #[test]
    fn a_stray_host_in_an_agents_tree_is_killable_and_the_real_host_is_not() {
        // #302: an agent's throwaway `timeout 20m target/debug/agent-fleet host …` (108 → 109).
        let mut t = fleet();
        for (pid, ppid, name) in [(108, 103, "timeout"), (109, 108, "agent-fleet")] {
            t.insert(
                pid,
                Proc {
                    ppid,
                    name: name.into(),
                    args: None,
                    service: None,
                },
            );
        }
        let args =
            |t: &mut Table, pid: u32, a: &str| t.get_mut(&pid).unwrap().args = Some(a.into());
        args(
            &mut t,
            109,
            "target/debug/agent-fleet --host-name proof host --repo o/r=/w",
        );
        args(&mut t, 301, "/u/.cargo/bin/agent-fleet host");
        assert!(stray_host(&t, 109));
        assert_eq!(never_killable(&t, 109), None);
        assert_eq!(never_killable(&t, 108), None, "its timeout wrapper too");
        // The supervised host, outside every agent, stays protected.
        assert!(!stray_host(&t, 301));
        assert!(
            never_killable(&t, 301)
                .unwrap()
                .contains("agent-fleet daemon")
        );
        // Any other fleet command in an agent's tree is no stray host.
        args(&mut t, 109, "agent-fleet merge o/r#7 abc");
        assert!(!stray_host(&t, 109));
        assert!(
            never_killable(&t, 108)
                .unwrap()
                .contains("ancestor of an agent-fleet daemon")
        );
        // Once the agent's shell exits, `timeout` is reparented to init: the build path still
        // marks the stray; the installed binary there stays protected.
        args(&mut t, 109, "target/debug/agent-fleet host --repo o/r=/w");
        t.get_mut(&108).unwrap().ppid = 1;
        assert!(stray_host(&t, 109));
        assert_eq!(never_killable(&t, 108), None);
        args(&mut t, 109, "/u/.cargo/bin/agent-fleet host");
        assert!(!stray_host(&t, 109), "no agent above it, not a build");
        // Inside an agent's tree, even the installed binary is a stray.
        t.get_mut(&108).unwrap().ppid = 103;
        assert!(stray_host(&t, 109));
        // An unread argv proves nothing: protected.
        t.get_mut(&109).unwrap().args = None;
        assert!(never_killable(&t, 109).is_some());
        assert_eq!(
            fleet_subcommand("agent-fleet --as=a:b/c/d --hub x host"),
            Some("host")
        );
    }

    #[test]
    fn agents_panes_the_multiplexer_and_daemons_are_refused() {
        let t = fleet();
        for (pid, what) in [
            (100, "your own ancestor"),
            (101, "your own ancestor"),
            (500, "multiplexer"),
            (501, "pane's shell"),
            (201, "pane's shell"),
            (202, "an agent"),
            (301, "daemon"),
            (1, "system"),
            (ME, "this command"),
        ] {
            let why = judge(&t, ME, pid, |_| true).unwrap_err();
            assert!(why.contains(what), "{pid}: {why}");
        }
    }

    #[test]
    fn an_ancestor_of_an_agent_is_refused_even_when_it_is_no_ancestor_of_yours() {
        let mut t = fleet();
        // A wrapper script that started another agent: killing it takes the agent down too.
        t.insert(
            400,
            Proc {
                ppid: 1,
                name: "run-agent.sh".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            401,
            Proc {
                ppid: 400,
                name: "claude".into(),
                args: None,
                service: None,
            },
        );
        let why = judge(&t, ME, 400, |_| true).unwrap_err();
        assert!(why.contains("ancestor of an agent 401"), "{why}");
        t.get_mut(&401).unwrap().name = "agy".into();
        let why = judge(&t, ME, 400, |_| true).unwrap_err();
        assert!(why.contains("ancestor of an agent 401"), "agy: {why}");
    }

    #[test]
    fn a_service_managers_process_is_refused_but_not_what_it_started() {
        let mut t = fleet();
        // 600: a unit's member pid — refused outright, a proof or hung report or not.
        // 601: its child, out of the unit (a scope leaf, or no launchd row of its own):
        // no service protects it; only the ordinary rules do.
        for (pid, ppid, unit) in [(600, 1, Some("x.service")), (601, 600, None)] {
            t.insert(
                pid,
                Proc {
                    ppid,
                    name: "svc".into(),
                    args: None,
                    service: unit.map(str::to_string),
                },
            );
        }
        let why = judge(&t, ME, 600, |_| true).unwrap_err();
        assert!(why.contains("service-managed by x.service"), "{why}");
        assert_eq!(
            judge(&t, ME, 601, |_| true),
            Ok(()),
            "the child is provable and killable: no service protects it"
        );
        let why = judge(&t, ME, 601, |_| false).unwrap_err();
        assert!(!why.contains("service-managed"), "{why}");
    }

    #[test]
    fn your_own_processes_pass_and_other_agents_and_strangers_do_not() {
        let t = fleet();
        assert_eq!(judge(&t, ME, 106, |_| false), Ok(()));
        assert_eq!(judge(&t, ME, 107, |_| false), Ok(()));
        let other = judge(&t, ME, 203, |foreign| !foreign).unwrap_err();
        assert_eq!(
            judge(&t, ME, 203, |foreign| foreign),
            Ok(()),
            "a hung report is proof inside another agent's tree"
        );
        assert!(
            other.contains("another agent's process tree: devin-cli 202"),
            "{other}"
        );
        assert!(
            judge(&t, ME, 300, |_| false)
                .unwrap_err()
                .contains("not yours")
        );
        assert_eq!(judge(&t, ME, 300, |_| true), Ok(()), "a proved orphan");
        assert!(
            judge(&t, ME, 999, |_| true)
                .unwrap_err()
                .contains("no such process")
        );
    }

    #[test]
    fn a_command_is_the_tool_shell_an_agent_runs_it_in() {
        let t = fleet();
        assert_eq!(
            command_of(&t, 105),
            Some(103),
            "under bash under the tool shell"
        );
        assert_eq!(
            command_of(&t, 107),
            Some(106),
            "under the agent's node child"
        );
        assert_eq!(command_of(&t, 203), Some(203), "a direct child of an agent");
        assert_eq!(command_of(&t, 300), None, "no agent above");
    }

    fn mine() -> Homes {
        Homes {
            mine: Some("/w/mine".into()),
            others: vec!["/w/other".into()],
            held: vec![],
            sessions: vec![],
            marked: Default::default(),
            level: None,
        }
    }

    #[test]
    fn homes_real_matches_a_symlinked_tree_path_to_a_process_cwd() {
        // #360: a tree stored through a symlink and a cwd as the OS reports it spell the same
        // place differently; unresolved, `home_in` finds no tree and the main-checkout and
        // home rules never fire.
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let main = root.join("main");
        std::fs::create_dir(&main).unwrap();
        let wt = root.join("wt");
        std::fs::create_dir(&wt).unwrap();
        let link = root.join("link");
        std::os::unix::fs::symlink(&root, &link).unwrap();
        let spelt = |p: &std::path::Path| p.to_string_lossy().into_owned();
        // The trees as stored: through the symlink. `main` is its own repository's checkout.
        let trees = [
            (spelt(&link.join("main")), spelt(&link.join("main"))),
            (spelt(&link.join("wt")), spelt(&link.join("repo"))),
        ];
        let cwd = |p: &std::path::Path| Some(spelt(&p.join("sub")));
        let agents = [
            ("a:me".to_string(), cwd(&wt), false),
            ("a:hand".to_string(), cwd(&main), false),
        ];
        let h = homes_real("a:me", &agents, &trees);
        assert_eq!(
            h.mine.as_deref(),
            Some(spelt(&wt)).as_deref(),
            "the caller's own tree resolves through the symlinked spelling"
        );
        assert!(
            h.others.is_empty(),
            "a hand-started agent first seen in a main checkout claims nothing, \
             even spelled through a symlink: {:?}",
            h.others
        );
    }

    #[test]
    fn homes_come_from_the_assigned_worktrees_not_from_where_the_caller_stands() {
        let ag = |id: &str, c: &str| (id.to_string(), Some(c.to_string()), false);
        let wts: Vec<String> = ["/w/mine", "/w/other", "/w"].map(String::from).into();
        let agents = [
            ag("a:me", "/w/mine/web"),
            ag("a:you", "/w/other"),
            ("a:blank".into(), None, false),
        ];
        assert_eq!(
            homes("a:me", &agents, &wts, &[]),
            Homes {
                mine: Some("/w/mine".into()),
                others: vec!["/w/other".into()],
                held: vec![],
                sessions: vec![],
                marked: Default::default(),
                level: None,
            },
            "the longest recorded worktree holds the cwd"
        );
        assert_eq!(
            homes("a:blank", &agents, &wts, &[]).mine,
            None,
            "no cwd recorded"
        );
        assert_eq!(
            homes("a:ghost", &agents, &wts, &[]).mine,
            None,
            "not an agent here"
        );
        assert_eq!(
            homes("a:me", &agents, &[], &[]).mine,
            None,
            "no worktree recorded"
        );
    }

    #[test]
    fn an_assigned_path_outside_known_trees_still_counts_for_other_agents() {
        let agents = [(
            "a:you".to_string(),
            Some("/fresh/checkout".to_string()),
            false,
        )];
        let h = homes("a:me", &agents, &[], &[]);
        assert_eq!(h.others, vec!["/fresh/checkout".to_string()]);
        assert_eq!(
            h.mine, None,
            "the caller's own root still fails closed without a known tree"
        );
    }

    #[test]
    fn the_tree_owner_is_the_deepest_assigned_worktree() {
        let a = |id: &str, t: Option<&str>| (id.to_string(), t.map(str::to_string));
        let trees: Vec<String> = ["/w/mine", "/w/mine/sub", "/other"]
            .map(String::from)
            .into();
        let assigned = vec![
            a("agent:h/s/a", Some("/w/mine")),
            a("agent:h/s/b", Some("/w/mine/sub")),
            a("agent:h/s/c", None),
            a("agent:h/s/d", Some("/other")),
        ];
        let owner = |at: &str| tree_owner(&assigned, &trees, at);
        assert_eq!(owner("/w/mine").as_deref(), Some("agent:h/s/a"));
        assert_eq!(
            owner("/w/mine/sub/dir").as_deref(),
            Some("agent:h/s/b"),
            "the deepest holding tree owns it"
        );
        assert_eq!(owner("/other/x").as_deref(), Some("agent:h/s/d"));
        assert_eq!(owner("/elsewhere"), None);
        assert_eq!(owner("/w/mine2"), None, "a prefix is not inside");
        // a hand-started agent's first-seen cwd resolves to the tree that holds it
        let assigned = vec![a("agent:h/s/a", Some("/w/mine/web"))];
        let owner = |at: &str| tree_owner(&assigned, &trees, at);
        assert_eq!(owner("/w/mine").as_deref(), Some("agent:h/s/a"));
        assert_eq!(owner("/w/mine/srv").as_deref(), Some("agent:h/s/a"));
        // and when no known tree holds it, the recorded path still attributes
        assert_eq!(owner("/w/mine/web/x").as_deref(), Some("agent:h/s/a"));
        let assigned = vec![a("agent:h/s/a", Some("/elsewhere/run"))];
        assert_eq!(
            tree_owner(&assigned, &trees, "/elsewhere/run/x").as_deref(),
            Some("agent:h/s/a")
        );
        assert_eq!(tree_owner(&assigned, &trees, "/elsewhere"), None);
    }

    #[test]
    fn a_main_checkout_is_never_the_callers_root() {
        let ag = |id: &str, c: &str| (id.to_string(), Some(c.to_string()), false);
        // `/r` and `/s` are main checkouts (path == repo); `/r-wt/*` are linked worktrees of `/r`.
        let wts: Vec<String> = ["/r", "/s", "/r-wt/hand", "/r-wt/spawned"]
            .map(String::from)
            .into();
        let mains: Vec<String> = ["/r", "/s"].map(String::from).into();
        let agents = [
            ag("a:main", "/r/web"),         // hand-started, first seen in a main checkout
            ag("a:hand", "/r-wt/hand/web"), // hand-started, first seen in a linked worktree
            ag("a:spawned", "/r-wt/spawned"), // spawn result names a linked worktree
            ag("a:spawned-main", "/s"),     // spawn result names a main checkout
        ];
        let h = |me| homes(me, &agents, &wts, &mains);
        assert_eq!(h("a:main").mine, None, "first seen in a main checkout");
        assert_eq!(h("a:hand").mine.as_deref(), Some("/r-wt/hand"));
        assert_eq!(h("a:spawned").mine.as_deref(), Some("/r-wt/spawned"));
        assert_eq!(
            h("a:spawned-main").mine,
            None,
            "spawned into a main checkout"
        );
        assert!(
            !h("a:hand").others.contains(&"/r".to_string()),
            "a hand-started agent's first cwd does not claim a main checkout (#358)"
        );
        assert!(
            !h("a:hand").others.contains(&"/s".to_string()),
            "a spawn into a main checkout without --in-place claims nothing there"
        );

        let mut t = fleet();
        t.insert(
            700,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            701,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        let cwd = |p: u32| match p {
            700 => Some("/r/web".to_string()),
            _ => Some("/r-wt/hand/web".to_string()),
        };
        let go = |pid, me| judge_in(&t, ME, pid, |_| false, &h(me), &cwd);
        let main = go(700, "a:main").unwrap_err();
        assert!(main.contains("records no worktree for you"), "{main}");
        assert!(go(700, "a:hand").is_err(), "not in the caller's worktree");
        assert_eq!(go(701, "a:hand"), Ok(()), "a linked worktree still works");
    }

    #[test]
    fn an_in_place_agents_main_checkout_is_its_home() {
        let ag =
            |id: &str, c: &str, in_place: bool| (id.to_string(), Some(c.to_string()), in_place);
        let wts: Vec<String> = ["/repo/main", "/repo/other"].map(String::from).into();
        let mains: Vec<String> = ["/repo/main"].map(String::from).into();
        let agents = [
            ag("a:in-place", "/repo/main", true),
            ag("a:main", "/repo/main", false),
            ag("a:other", "/repo/other", false),
        ];
        let h = |me| homes(me, &agents, &wts, &mains);
        assert_eq!(h("a:in-place").mine.as_deref(), Some("/repo/main"));
        assert_eq!(
            h("a:main").mine,
            None,
            "a spawn into main stays human ground"
        );

        let mut t = fleet();
        for pid in [700, 701] {
            t.insert(
                pid,
                Proc {
                    ppid: 1,
                    name: "make".into(),
                    args: None,
                    service: None,
                },
            );
        }
        let cwd = |p: u32| match p {
            700 => Some("/repo/main/gate".to_string()),
            701 => Some("/repo/other/gate".to_string()),
            _ => None,
        };
        let go = |pid, me| judge_in(&t, ME, pid, |_| false, &h(me), &cwd);
        assert_eq!(go(700, "a:in-place"), Ok(()));
        let other = go(701, "a:in-place").unwrap_err();
        assert!(other.contains("recorded for another agent"), "{other}");
    }

    #[test]
    fn a_main_checkout_is_another_agents_only_when_spawned_in_place() {
        let ag =
            |id: &str, c: &str, in_place: bool| (id.to_string(), Some(c.to_string()), in_place);
        let wts: Vec<String> = ["/repo", "/repo-wt/hand"].map(String::from).into();
        let mains: Vec<String> = ["/repo"].map(String::from).into();
        let others = |agents: &[(String, Option<String>, bool)]| {
            homes("a:lead", agents, &wts, &mains).others
        };
        assert!(
            others(&[ag("a:hand", "/repo/web", false)]).is_empty(),
            "a hand-started agent first seen in a main checkout claims nothing"
        );
        assert_eq!(
            others(&[ag("a:in-place", "/repo", true)]),
            vec!["/repo".to_string()],
            "a live --in-place agent still protects its checkout"
        );
        assert_eq!(
            others(&[ag("a:wt", "/repo-wt/hand/web", false)]),
            vec!["/repo-wt/hand".to_string()],
            "a hand-started agent first seen in a linked worktree still claims it"
        );

        // A lead kills a proven orphan in the main checkout a hand-started agent was first seen in.
        let mut t = fleet();
        t.insert(
            700,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        let cwd = |_: u32| Some("/repo/demo/backend".to_string());
        let mut h = homes("a:lead", &[ag("a:hand", "/repo/web", false)], &wts, &mains);
        h.level = Some(Level::RootCoordinator);
        assert_eq!(judge_in(&t, ME, 700, |_| false, &h, &cwd), Ok(()));
    }

    /// #469: a pid `kill` marks as the caller's job (`Homes::marked`, from its own
    /// `AGENT_FLEET_JOB`) is killable though reparented with no known cwd; never in a person's
    /// session, never under another agent.
    #[test]
    fn a_marked_job_is_killable_but_not_in_a_session_or_another_agents_tree() {
        let mut t = fleet();
        for (pid, ppid, name) in [
            (700, 1, "brain"),
            (600, 1, "-bash"),
            (601, 600, "brain"),
            (702, 202, "brain"),
        ] {
            t.insert(
                pid,
                Proc {
                    ppid,
                    name: name.into(),
                    args: None,
                    service: None,
                },
            );
        }
        let cwd = |_: u32| None;
        let unmarked = Homes {
            sessions: vec![600],
            ..Homes::default()
        };
        let why = judge_in(&t, ME, 700, |_| false, &unmarked, &cwd).unwrap_err();
        assert!(why.contains("working directory is unknown"), "{why}");
        let h = Homes {
            marked: [700, 601, 702].into(),
            ..unmarked
        };
        assert_eq!(judge_in(&t, ME, 700, |_| false, &h, &cwd), Ok(()));
        assert!(
            judge_in(&t, ME, 601, |_| false, &h, &cwd).is_err(),
            "a person's session"
        );
        let why = judge_in(&t, ME, 702, |_| false, &h, &cwd).unwrap_err();
        assert!(why.contains("another agent"), "{why}");
    }

    #[test]
    fn a_lead_kills_an_orphan_in_an_unrecorded_checkout() {
        let mut t = fleet();
        for pid in [700, 701] {
            t.insert(
                pid,
                Proc {
                    ppid: 1,
                    name: "make".into(),
                    args: None,
                    service: None,
                },
            );
        }
        let cwd = |p: u32| match p {
            701 => Some("/checkout/other".to_string()),
            _ => Some("/checkout/unrecorded".to_string()),
        };
        for level in [Level::DomainLead, Level::RootCoordinator] {
            let homes = Homes {
                others: vec!["/checkout/other".into()],
                level: Some(level),
                ..Default::default()
            };
            assert_eq!(judge_in(&t, ME, 700, |_| false, &homes, &cwd), Ok(()));
            let other = judge_in(&t, ME, 701, |_| false, &homes, &cwd).unwrap_err();
            assert!(other.contains("recorded for another agent"), "{other}");
        }
        for level in [Level::Implementer, Level::ImplementationLead] {
            let homes = Homes {
                level: Some(level),
                ..Default::default()
            };
            let why = judge_in(&t, ME, 700, |_| false, &homes, &cwd).unwrap_err();
            assert!(why.contains("records no worktree"), "{level:?}: {why}");
        }
    }

    #[test]
    fn a_remote_job_started_over_ssh_is_yours_when_its_cwd_is_in_a_tree_you_hold() {
        // On another host: kill runs in one ssh session, the agent's job in an earlier one.
        let t = parse_ps(
            "1 0 /sbin/init
             10 1 sshd
             20 10 sshd
             21 20 bash
             22 21 agent-fleet
             30 10 sshd
             31 30 bash
             32 31 cargo
             40 10 sshd
             41 40 bash
             42 41 cargo",
        );
        let cwd = |p: u32| match p {
            32 => Some("/wt/repo/dv-1-check/sub".to_string()),
            42 => Some("/wt/repo/dv-2-check".to_string()),
            _ => None,
        };
        let homes = Homes {
            mine: None,
            others: vec![],
            held: vec!["/wt/repo/dv-1-check".into()],
            sessions: vec![51],
            marked: Default::default(),
            level: None,
        };
        assert_eq!(judge_in(&t, 22, 32, |_| false, &homes, &cwd), Ok(()));
        assert_eq!(
            held_in(&homes, Some("/wt/repo/dv-1-check/sub")).as_deref(),
            Some("/wt/repo/dv-1-check")
        );
        let other = judge_in(&t, 22, 42, |_| false, &homes, &cwd).unwrap_err();
        assert!(other.contains("is not yours"), "{other}");
        // Another agent's recorded tree nested inside still wins.
        let nested = Homes {
            others: vec!["/wt/repo/dv-1-check/sub".into()],
            ..homes.clone()
        };
        assert!(judge_in(&t, 22, 32, |_| false, &nested, &cwd).is_err());
        // Another agent recorded at the very same tree wins too.
        let same = Homes {
            others: vec!["/wt/repo/dv-1-check".into()],
            ..nested.clone()
        };
        assert!(judge_in(&t, 22, 32, |_| false, &same, &cwd).is_err());
        // A person's session in the tree (a login shell, a tmux server) is never held ground.
        let human = parse_ps(
            "1 0 /sbin/init
             10 1 sshd
             20 10 sshd
             21 20 bash
             22 21 agent-fleet
             50 10 sshd
             51 50 -bash
             52 51 vim
             60 1 tmux
             61 60 zsh",
        );
        let at = |_: u32| Some("/wt/repo/dv-1-check".to_string());
        for pid in [51, 52, 60, 61] {
            assert!(
                judge_in(&human, 22, pid, |_| false, &homes, &at).is_err(),
                "{pid}"
            );
        }
        // A fleet daemon stays refused wherever it runs.
        assert!(
            judge_in(&t, 22, 10, |_| false, &nested, &|_| Some(
                "/wt/repo/dv-1-check".into()
            ))
            .is_err()
        );
    }

    #[test]
    fn an_ssh_orphan_in_an_agents_compact_named_tmp_tree_is_its_and_its_leads_only() {
        // On the gate host: dv-1050's check under /tmp outlived the ssh that started it.
        let t = parse_ps(
            "1 0 /sbin/init
             10 1 sshd
             20 10 sshd
             21 20 bash
             22 21 agent-fleet
             33 1 bun
             34 33 node",
        );
        let tree = "/tmp/dv1050-check-1a2b3c4d";
        let cwd = |_: u32| Some(format!("{tree}/app"));
        let trees = vec![tree.to_string(), "/tmp/other-check".to_string()];
        let none = |_: &str| None;
        let mut s = crate::state::State::default();
        for id in [
            "agent:mac/s/dv-1050",
            "agent:b/s/lead",
            "agent:b/s/stranger",
        ] {
            s.spawned.insert(id.into());
        }
        let named = |d: &str| {
            std::path::Path::new(d)
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| crate::cache::tree_owner(&s, n))
        };
        let lead_of =
            |me: &'static str| move |x: &str| me == "agent:b/s/lead" && x == "agent:mac/s/dv-1050";
        for (me, ok) in [
            ("agent:mac/s/dv-1050", true),
            ("agent:b/s/lead", true),
            ("agent:b/s/stranger", false),
        ] {
            let homes = Homes {
                held: named_trees(me, &trees, &none, &named, &lead_of(me)),
                ..Homes::default()
            };
            for pid in [33, 34] {
                assert_eq!(
                    judge_in(&t, 22, pid, |_| false, &homes, &cwd).is_ok(),
                    ok,
                    "{me} {pid}"
                );
            }
        }
        // A tree a record gives to another agent is not taken by name.
        let theirs = |_: &str| Some("agent:b/s/x-1".to_string());
        assert!(named_trees("agent:mac/s/dv-1050", &trees, &theirs, &named, &|_| false).is_empty());
    }

    #[test]
    fn login_shells_are_read_from_argv() {
        assert_eq!(
            parse_logins(" 51 -bash\n 52 bash -c cargo build\n 53 -zsh -l\n 54 /usr/bin/vim -x\n"),
            vec![51, 53]
        );
    }

    #[test]
    fn the_trees_you_hold_come_from_records_markers_or_your_name_alone() {
        let trees: Vec<String> = [
            "/wt/r/dv-1",
            "/wt/r/dv-1-check",
            "/wt/r/dv-1-shots-x",
            "/wt/r/dv-10",
            "/wt/r/handed",
            "/elsewhere/dv-1-x",
        ]
        .map(String::from)
        .into();
        let recorded = |t: &str| match t {
            "/wt/r/dv-1" => Some("agent:h/s/dv-1".to_string()),
            "/wt/r/handed" => Some("agent:h/s/dv-9".to_string()),
            _ => None,
        };
        let live = [
            "agent:mac/s/dv-1",
            "agent:h/s/dv-1-shots",
            "agent:h/s/dv-10",
        ];
        let got = held_trees("agent:mac/s/dv-1", &trees, &recorded, Some("/wt"), &live);
        assert_eq!(
            got,
            vec!["/wt/r/dv-1-check".to_string()],
            "named for dv-1 alone"
        );
        assert_eq!(
            held_trees(
                "agent:h/s/dv-1",
                &trees,
                &recorded,
                Some("/wt"),
                &["agent:h/s/dv-1"]
            ),
            vec![
                "/wt/r/dv-1".to_string(),
                "/wt/r/dv-1-check".to_string(),
                "/wt/r/dv-1-shots-x".to_string()
            ],
            "a record names it; a name alone, when only dv-1 is live"
        );
        assert!(
            held_trees("agent:h/s/dv-9", &trees, &recorded, None, &[])
                .contains(&"/wt/r/handed".to_string())
        );
    }

    #[test]
    fn a_keep_takes_any_known_agent_of_the_instance_wherever_its_pane_is() {
        let known = |id: &str| ["agent:mac/s/dv-1", "agent:mac/s/root"].contains(&id);
        assert_eq!(
            keep_parties("agent:mac/s/dv-1", "agent:mac/s/dv-1", &known),
            Ok(())
        );
        assert_eq!(
            keep_parties("agent:mac/s/root", "agent:mac/s/dv-1", &known),
            Ok(())
        );
        let who = keep_parties("agent:mac/s/ghost", "agent:mac/s/dv-1", &known).unwrap_err();
        assert!(who.contains("agent:mac/s/ghost"), "{who}");
        let whose = keep_parties("agent:mac/s/root", "agent:mac/s/ghost", &known).unwrap_err();
        assert!(whose.contains("owner agent:mac/s/ghost"), "{whose}");
    }

    #[test]
    fn orphans_are_refused_without_a_record_and_in_another_agents_worktree() {
        let mut t = fleet();
        t.insert(
            700,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            701,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            702,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        let cwd = |p: u32| match p {
            700 => Some("/w/mine/web".to_string()),
            701 => Some("/w/other/web".to_string()),
            _ => Some("/w/elsewhere".to_string()),
        };
        let go = |pid, h: &Homes| judge_in(&t, ME, pid, |_| false, h, &cwd);
        assert_eq!(go(700, &mine()), Ok(()));
        let none = go(700, &Homes::default()).unwrap_err();
        assert!(
            none.contains("records no worktree for you to attribute"),
            "{none}"
        );
        // The caller may stand in the other agent's directory; its record still says /w/mine.
        let other = go(701, &mine()).unwrap_err();
        assert!(
            other.contains("orphan in /w/other, a worktree recorded for another agent"),
            "{other}"
        );
        let out = go(702, &mine()).unwrap_err();
        assert!(
            out.contains("an orphan outside your worktree /w/mine"),
            "{out}"
        );
    }

    #[test]
    fn a_dev_server_reparented_out_of_the_agents_tree_is_yours_by_its_worktree() {
        let mut t = fleet();
        // `bun serve.ts &` from the agent's Bash shell, whose shell then exited: ppid 1, or the
        // user's systemd on Linux. A stranger's postgres sits in no worktree of yours.
        t.insert(
            600,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            601,
            Proc {
                ppid: 650,
                name: "vite".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            650,
            Proc {
                ppid: 1,
                name: "systemd".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            602,
            Proc {
                ppid: 600,
                name: "esbuild".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            605,
            Proc {
                ppid: 602,
                name: "worker".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            603,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        t.insert(
            606,
            Proc {
                ppid: 603,
                name: "worker".into(),
                args: None,
                service: None,
            },
        );
        let cwd = |p: u32| match p {
            600..=602 => Some("/w/mine/web".to_string()),
            603 => Some("/w/other/web".to_string()),
            606 => Some("/w/mine/web".to_string()),
            _ => None,
        };
        let go = |pid| judge_in(&t, ME, pid, |_| false, &mine(), &cwd);
        assert_eq!(go(600), Ok(()), "orphan, cwd in my worktree");
        assert_eq!(go(601), Ok(()), "parent is a user systemd");
        assert_eq!(
            go(602),
            Ok(()),
            "a child of the reparented root is the same orphan tree"
        );
        assert_eq!(go(605), Ok(()), "and so is its grandchild");
        assert!(
            go(603).unwrap_err().contains("recorded for another agent"),
            "other worktree"
        );
        assert!(
            go(606).unwrap_err().contains("recorded for another agent"),
            "the other tree's child is not yours even when its own cwd is in your worktree"
        );
        assert!(
            judge_in(&t, ME, 600, |_| false, &Homes::default(), &cwd).is_err(),
            "no worktree known"
        );
        // `/w/mine-two` is not inside `/w/mine`.
        t.insert(
            604,
            Proc {
                ppid: 1,
                name: "bun".into(),
                args: None,
                service: None,
            },
        );
        let cwd2 = |_| Some("/w/mine-two".to_string());
        assert!(judge_in(&t, ME, 604, |_| false, &mine(), &cwd2).is_err());
    }

    #[test]
    fn outside_any_agent_what_your_shell_started_is_yours() {
        let t = parse_ps(
            "1 0 launchd
             10 1 sshd
             11 10 sh
             12 11 agent-fleet
             13 11 sleep
             20 1 sleep",
        );
        assert_eq!(judge(&t, 12, 13, |_| false), Ok(()));
        assert!(
            judge(&t, 12, 20, |_| false)
                .unwrap_err()
                .contains("not yours")
        );
        assert!(
            judge(&t, 12, 11, |_| false)
                .unwrap_err()
                .contains("your own ancestor")
        );
    }

    #[test]
    fn raw_kills_are_found_where_they_hide() {
        for line in [
            "kill -9 $PP $P",
            "kill 123",
            "pkill -f metro",
            "/usr/bin/killall node",
            "cd /x && kill $(cat pid)",
            "pgrep -f expo | xargs kill",
            "pgrep -f expo | xargs -r kill -TERM",
            "sudo -n kill 1",
            "FOO=1 timeout 5 kill 3",
            "sh -c 'kill 5'",
            "bash -lc \"pkill node\"",
            "eval kill 4",
            "find /proc -name x -exec kill {} \\;",
            "ssh box 'kill -9 123'",
            "ssh -o BatchMode=yes box pkill -f server",
            "if true; then kill 1; fi",
            "echo $(kill 2)",
            "(kill 3)",
        ] {
            assert!(raw_kill(line).is_some(), "missed: {line}");
        }
        for line in [
            "kill -0 123",
            "kill -l",
            "agent-fleet kill 123",
            "git commit -m 'kill the flaky test'",
            "echo kill",
            "rg -n 'pkill' scripts/",
            "pgrep -fl metro",
            "ssh box 'pgrep -f server'",
            "cargo test kill",
            "ls skill/",
        ] {
            assert_eq!(raw_kill(line), None, "false alarm: {line}");
        }
    }

    #[test]
    fn an_agent_started_outside_herdr_is_blocked() {
        for line in [
            "claude",
            "claude -p 'fix it'",
            "devin -p 'do x'",
            "codex exec 'y'",
            "/usr/local/bin/claude -p x",
            "nohup devin -p x &",
            "bash -c \"claude -p x\"",
            "sudo claude",
            "timeout 10 codex exec go",
            "agy -p x",
            "FOO=1 claude -p x",
            "eval claude -p x",
            "echo hi | xargs devin -p",
            "claude --dangerously-skip-permissions",
            "claude mcp serve",
            "timeout 10s claude",
            "sudo -u bob claude",
            "env -u FOO claude",
            "exec -a x devin -p y",
            "npx @anthropic-ai/claude-code",
            "npx -y @anthropic-ai/claude-code@2",
            "bunx @openai/codex exec go",
            "pnpm dlx @anthropic-ai/claude-code",
            "yarn dlx @openai/codex",
            "timeout -k 2 30s claude",
        ] {
            assert!(agent_start(line, false).is_some(), "{line}");
        }
        for line in [
            "claude --version",
            "claude -V",
            "claude version",
            "claude --help",
            "claude -h",
            "claude help",
            "claude auth status",
            "claude doctor",
            "claude doctor extra",
            "claude models",
            "claude mcp list",
            "claude mcp get srv",
            "codex update --check",
            "herdr agent start a --kind claude --pane p1",
            "echo claude",
            "cat claude.md",
            "git commit -m 'the claude fix'",
            "kill -0 1",
            "claude -v",
            "command -v claude",
            "command -V codex",
            "FOO=1 command -v devin",
            "npx cowsay hi",
            "pnpm dlx prettier x",
            "cat > /tmp/f <<'EOF'\nclaude -p x\nEOF\necho done",
            "echo a << b",
        ] {
            assert_eq!(agent_start(line, false), None, "{line}");
        }
    }

    #[test]
    fn a_one_shot_passes_only_from_inside_herdr() {
        for line in [
            "claude -p 'review this'",
            "claude --model opus --print x",
            "codex exec 'audit'",
            "timeout 300 codex exec x",
            "agy --print audit",
            "agy --prompt audit",
            "agy -p audit",
        ] {
            assert_eq!(agent_start(line, true), None, "{line}");
            assert!(agent_start(line, false).is_some(), "{line}");
        }
        for line in [
            "devin -p x",
            "claude",
            "codex",
            "agy",
            "agy -m x",
            "claude --resume",
        ] {
            assert!(agent_start(line, true).is_some(), "{line}");
        }
    }

    #[test]
    fn the_hook_blocks_bare_agent_programs_too() {
        let call = |cmd: &str| {
            hook(
                &serde_json::json!({ "tool_name": "Bash", "tool_input": { "command": cmd } })
                    .to_string(),
            )
        };
        let refused = call("devin -p 'go'").unwrap();
        assert!(refused.contains("every agent runs in herdr"), "{refused}");
        assert!(refused.contains("agent-fleet spawn"), "{refused}");
        assert!(call("claude --version").is_none());
        assert!(call("herdr agent start a --kind devin --pane p1").is_none());
        // a raw kill still wins over an agent line in the same command
        assert!(call("kill 9; claude -p x").unwrap().contains("raw kill"));
    }

    #[test]
    fn the_hook_blocks_only_bash_raw_kills() {
        let call = |tool: &str, cmd: &str| {
            hook(
                &serde_json::json!({"tool_name": tool, "tool_input": {"command": cmd}}).to_string(),
            )
        };
        assert!(
            call("Bash", "kill -9 1")
                .unwrap()
                .contains("agent-fleet kill")
        );
        assert_eq!(call("Bash", "agent-fleet kill 1"), None);
        assert_eq!(call("Read", "kill -9 1"), None);
        assert_eq!(hook("not json"), None);
    }

    #[test]
    fn herdr_writes_into_a_pane_are_found_where_they_hide() {
        let w = |line: &str| {
            herdr_writes(line)
                .into_iter()
                .map(|w| (w.session, w.target))
                .collect::<Vec<_>>()
        };
        let at = |s: Option<&str>, t: &str| vec![(s.map(str::to_string), t.to_string())];
        // a write into another session's pane, as the coordinator typed it
        assert_eq!(
            w("herdr --session s1 pane send-text wY9:p1 hi"),
            at(Some("s1"), "wY9:p1")
        );
        // `--session` and the remote options are accepted after the verb as well
        assert_eq!(
            w("herdr pane send-text --session s1 wY9:p1 hi"),
            at(Some("s1"), "wY9:p1")
        );
        assert_eq!(
            w("herdr agent prompt reviewer go --session=s1"),
            at(Some("s1"), "reviewer")
        );
        assert_eq!(w("herdr pane send-text p1 x --machine box"), vec![]);
        assert_eq!(w("herdr pane send-text p1 x --remote box"), vec![]);
        assert_eq!(
            w("herdr agent send-keys reviewer enter --session s1"),
            vec![]
        );
        for (line, target) in [
            ("herdr pane send-keys w1:p2 q", "w1:p2"),
            ("herdr pane run w1:p2 'just test'", "w1:p2"),
            (
                "herdr agent prompt reviewer 'go' --wait --timeout 9",
                "reviewer",
            ),
            (
                "herdr agent prompt --wait --timeout 9 reviewer go",
                "reviewer",
            ),
            ("herdr agent prompt --until idle reviewer go", "reviewer"),
            ("herdr agent send-keys reviewer y", "reviewer"),
            ("herdr pane send-keys w1:p2 enter h i enter", "w1:p2"),
            ("herdr agent send-keys reviewer ctrl+c", "reviewer"),
            ("/opt/homebrew/bin/herdr pane send-text p1 x", "p1"),
            ("sleep 1 && sh -c 'herdr pane send-text p1 x'", "p1"),
            ("HERDR_X=1 herdr pane send-text p1 x", "p1"),
        ] {
            assert_eq!(w(line), at(None, target), "{line}");
        }
        assert_eq!(
            w("herdr --session=other pane send-text p1 x"),
            at(Some("other"), "p1")
        );
        // every write in the line, so a harmless first one hides nothing
        assert_eq!(
            w("herdr pane run w1:p3 'npm test' && herdr agent prompt reviewer go"),
            [at(None, "w1:p3"), at(None, "reviewer")].concat()
        );
        for line in [
            "herdr pane read p1",
            "herdr agent get reviewer",
            "herdr agent start a --kind claude --pane p1",
            "herdr pane send-text --current hi",
            // repairing a terminal's input: named keys only, no text
            "herdr agent send-keys reviewer enter",
            "herdr pane send-keys w1:p2 Esc",
            "herdr agent send-keys reviewer esc esc up enter",
            "herdr --machine box pane send-text p1 x",
            "herdr --remote box pane send-text p1 x",
            "ssh box herdr agent prompt reviewer go",
            "echo herdr pane send-text p1 x",
            "herdr pane send-text",
        ] {
            assert_eq!(w(line), vec![], "false alarm: {line}");
        }
    }

    #[test]
    fn another_sessions_socket_sits_where_herdr_puts_it() {
        let sock = |own: &str, me: &str, s: &str| {
            session_socket(std::path::Path::new(own), me, s)
                .map(|p| p.to_string_lossy().into_owned())
        };
        let named = "/h/sessions/s1/herdr.sock";
        assert_eq!(sock(named, "s1", "s1").as_deref(), Some(named));
        assert_eq!(
            sock(named, "s1", "s2").as_deref(),
            Some("/h/sessions/s2/herdr.sock")
        );
        assert_eq!(
            sock(named, "s1", "default").as_deref(),
            Some("/h/herdr.sock")
        );
        let default = "/h/herdr.sock";
        assert_eq!(
            sock(default, "default", "default").as_deref(),
            Some(default)
        );
        assert_eq!(
            sock(default, "default", "s1").as_deref(),
            Some("/h/sessions/s1/herdr.sock")
        );
    }

    #[test]
    fn a_pane_another_agent_holds_is_refused_your_own_passes() {
        let w = |s: Option<&str>| HerdrWrite {
            session: s.map(str::to_string),
            target: "dv".into(),
            cmd: "herdr pane send-text dv hi".into(),
        };
        let held =
            |pane: &str| json!({ "agent": { "agent": "claude", "name": "dv", "pane_id": pane } });
        let me = Some(("s1", "wA:p1"));
        assert_eq!(
            pane_holder(me, &w(None), &held("wB:p1")),
            Some(("dv".to_string(), "wB:p1".to_string()))
        );
        assert_eq!(pane_holder(me, &w(None), &held("wA:p1")), None);
        assert_eq!(pane_holder(me, &w(Some("s1")), &held("wA:p1")), None);
        // the same pane id in another session is another pane
        assert!(pane_holder(me, &w(Some("other")), &held("wA:p1")).is_some());
        // a caller with no pane id of its own owns no pane
        assert!(pane_holder(None, &w(None), &held("wA:p1")).is_some());
        // a pane no agent holds (a dev server's shell) passes
        assert_eq!(pane_holder(me, &w(None), &json!({})), None);
        assert_eq!(pane_holder(me, &w(None), &json!({ "agent": null })), None);
        // a named pane back at its shell: herdr 0.9.5 omits the inner `agent` key (#402)
        let shell: serde_json::Value = serde_json::from_str(crate::host::tests::AT_SHELL).unwrap();
        assert_eq!(pane_holder(me, &w(None), &shell), None);

        let msg = pane_refusal(&w(None), "dv", "wB:p1");
        assert!(msg.contains("agent-fleet tell dv TYPE"), "{msg}");
        assert!(msg.contains("Blocked: herdr pane send-text dv hi"), "{msg}");
    }

    #[tokio::test]
    async fn a_timed_out_limited_call_kills_the_childs_whole_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let mark = dir.path().join("grandchild");
        // A grandchild in the child's own group: what a timed-out Bash tool used to orphan.
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c")
            .arg(format!("sleep 30 & echo $! > {}; wait", mark.display()));
        let err = limited(cmd, std::time::Duration::from_secs(3))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("process group"), "{err}");
        // The mark may land a breath after the killpg on a loaded box — fork before kill is
        // usual, kill before fork is possible. If it never lands the group died so early it
        // could not even fork: the point is still made.
        let mut wrote = String::new();
        for _ in 0..100 {
            if let Ok(s) = std::fs::read_to_string(&mark) {
                wrote = s;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        if wrote.is_empty() {
            return;
        }
        let pid: i32 = wrote.trim().parse().unwrap();
        // The signalled grandchild is a zombie for a breath before init reaps it.
        for _ in 0..50 {
            // SAFETY: kill(0) sends no signal, it only probes.
            if unsafe { libc::kill(pid, 0) } == -1
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("the backgrounded grandchild outlived its process group");
    }

    #[tokio::test]
    async fn a_hook_child_shares_the_callers_process_group() {
        // The retire hook must not detach: a signal sent to the caller's group reaches it.
        let mut c = tokio::process::Command::new("sh");
        c.args(["-c", "ps -o pgid= -p $$"]);
        let out = limited_in_group(c, std::time::Duration::from_secs(30))
            .await
            .unwrap();
        let theirs: i32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        // SAFETY: getpgrp cannot fail.
        assert_eq!(theirs, unsafe { libc::getpgrp() });
    }

    #[tokio::test]
    async fn a_limited_call_returns_a_finished_childs_output() {
        let mut cmd = tokio::process::Command::new("echo");
        cmd.arg("hello");
        let out = limited(cmd, std::time::Duration::from_secs(30))
            .await
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "hello");
    }

    #[test]
    fn a_keep_of_an_owned_pid_names_its_worktree_owner() {
        use crate::event::Level;
        let no_lead = |_: &str| false;
        let impl_ = Some(Level::Implementer);
        let a = "agent:h/s/a".to_string();
        // the owner keeps its own pid, its lead may too
        assert_eq!(
            keep_owner(7, Some(a.clone()), None, "agent:h/s/a", impl_, no_lead),
            Ok(a.clone())
        );
        assert_eq!(
            keep_owner(
                7,
                Some(a.clone()),
                None,
                "agent:h/s/dl",
                impl_,
                |o: &str| { o == "agent:h/s/a" }
            ),
            Ok(a.clone())
        );
        // another agent may not
        assert!(keep_owner(7, Some(a.clone()), None, "agent:h/s/b", impl_, no_lead).is_err());
        // --for has no meaning once a worktree owns the pid
        assert!(
            keep_owner(
                7,
                Some(a),
                Some("agent:h/s/b"),
                "agent:h/s/dl",
                Some(Level::DomainLead),
                no_lead
            )
            .unwrap_err()
            .contains("--for")
        );
    }

    #[test]
    fn a_keep_of_an_unowned_pid_names_the_caller_or_the_for_agent() {
        use crate::event::Level;
        let no_lead = |_: &str| false;
        let impl_ = Some(Level::Implementer);
        let lead = Some(Level::DomainLead);
        let root = Some(Level::RootCoordinator);
        // the caller keeps it for itself by default, whatever its level
        for level in [impl_, lead, root, None] {
            assert_eq!(
                keep_owner(7, None, None, "agent:h/s/impl", level, no_lead),
                Ok("agent:h/s/impl".into()),
                "{level:?}"
            );
        }
        // the agent named in --for itself keeps it too
        assert_eq!(
            keep_owner(
                7,
                None,
                Some("agent:h/s/impl"),
                "agent:h/s/impl",
                impl_,
                no_lead
            ),
            Ok("agent:h/s/impl".into())
        );
        // a domain-lead or the root-coordinator may name another agent
        for level in [lead, root] {
            assert_eq!(
                keep_owner(
                    7,
                    None,
                    Some("agent:h/s/review"),
                    "agent:h/s/dl",
                    level,
                    no_lead
                ),
                Ok("agent:h/s/review".into()),
                "{level:?}"
            );
        }
        // an implementer keeping someone else's unowned pid is refused
        let why = keep_owner(
            7,
            None,
            Some("agent:h/s/review"),
            "agent:h/s/impl",
            impl_,
            no_lead,
        )
        .unwrap_err();
        assert!(why.contains("domain-lead"), "{why}");
        // an implementation-lead is no domain-lead
        assert!(
            keep_owner(
                7,
                None,
                Some("agent:h/s/review"),
                "agent:h/s/il",
                Some(Level::ImplementationLead),
                no_lead
            )
            .is_err()
        );
    }
}
