//! What the host agent samples on its machine: the cost of each agent's process tree, and the
//! git worktrees its agents work in.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};

use crate::event::{MAX_FILES, WorktreeState};

#[derive(Debug, Clone, PartialEq)]
pub struct Proc {
    pub ppid: u32,
    /// CPU time so far, reaped children included.
    pub cpu_ms: u64,
    pub rss_kb: u64,
    pub name: String,
    /// `None` when unreadable; a deleted directory keeps its old path and `deleted`.
    pub cwd: Option<String>,
    pub deleted: bool,
    /// The argv as one line, when the platform reports it.
    pub args: Option<String>,
    /// When the process started, when the platform reports it.
    pub started: Option<DateTime<Utc>>,
    /// The process-group id — the group leader's pid — when the platform reports it.
    pub pgid: Option<u32>,
    /// The session id (Linux `/proc/<pid>/stat`, readable even under `PR_SET_DUMPABLE=0`);
    /// macOS `ps` reports none (#470).
    pub sid: Option<u32>,
    /// STAT Z: exited, waiting for its parent to reap it.
    pub zombie: bool,
    /// The service manager unit that owns it (a systemd `*.service`, a launchd label):
    /// intentional, never an orphan.
    pub service: Option<String>,
}

/// Every process on this machine at one moment. Empty outside Linux and macOS.
#[derive(Debug, Default)]
pub struct Procs(pub HashMap<u32, Proc>);

impl Procs {
    #[cfg(target_os = "linux")]
    pub fn read() -> Self {
        // SAFETY: sysconf only reads configuration.
        let (tick, page) = unsafe {
            (
                libc::sysconf(libc::_SC_CLK_TCK).max(1) as u64,
                libc::sysconf(libc::_SC_PAGESIZE).max(1) as u64,
            )
        };
        let boot = std::fs::read_to_string("/proc/stat")
            .ok()
            .and_then(|s| parse_btime(&s));
        // The unit this scan itself runs in never exempts: a ready-script leftover
        // reparented into the host's own service must stay provable.
        let own = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|s| service_unit(&s));
        let mut all = HashMap::new();
        let Ok(dir) = std::fs::read_dir("/proc") else {
            return Self(all);
        };
        for entry in dir.flatten() {
            let Some(pid) = entry.file_name().to_str().and_then(|n| n.parse().ok()) else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
                continue;
            };
            let Some((ppid, ticks, pages, boot_ticks, pgid, sid)) = parse_stat(&stat) else {
                continue;
            };
            let cwd = std::fs::read_link(entry.path().join("cwd"))
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
            let deleted = cwd.as_deref().is_some_and(|c| c.ends_with(" (deleted)"));
            let name = std::fs::read_to_string(entry.path().join("comm")).unwrap_or_default();
            let args = std::fs::read(entry.path().join("cmdline"))
                .ok()
                .map(|b| {
                    b.split(|&c| c == 0)
                        .filter(|s| !s.is_empty())
                        .map(|s| String::from_utf8_lossy(s).into_owned())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .filter(|s| !s.is_empty());
            let started =
                boot.and_then(|b| DateTime::from_timestamp(b + (boot_ticks / tick) as i64, 0));
            let service = unless_own(
                std::fs::read_to_string(entry.path().join("cgroup"))
                    .ok()
                    .and_then(|s| service_unit(&s)),
                own.as_deref(),
            );
            all.insert(
                pid,
                Proc {
                    ppid,
                    cpu_ms: ticks * 1000 / tick,
                    rss_kb: pages * page / 1024,
                    name: name.trim().to_string(),
                    cwd: cwd.map(|c| c.trim_end_matches(" (deleted)").to_string()),
                    deleted,
                    args,
                    started,
                    pgid: Some(pgid),
                    sid: Some(sid),
                    zombie: stat_zombie(&stat),
                    service,
                },
            );
        }
        Self(all)
    }

    /// One `ps` call for the whole table; `comm` gives no cwd, so `cwd`/`deleted` stay empty.
    /// `launchctl list` names the launchd jobs their pids belong to.
    #[cfg(target_os = "macos")]
    pub fn read() -> Self {
        let out = std::process::Command::new("ps")
            .args(["-axo", "pid=,ppid=,pgid=,rss=,time=,lstart=,stat=,args="])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned());
        let mut all = out.map(|s| parse_ps(&s)).unwrap_or_default();
        let units = std::process::Command::new("launchctl")
            .arg("list")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| launchd_units(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        for (&pid, p) in all.iter_mut() {
            p.service = units.get(&pid).cloned();
        }
        Self(all)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn read() -> Self {
        Self::default()
    }

    /// `root` and everything under it; empty if `root` is gone.
    pub fn tree(&self, root: u32) -> Vec<u32> {
        if !self.0.contains_key(&root) {
            return Vec::new();
        }
        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        for (&pid, p) in &self.0 {
            children.entry(p.ppid).or_default().push(pid);
        }
        let (mut out, mut todo) = (Vec::new(), vec![root]);
        while let Some(pid) = todo.pop() {
            out.push(pid);
            todo.extend(children.get(&pid).into_iter().flatten());
        }
        out
    }

    /// `pid` or an ancestor of it is in `pids` — e.g. a program under its own `app-server`.
    pub fn under_any(&self, pid: u32, pids: &HashSet<u32>) -> bool {
        let mut at = Some(pid);
        for _ in 0..64 {
            let Some(cur) = at else { return false };
            if pids.contains(&cur) {
                return true;
            }
            at = self.0.get(&cur).map(|p| p.ppid);
        }
        false
    }

    /// `pid` or an ancestor of it has `name` — e.g. a process inside a herdr pane.
    pub fn under(&self, pid: u32, name: &str) -> bool {
        let mut at = Some(pid);
        for _ in 0..64 {
            let Some(p) = at.and_then(|p| self.0.get(&p)) else {
                return false;
            };
            if p.name == name {
                return true;
            }
            at = Some(p.ppid);
        }
        false
    }

    /// Resident memory (KiB) and CPU so far (ms) of `pids`.
    pub fn sum(&self, pids: &[u32]) -> (u64, u64) {
        pids.iter()
            .filter_map(|p| self.0.get(p))
            .fold((0, 0), |(r, c), p| (r + p.rss_kb, c + p.cpu_ms))
    }

    /// CPU percent of one core that `pids` used between `earlier` and now, `ms` apart. A
    /// process missing from `earlier` started since, so all of its time counts.
    pub fn cpu_pct(&self, earlier: &Procs, pids: &[u32], ms: u64) -> u32 {
        let used: u64 = pids
            .iter()
            .filter_map(|p| {
                Some(
                    self.0
                        .get(p)?
                        .cpu_ms
                        .saturating_sub(earlier.0.get(p).map_or(0, |e| e.cpu_ms)),
                )
            })
            .sum();
        (used * 100 / ms.max(1)) as u32
    }
}

/// Processes running in a worktree, or in a deleted directory beside worktrees (orphans).
#[derive(Debug, Default, PartialEq)]
pub struct Group {
    pub pids: Vec<u32>,
    pub orphaned: bool,
}

/// The terminal multiplexer and the shells of its panes are never a worktree's processes:
/// they are the operator's own, whatever directory they sit in.
pub(crate) fn is_terminal(procs: &Procs, p: &Proc) -> bool {
    p.name == "herdr"
        || procs
            .0
            .get(&p.ppid)
            .is_some_and(|parent| parent.name == "herdr")
}

/// Groups processes not in `exclude` by the worktree their cwd is in (the deepest one).
///
/// An orphan is a process whose cwd was deleted together with its worktree: the cwd is in no
/// worktree that exists, it lies in a directory that holds linked worktrees, and the worktree
/// directory it names is gone from disk (`exists`; an error is unknown, never gone). Orphan
/// groups never mix with a live worktree's processes. A process in a deleted subdirectory
/// of a live worktree belongs to that worktree; it is not an orphan. A process a service manager owns is the manager's, never a
/// worktree's: it joins no group at all.
pub fn by_worktree(
    procs: &Procs,
    exclude: &HashSet<u32>,
    worktrees: &[(String, bool)],
    exists: impl Fn(&str) -> Option<bool>,
) -> BTreeMap<String, Group> {
    let inside = |cwd: &str, dir: &str| cwd == dir || cwd.starts_with(&format!("{dir}/"));
    let homes: BTreeSet<&str> = worktrees
        .iter()
        .filter(|(_, linked)| *linked)
        .filter_map(|(p, _)| Path::new(p).parent()?.to_str())
        .collect();
    let mut out: BTreeMap<String, Group> = BTreeMap::new();
    for (&pid, p) in &procs.0 {
        let Some(cwd) = p.cwd.as_deref() else {
            continue;
        };
        if exclude.contains(&pid) || is_terminal(procs, p) || p.service.is_some() {
            continue;
        }
        let live = worktrees
            .iter()
            .filter(|(w, _)| inside(cwd, w))
            .max_by_key(|(w, _)| w.len());
        if let Some((wt, _)) = live {
            out.entry(wt.clone()).or_default().pids.push(pid);
            continue;
        }
        if !p.deleted {
            continue;
        }
        let Some(home) = homes
            .iter()
            .filter(|h| inside(cwd, h) && cwd != **h)
            .max_by_key(|h| h.len())
        else {
            continue;
        };
        // The worktree's own directory, one level under its home.
        let rest = &cwd[home.len() + 1..];
        let root = format!("{home}/{}", rest.split('/').next().unwrap_or(rest));
        if exists(&root) != Some(false) || worktrees.iter().any(|(w, _)| inside(w, &root)) {
            continue;
        }
        let g = out.entry(root).or_default();
        g.pids.push(pid);
        g.orphaned = true;
    }
    for g in out.values_mut() {
        g.pids.sort_unstable();
    }
    out
}

/// `ps -axo pid=,ppid=,pgid=,rss=,time=,lstart=,stat=,args=` → pid → Proc (macOS; `ps` reports no
/// cwd). `lstart` is five words (`Sat Nov 15 21:31:45 2025`), `args` the rest, and the
/// name is argv[0]'s basename — which also covers a path with a space in it.
#[cfg(any(target_os = "macos", test))]
pub fn parse_ps(s: &str) -> HashMap<u32, Proc> {
    s.lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            let (pid, ppid, pgid, rss_kb) = (
                f.first()?.parse().ok()?,
                f.get(1)?.parse().ok()?,
                f.get(2)?.parse().ok()?,
                f.get(3)?.parse().ok()?,
            );
            let cpu_ms = parse_ps_time(f.get(4)?)?;
            let started = parse_lstart(&f.get(5..10)?.join(" "));
            let zombie = f.get(10)?.starts_with('Z');
            let argv0 = f.get(11)?;
            // macOS gives a path, and a login shell is `-zsh`.
            let name = argv0
                .rsplit('/')
                .next()?
                .trim_start_matches('-')
                .to_string();
            let args = f.get(11..).map(|a| a.join(" ")).filter(|a| !a.is_empty());
            Some((
                pid,
                Proc {
                    ppid,
                    cpu_ms,
                    rss_kb,
                    name,
                    cwd: None,
                    deleted: false,
                    args,
                    started,
                    pgid: Some(pgid),
                    sid: None,
                    zombie,
                    service: None,
                },
            ))
        })
        .collect()
}

/// `ps` lstart, `Sat Nov 15 21:31:45 2025` in the local zone, → Utc.
#[cfg(any(target_os = "macos", test))]
fn parse_lstart(s: &str) -> Option<DateTime<Utc>> {
    chrono::NaiveDateTime::parse_from_str(s, "%a %b %d %H:%M:%S %Y")
        .ok()?
        .and_local_timezone(chrono::Local)
        .single()
        .map(|t| t.to_utc())
}

/// `ps` TIME, `[[dd-]hh:]mm:ss[.ss]` → milliseconds.
#[cfg(any(target_os = "macos", test))]
fn parse_ps_time(s: &str) -> Option<u64> {
    let (days, s) = match s.split_once('-') {
        Some((d, r)) => (d.parse::<u64>().ok()?, r),
        None => (0, s),
    };
    let mut f = s.rsplitn(3, ':');
    let sec = f.next()?;
    let min: u64 = f.next()?.parse().ok()?;
    let hour: u64 = f.next().map_or(Ok(0), |h| h.parse()).ok()?;
    let (sec, frac) = sec.split_once('.').unwrap_or((sec, "0"));
    let ms = frac.parse::<u64>().ok()? * 1000 / 10u64.pow(frac.len().min(19) as u32);
    Some(((days * 24 + hour) * 3600 + min * 60 + sec.parse::<u64>().ok()?) * 1000 + ms)
}

/// `/proc/<pid>/stat` → (ppid, utime + stime + cutime + cstime ticks, rss pages,
/// starttime ticks since boot, pgrp).
pub fn parse_stat(s: &str) -> Option<(u32, u64, u64, u64, u32, u32)> {
    // The command name may hold spaces and parens; the fields after the last `)` do not.
    let f: Vec<&str> = s[s.rfind(')')? + 1..].split_whitespace().collect();
    let n = |i: usize| f.get(i)?.parse::<u64>().ok();
    Some((
        n(1)? as u32,
        n(11)? + n(12)? + n(13)? + n(14)?,
        n(21)?,
        n(19)?,
        n(2)? as u32,
        n(3)? as u32,
    ))
}

/// Whether `/proc/<pid>/stat` says STAT Z (the state is the first field after the command).
#[cfg(any(target_os = "linux", test))]
pub fn stat_zombie(s: &str) -> bool {
    s.rfind(')')
        .is_some_and(|i| s[i + 1..].split_whitespace().next() == Some("Z"))
}

/// `/proc/stat`'s `btime` line: the epoch second the machine booted.
#[cfg(target_os = "linux")]
pub fn parse_btime(s: &str) -> Option<i64> {
    s.lines()
        .find_map(|l| l.strip_prefix("btime ")?.trim().parse().ok())
}

async fn git(dir: &str, args: &[&str]) -> Option<String> {
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        // Never take the index lock an agent's own git may need.
        .env("GIT_OPTIONAL_LOCKS", "0")
        .output()
        .await
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// The main checkout of the repository `dir` is in.
pub async fn repo_of(dir: &str) -> Option<String> {
    let common = git(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .await?;
    let common = Path::new(common.trim());
    match common.file_name()?.to_str()? {
        ".git" => Some(common.parent()?.to_str()?.to_string()),
        _ => None, // a bare repository has no main checkout to look at
    }
}

/// `git worktree list --porcelain` → (path, head, branch) of each worktree still on disk.
pub fn parse_worktrees(s: &str) -> Vec<(String, String, Option<String>)> {
    let mut out = Vec::new();
    for block in s.split("\n\n") {
        let (mut path, mut head, mut branch, mut skip) = (None, None, None, false);
        for line in block.lines() {
            match line.split_once(' ').unwrap_or((line, "")) {
                ("worktree", p) => path = Some(p.to_string()),
                ("HEAD", h) => head = Some(h.to_string()),
                ("branch", b) => {
                    branch = Some(b.trim_start_matches("refs/heads/").to_string());
                }
                ("bare", _) | ("prunable", _) => skip = true,
                _ => {}
            }
        }
        if let (Some(path), Some(head), false) = (path, head, skip) {
            out.push((path, head, branch));
        }
    }
    out
}

/// File names in `git status --porcelain` output (the new name of a rename).
pub fn parse_status(s: &str) -> Vec<String> {
    s.lines()
        .filter_map(|l| l.get(3..))
        .map(|f| {
            f.rsplit(" -> ")
                .next()
                .unwrap_or(f)
                .trim_matches('"')
                .to_string()
        })
        .collect()
}

/// herdr's worktree directory: `[worktrees] directory` in its config, else `~/.herdr/worktrees`.
pub fn herdr_worktrees() -> Option<PathBuf> {
    let home = directories::BaseDirs::new()?.home_dir().to_path_buf();
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map_or_else(|| home.join(".config"), PathBuf::from)
        .join("herdr/config.toml");
    let config = std::fs::read_to_string(config).unwrap_or_default();
    Some(herdr_dir(&config, &home))
}

/// The linked worktrees under herdr's worktree directory: a tree straight in it (`<root>/<tree>`)
/// or one inside a repo directory (`<root>/<repo>/<tree>`), recognised by the `.git` pointer file
/// a linked worktree carries. A main checkout's `.git` directory does not count. The scan is two
/// levels deep at most, never a recursive walk.
pub fn linked_worktrees_under(root: &Path) -> Vec<String> {
    let mut found = BTreeSet::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let path = entry.path();
        if path.join(".git").is_file() {
            found.insert(path);
            continue;
        }
        for nested in std::fs::read_dir(&path).into_iter().flatten().flatten() {
            if !nested.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            let path = nested.path();
            if path.join(".git").is_file() {
                found.insert(path);
            }
        }
    }
    found
        .into_iter()
        .map(|p| real(&p.to_string_lossy()))
        .collect()
}

/// The file a spawn leaves in the worktree's git admin dir — `…/.git/worktrees/<name>/agent-fleet`.
/// It is the durable proof the fleet made the tree: it survives the spawn record's 24 h
/// pruning and a manual `rm -rf` of the tree itself, `git status` never sees it, and no
/// worktree anyone else made can have one.
pub const SPAWN_MARK: &str = "agent-fleet";

/// The git admin dir of the worktree at `path` (`<wt>/.git` is a `gitdir:` pointer file in a
/// linked worktree); `None` when the tree is gone or not a worktree.
pub fn worktree_gitdir(path: &str) -> Option<PathBuf> {
    let dot = std::fs::read_to_string(Path::new(path).join(".git")).ok()?;
    let gitdir = PathBuf::from(dot.trim().strip_prefix("gitdir:")?.trim());
    Some(if gitdir.is_absolute() {
        gitdir
    } else {
        Path::new(path).join(gitdir)
    })
}

/// Whether a spawn left its marker on this worktree: read the on-disk `.git` pointer when the
/// tree exists; for a deleted tree guess the admin dir from its main checkout `repo` and
/// basename — the marker outlives `rm -rf` of the tree, `git worktree remove` takes it away.
/// The guessed admin dir must prove it is that tree's — its `gitdir` file still names the
/// tree's `.git` — or a stray marker file would mark any tree with a colliding basename.
pub fn fleet_marked(path: &str, repo: Option<&str>) -> bool {
    if let Some(gd) = worktree_gitdir(path)
        && gd.join(SPAWN_MARK).is_file()
    {
        return true;
    }
    let Some(repo) = repo else { return false };
    let gd = Path::new(repo)
        .join(".git/worktrees")
        .join(Path::new(path).file_name().unwrap_or_default());
    let back = gd.join("gitdir");
    gd.join(SPAWN_MARK).is_file()
        && std::fs::read_to_string(back)
            .is_ok_and(|s| s.trim() == Path::new(path).join(".git").to_string_lossy())
}

/// The agent name a spawn's marker carries on this worktree's admin dir, if the tree is on
/// disk and marked. A fresh spawn writes it before `spawn.result` exists — the marker names
/// an in-flight spawn's agent where the record cannot name the tree yet.
pub fn marked_agent(path: &str) -> Option<String> {
    std::fs::read_to_string(worktree_gitdir(path)?.join(SPAWN_MARK))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn herdr_dir(config: &str, home: &Path) -> PathBuf {
    let dir = config
        .parse::<toml::Table>()
        .ok()
        .and_then(|t| Some(t.get("worktrees")?.get("directory")?.as_str()?.to_string()))
        .unwrap_or_else(|| "~/.herdr/worktrees".into());
    match dir.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None => PathBuf::from(dir),
    }
}

/// Of `known`, the trees of one repo that are gone. When the repo answered (`found`): the ones
/// it no longer lists. When it did not: only the ones with surely no `.git` left (removed or
/// emptied), so a repo that never answers cannot keep a dead tree. A stat error is no proof: a
/// transient git or mount failure is not `rm -rf`.
pub fn gone_trees<'a>(
    known: impl IntoIterator<Item = &'a str>,
    found: Option<&[&str]>,
) -> Vec<String> {
    known
        .into_iter()
        .filter(|k| match found {
            Some(f) => !f.contains(k),
            None => matches!(Path::new(k).join(".git").try_exists(), Ok(false)),
        })
        .map(str::to_string)
        .collect()
}

/// Every worktree of `repo`, as `host` sees it now; `herdr` is herdr's worktree directory.
/// `None` when the repo did not answer — the caller must not count its trees as gone on a
/// transient git failure.
pub async fn worktrees(host: &str, repo: &str, herdr: Option<&Path>) -> Option<Vec<WorktreeState>> {
    let list = git(repo, &["worktree", "list", "--porcelain"]).await?;
    let mut out = Vec::new();
    for (path, head, branch) in parse_worktrees(&list) {
        let Some(last) = git(&path, &["log", "-1", "--format=%cI"]).await else {
            continue;
        };
        let Ok(last_commit) = DateTime::parse_from_rfc3339(last.trim()) else {
            continue;
        };
        let dirty = parse_status(
            &git(&path, &["status", "--porcelain"])
                .await
                .unwrap_or_default(),
        );
        let unpushed = git(
            &path,
            &["rev-list", "--count", "HEAD", "--not", "--remotes"],
        )
        .await
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0);
        let base = git(&path, &["rev-parse", "--abbrev-ref", "origin/HEAD"])
            .await
            .map_or_else(|| "origin/main".to_string(), |b| b.trim().to_string());
        let changed = git(&path, &["diff", "--name-only", &format!("{base}...HEAD")])
            .await
            .unwrap_or_default();
        // A submodule pointer moves on most branches; it is shared plumbing, not overlapping work.
        let gitmodules = ["config", "--file", ".gitmodules", "--get-regexp", "path"];
        let submodules: Vec<String> = git(&path, &gitmodules)
            .await
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.split_whitespace().nth(1).map(str::to_string))
            .collect();
        // Of what the branch changed, only what still differs from the default branch is its own
        // work: a merged or squashed branch differs in nothing it changed.
        let differs: BTreeSet<String> = git(&path, &["diff", "--name-only", &base, "HEAD"])
            .await
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect();
        let own: BTreeSet<String> = changed
            .lines()
            .filter(|f| differs.contains(*f) && !submodules.iter().any(|s| s == f))
            .map(str::to_string)
            .collect();
        let in_main = own.is_empty();
        let files: BTreeSet<String> = own
            .into_iter()
            .chain(dirty.iter().filter(|&f| !submodules.contains(f)).cloned())
            .collect();
        out.push(WorktreeState {
            host: host.to_string(),
            herdr: path != repo && herdr.is_some_and(|d| Path::new(&path).starts_with(d)),
            path,
            repo: repo.to_string(),
            branch,
            head,
            unpushed,
            dirty: dirty.len() as u32,
            dirty_submodules: dirty.iter().filter(|&f| submodules.contains(f)).count() as u32,
            files: files.into_iter().take(MAX_FILES).collect(),
            last_commit: last_commit.with_timezone(&Utc),
            in_main,
        });
    }
    Some(out)
}

/// A lock as the host reads it: who holds it and who queues for it, oldest first.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Lock {
    pub holder: Option<Hold>,
    pub waiting: Vec<Hold>,
}

/// One holder or waiter. `cwd` is what the lock says; the host asks the process when it does not.
#[derive(Debug, Clone, PartialEq)]
pub struct Hold {
    pub pid: u32,
    pub cwd: Option<String>,
    pub scope: Option<String>,
    pub since: DateTime<Utc>,
}

/// Whether `pid` in `table` is still the process attempt `pinned` names: the exact start,
/// readable, and not a zombie. `kill` checks it before TERM and again before KILL.
pub fn same_attempt(table: &Procs, pid: u32, pinned: Option<DateTime<Utc>>) -> bool {
    pinned.is_some_and(|s| {
        table
            .0
            .get(&pid)
            .is_some_and(|p| !p.zombie && p.started == Some(s))
    })
}

pub fn alive(pid: u32) -> bool {
    // SAFETY: signal 0 only checks that the process exists.
    pid > 0
        && (unsafe { libc::kill(pid as i32, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM))
}

fn mtime(p: &Path) -> Option<DateTime<Utc>> {
    Some(std::fs::metadata(p).ok()?.modified().ok()?.into())
}

fn line(p: &Path, n: usize) -> Option<String> {
    let s = std::fs::read_to_string(p).ok()?;
    let l = s.lines().nth(n)?.trim();
    (!l.is_empty()).then(|| l.to_string())
}

/// A lock directory, held while it exists. The holder's pid is in its `owner` file, else in
/// `pid`; a process still alive under either keeps it held. `cwd` and `scope` files describe the
/// holder. Waiters are files in `<dir>.waiting/`, named `<unix seconds>.<pid>`, with the pid,
/// scope and cwd on their first three lines. A waiter whose process is gone does not count.
pub fn read_lock(dir: &Path) -> Lock {
    let file = |name: &str| dir.join(name);
    let pid_in = |name: &str| line(&file(name), 0).and_then(|l| l.parse::<u32>().ok());
    let holder = match (pid_in("owner"), pid_in("pid")) {
        (owner, pid) if owner.is_some_and(alive) || pid.is_some_and(alive) => {
            let (pid, from) = match owner {
                Some(o) => (o, "owner"),
                None => (pid.unwrap_or(0), "pid"),
            };
            Some(Hold {
                pid,
                cwd: line(&file("cwd"), 0),
                scope: line(&file("scope"), 0),
                since: mtime(&file(from)).unwrap_or_else(Utc::now),
            })
        }
        _ => None,
    };
    let mut queue = dir.as_os_str().to_owned();
    queue.push(".waiting");
    let mut waiting: Vec<Hold> = std::fs::read_dir(Path::new(&queue))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let p = e.path();
            let pid: u32 = line(&p, 0)?.parse().ok()?;
            let since = e
                .file_name()
                .to_str()
                .and_then(|n| n.split('.').next()?.parse::<i64>().ok())
                .and_then(|t| DateTime::from_timestamp(t, 0))
                .or_else(|| mtime(&p))?;
            alive(pid).then(|| Hold {
                pid,
                scope: line(&p, 1),
                cwd: line(&p, 2),
                since,
            })
        })
        .collect();
    waiting.sort_by_key(|w| (w.since, w.pid));
    Lock { holder, waiting }
}

/// A reparented device/test tool whose device is gone must outlive its session by this
/// much before that is proof it can never work again.
pub const STRAY_MIN: chrono::Duration = chrono::Duration::hours(2);

/// A reparented device/test tool whose process-group leader is dead needs only a short
/// floor: long enough that a script mid-`exec` — its leader gone for a breath — is not
/// caught in the gap.
pub const STRAY_LEADER_MIN: chrono::Duration = chrono::Duration::minutes(2);

/// The `ios` check preset's device tools (`[checks] ios = true`; callers apply this only with
/// the preset on): `true` when the process is a device or test tool a dead session can leave
/// behind:
/// `xcodebuild`, `maestro`, `simctl`, `idb`, `xctest`, the WDA runner, `log stream`, or a
/// `java` running maestro — the CLI's real name, since it runs as `java -classpath
/// …/.maestro/lib/… maestro.cli.AppKt`.
pub(crate) fn device_tool(p: &Proc) -> bool {
    matches!(
        p.name.as_str(),
        "xcodebuild" | "maestro" | "simctl" | "idb" | "xctest"
    ) || p.name.starts_with("WebDriverAgentRunner")
        || (p.name == "log" && p.args.as_deref().is_some_and(|a| a.contains("log stream")))
        || (p.name == "java"
            && p.args
                .as_deref()
                .is_some_and(|a| a.contains("maestro.cli.AppKt") || a.contains("/.maestro/lib/")))
}

/// A cheap prefilter: reparented to init and tool-shaped — worth collecting device lists for.
/// The real proof is `stray`.
pub fn may_be_stray(p: &Proc) -> bool {
    p.ppid == 1 && device_tool(p)
}

/// `abcdef01-2345-6789-abcd-ef0123456789` — the shape a UDID argument takes.
pub(crate) fn udid_shaped(w: &str) -> bool {
    w.len() == 36
        && w.chars().filter(|&c| c == '-').count() == 4
        && w.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

/// Every UDID-shaped word in `devicectl`/`simctl` output.
pub fn udids(s: &str) -> HashSet<String> {
    s.split_whitespace()
        .filter(|w| udid_shaped(w))
        .map(str::to_string)
        .collect()
}

/// Every UDID-shaped run in `s`, including one inside a path or a `key=value` argument.
pub fn embedded_udids(s: &str) -> HashSet<String> {
    s.split(|c: char| !(c.is_ascii_hexdigit() || c == '-'))
        .filter(|w| udid_shaped(w))
        .map(|w| w.to_ascii_lowercase())
        .collect()
}

/// The UDID the tool's argv targets: `id=` inside `-destination`, `--udid`/`-d`'s word, then
/// the first UDID-shaped bare argument (a `simctl` verb takes its device positionally).
fn device_of(args: &str) -> Option<String> {
    let w: Vec<&str> = args.split_whitespace().collect();
    for (i, t) in w.iter().enumerate() {
        if t.starts_with("-destination")
            && let Some(id) = [*t, w.get(i + 1).copied().unwrap_or("")]
                .iter()
                .flat_map(|s| s.split(','))
                .find_map(|p| p.strip_prefix("id="))
        {
            return Some(id.to_string());
        }
        if (*t == "--udid" || *t == "-d")
            && let Some(u) = w.get(i + 1)
        {
            return Some(u.to_string());
        }
        if let Some(u) = t.strip_prefix("--udid=") {
            return Some(u.to_string());
        }
    }
    w.iter().find(|t| udid_shaped(t)).map(|s| s.to_string())
}

/// A process reparented to init that can do no more work, proved two ways. Its
/// process-group leader's pid is the group id itself: a group id no live process owns is
/// a dead session, so a device/test tool in it past `STRAY_LEADER_MIN` is an orphan
/// whatever its device — the floor only spares a script mid-`exec`. A tool whose leader
/// is alive needs the older proof: `STRAY_MIN` old and aiming at a UDID in `live` — the
/// devices still connected or booted — nowhere. A tool that names no device, one we
/// cannot date, and (for the second proof) a `live` the toolchain could not produce are
/// never proved.
pub fn stray(
    procs: &Procs,
    pid: u32,
    live: Option<&HashSet<String>>,
    now: DateTime<Utc>,
) -> Option<&'static str> {
    let p = procs.0.get(&pid)?;
    if p.ppid != 1 || !device_tool(p) {
        return None;
    }
    let age = now - p.started?;
    if age >= STRAY_LEADER_MIN
        && p.pgid
            .is_some_and(|g| g != pid && !procs.0.contains_key(&g))
    {
        return Some("group leader dead");
    }
    let dev = p.args.as_deref().and_then(device_of)?;
    (age >= STRAY_MIN && live.is_some_and(|l| !l.contains(&dev))).then_some("device gone")
}

/// An ssh ControlMaster: one ControlPersist backgrounded (ssh retitles it `ssh: <ControlPath>
/// [mux]`, init is its parent), or one started by hand (`-M`, alone or in a flag cluster, or a
/// ControlMaster option other than `no`). Every later ssh/git call rides its socket.
pub fn ssh_master(args: Option<&str>) -> bool {
    let Some(a) = args else { return false };
    if a.starts_with("ssh: ") && a.trim_end().ends_with("[mux]") {
        return true;
    }
    let mut w = a.split_whitespace();
    if w.next()
        .is_none_or(|argv0| argv0.rsplit('/').next() != Some("ssh"))
    {
        return false;
    }
    let w: Vec<&str> = w.collect();
    let master_opt = |o: &str| {
        o.strip_prefix("ControlMaster=")
            .is_some_and(|v| !v.eq_ignore_ascii_case("no"))
    };
    w.iter()
        .enumerate()
        .any(|(i, f)| match f.strip_prefix('-') {
            Some("o") => w.get(i + 1).is_some_and(|o| master_opt(o)),
            Some(o) if o.starts_with('o') => master_opt(&o[1..]),
            Some(c) => {
                !c.is_empty() && c.chars().all(|x| x.is_ascii_alphabetic()) && c.contains('M')
            }
            None => false,
        })
}

/// Processes that detach to init by design, each owned through something still live: an ssh
/// ControlMaster (`ssh_master`: every session on its socket rides it, #300) and a crashpad
/// handler while the browser it was started for lives (`crashpad_held`, #324). Neither is ever
/// an orphan while that holds; a crashpad whose browser is gone is one again.
pub fn detached_by_design(procs: &Procs) -> HashSet<u32> {
    procs
        .0
        .iter()
        .filter(|(_, p)| ssh_master(p.args.as_deref()) || crashpad_held(p, procs))
        .map(|(&pid, _)| pid)
        .collect()
}

/// argv[0] of a one-line argv: up to the first ` --` (a path may hold spaces).
fn argv0(args: &str) -> &str {
    args.split(" --").next().unwrap_or(args).trim_end()
}

/// The install a crashpad handler belongs to: its `.app` bundle on macOS
/// (`/Applications/Google Chrome.app/`), else its binary's directory (`/opt/google/chrome/`).
fn crashpad_install(args: &str) -> Option<&str> {
    let a = argv0(args);
    if !a.rsplit('/').next()?.contains("crashpad_handler") {
        return None;
    }
    Some(match a.find(".app/") {
        Some(i) => &a[..i + 5],
        None => &a[..a.rfind('/')? + 1],
    })
}

/// How long after its browser starts Chrome (or an Electron app) starts its crashpad handler.
const CRASHPAD_START: i64 = 30;

/// Whether `p` is a crashpad handler whose browser lives: a main process (no `--type=`) of the
/// same install that started at most `CRASHPAD_START` s before it. The crashpad database is no
/// tie (Chrome keeps the default one whatever `--user-data-dir` says), and another Chrome of
/// the same install, started later, does not hold a dead one's handler.
fn crashpad_held(p: &Proc, procs: &Procs) -> bool {
    let (Some(args), Some(at)) = (p.args.as_deref(), p.started) else {
        return false;
    };
    let Some(install) = crashpad_install(args) else {
        return false;
    };
    procs.0.values().any(|b| {
        b.args.as_deref().is_some_and(|ba| {
            argv0(ba).starts_with(install)
                && crashpad_install(ba).is_none()
                && !ba.contains(" --type=")
        }) && b.started.is_some_and(|bs| {
            let d = (at - bs).num_seconds();
            (0..=CRASHPAD_START).contains(&d)
        })
    })
}

/// Drop every process detached by design (`detached_by_design`), and what runs under one (an
/// ssh master's ProxyCommand), from `proved`: killing one cuts what it serves. Proofs that skip
/// `fleet_pids` already skip them; this covers the ones that do not (device and lock proofs).
pub fn spare_detached(procs: &Procs, proved: &mut HashMap<u32, String>) {
    let held = detached_by_design(procs);
    proved.retain(|&p, _| !held.contains(&p) && !procs.under_any(p, &held));
}

/// Drop every process with a live `agent-fleet` process at or under it from `proved`, and
/// everything under one (a pipeline's `tail` beside the merge): a shell backgrounded around
/// `agent-fleet merge` waits on it, it is no orphan (#377). Once that child exits, the other
/// proofs apply again.
pub fn spare_fleet_waits(procs: &Procs, proved: &mut HashMap<u32, String>) {
    let waiting: HashSet<u32> = proved
        .keys()
        .copied()
        .filter(|&p| {
            procs
                .tree(p)
                .iter()
                .any(|c| procs.0[c].name == "agent-fleet" && !procs.0[c].zombie)
        })
        .collect();
    proved.retain(|&p, _| !procs.under_any(p, &waiting));
}

/// The systemd unit a `/proc/<pid>/cgroup` file proves owns the process: the leaf of its
/// systemd hierarchy path when it is a `*.service` unit (a `*.scope` leaf — a login
/// session, a tmux or herdr pane — a slice, or the root, is no service). cgroup v2's
/// `0::` line and v1's `name=systemd` line carry the unit; other v1 controllers don't.
#[cfg(any(target_os = "linux", test))]
pub fn service_unit(cgroup: &str) -> Option<String> {
    cgroup.lines().find_map(|l| {
        let mut f = l.splitn(3, ':');
        let (ctrls, path) = (f.nth(1)?, f.next()?);
        if !ctrls.is_empty() && !ctrls.split(',').any(|c| c == "name=systemd") {
            return None;
        }
        let leaf = path.rsplit('/').next()?;
        leaf.ends_with(".service").then(|| leaf.to_string())
    })
}

/// `launchctl list`'s PID/Status/Label rows → pid → job label; the header and a job not
/// running (pid `-`) have no pid and drop out. `application.*` rows — every GUI app the
/// person runs — and the fleet's own `agent-fleet.*` jobs are no service ownership:
/// the first would exempt every agent, the second must stay provable itself.
#[cfg(any(target_os = "macos", test))]
pub fn launchd_units(s: &str) -> HashMap<u32, String> {
    s.lines()
        .filter_map(|l| {
            let mut f = l.split('\t');
            let pid: u32 = f.next()?.trim().parse().ok()?;
            f.next()?;
            let label = f.next()?.trim();
            (!label.is_empty()
                && !label.starts_with("application.")
                && !label.starts_with("agent-fleet."))
            .then_some((pid, label.to_string()))
        })
        .collect()
}

/// `unit`, unless it is the scanning process's own (`own`): whatever unit `agent-fleet`
/// itself runs in — the host's service, a hub or tick job — never exempts a process
/// from the proofs; a leftover reparented into it stays provable.
#[cfg(any(target_os = "linux", test))]
pub fn unless_own(unit: Option<String>, own: Option<&str>) -> Option<String> {
    unit.filter(|u| own != Some(u.as_str()))
}

/// Of the pids `proved`, drop every one a service manager owns: service-managed is
/// intentional, never an orphan. Returns pid → unit for exactly the spared pids — the
/// set `proc.service` reports.
pub fn spare_services(procs: &Procs, proved: &mut HashMap<u32, String>) -> HashMap<u32, String> {
    let mut serviced = HashMap::new();
    proved.retain(
        |&pid, _| match procs.0.get(&pid).and_then(|p| p.service.as_deref()) {
            Some(u) => {
                serviced.insert(pid, u.to_string());
                false
            }
            None => true,
        },
    );
    serviced
}

/// `pid`'s full argv as `ps` shows it (a retitled process shows its title): `Ok(None)` when the
/// process is gone, `Err` when it is alive and `ps` could not say.
pub fn args_of(pid: u32) -> Result<Option<String>, String> {
    let out = std::process::Command::new("ps")
        .args(["-ww", "-o", "args=", "-p", &pid.to_string()])
        .output()
        .map_err(|e| format!("ps: {e}"))?;
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    match (out.status.success() && !s.is_empty(), alive(pid)) {
        (true, _) => Ok(Some(s)),
        (false, false) => Ok(None),
        (false, true) => Err(format!("ps exited {} with no argv", out.status)),
    }
}

/// Every process still parented into a proved orphan joins the proof, inheriting its
/// ancestor's `why` — except the fleet's own pids and everything under one.
pub fn descendants(procs: &Procs, proved: &mut HashMap<u32, String>) {
    let guarded = fleet_pids(procs);
    loop {
        let new: Vec<(u32, String)> = procs
            .0
            .iter()
            .filter(|(k, p)| {
                !proved.contains_key(*k)
                    && proved.contains_key(&p.ppid)
                    && !guarded.contains(*k)
                    && !procs.under_any(**k, &guarded)
            })
            .map(|(&k, p)| (k, proved[&p.ppid].clone()))
            .collect();
        if new.is_empty() {
            break;
        }
        proved.extend(new);
    }
}

/// The pids orphaned under a held lock: the recorded `pid` holder alive under init while
/// `owner` names a dead process — nobody's pane could have started it — plus every member
/// of the lock's recorded `pgid` group whose ancestry reaches init or a proved pid, and
/// everything still parented into a proved pid. The tool list does not apply, and neither
/// does an age or device check: an owner that exits normally releases the lock first, so
/// a member of its group under a still-held lock is an orphan by definition. No `pgid`
/// file, or a member still parented by a live process outside the group, proves nothing
/// beyond the holder.
pub fn lock_orphan(dir: &Path, procs: &Procs) -> Vec<u32> {
    let pid_in = |name: &str| line(&dir.join(name), 0).and_then(|l| l.parse::<u32>().ok());
    let mut out = Vec::new();
    let Some(owner) = pid_in("owner") else {
        return out;
    };
    if alive(owner) {
        return out;
    }
    let Some(pid) = pid_in("pid") else {
        return out;
    };
    if procs.0.get(&pid).is_none_or(|p| p.ppid != 1) {
        return out;
    }
    let mut proved: HashSet<u32> = [pid].into_iter().collect();
    let group = pid_in("pgid");
    loop {
        let new: Vec<u32> = procs
            .0
            .iter()
            .filter(|(k, p)| {
                !proved.contains(*k)
                    && (proved.contains(&p.ppid)
                        || (p.ppid == 1 && group.is_some_and(|g| p.pgid == Some(g))))
            })
            .map(|(&k, _)| k)
            .collect();
        if new.is_empty() {
            break;
        }
        proved.extend(new);
    }
    out.extend(proved);
    out.sort_unstable();
    out
}

/// How a lock changed since it was last read: who let go, who took it, who joined the queue.
/// `before: None` is the first read, which owes a full release ahead of what it found.
#[derive(Debug, PartialEq)]
pub enum LockChange<'a> {
    ReleasedAll,
    Released(u32),
    Taken(&'a Hold),
    Waiting(&'a Hold),
}

pub fn lock_changes<'a>(before: Option<&Lock>, now: &'a Lock) -> Vec<LockChange<'a>> {
    let mut out = Vec::new();
    let empty = Lock::default();
    let before = before.unwrap_or_else(|| {
        out.push(LockChange::ReleasedAll);
        &empty
    });
    let holder = |l: &Lock| l.holder.as_ref().map(|h| h.pid);
    let had: BTreeSet<u32> = holder(before)
        .into_iter()
        .chain(before.waiting.iter().map(|w| w.pid))
        .collect();
    let has: BTreeSet<u32> = holder(now)
        .into_iter()
        .chain(now.waiting.iter().map(|w| w.pid))
        .collect();
    out.extend(
        had.iter()
            .filter(|p| !has.contains(p))
            .map(|&p| LockChange::Released(p)),
    );
    if let Some(h) = &now.holder
        && holder(before) != Some(h.pid)
    {
        out.push(LockChange::Taken(h));
    }
    let queued: Vec<u32> = before.waiting.iter().map(|w| w.pid).collect();
    out.extend(
        now.waiting
            .iter()
            .filter(|w| !queued.contains(&w.pid))
            .map(LockChange::Waiting),
    );
    out
}

/// `codex app-server daemon`, `claude daemon` and friends: an agent program's own
/// infrastructure, not an agent session — `true` when `pid`'s argv carries an
/// `app-server` or `daemon` in the subcommand slot. Only the first argument counts: a
/// `daemon` inside a `-p` prompt (which `ps -o args=` shows unquoted) is no daemon.
pub fn daemonish(pid: u32) -> bool {
    is_infra(&argv_of(pid))
}

fn is_infra(argv: &[String]) -> bool {
    argv.get(1)
        .is_some_and(|t| t == "app-server" || t == "daemon")
}

fn argv_of(pid: u32) -> Vec<String> {
    if cfg!(target_os = "linux") {
        return std::fs::read(format!("/proc/{pid}/cmdline"))
            .map(|b| {
                b.split(|&c| c == 0)
                    .filter(|s| !s.is_empty())
                    .map(|s| String::from_utf8_lossy(s).into_owned())
                    .collect()
            })
            .unwrap_or_default();
    }
    std::process::Command::new("ps")
        .args(["-ww", "-p", &pid.to_string(), "-o", "args="])
        .output()
        .ok()
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .split_whitespace()
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// `lsof` by absolute path: a supervisor's PATH (launchd's default) lacks `/usr/sbin`, where
/// macOS keeps it.
pub fn lsof_path() -> &'static str {
    pick_lsof(|p| Path::new(p).exists())
}

fn pick_lsof(exists: impl Fn(&str) -> bool) -> &'static str {
    ["/usr/sbin/lsof", "/usr/bin/lsof"]
        .into_iter()
        .find(|p| exists(p))
        .unwrap_or("lsof")
}

/// Pids in lsof `-Fpn` output whose cwd is `dir` or under it.
pub fn rooted_in_lsof(out: &str, dir: &str) -> Vec<u32> {
    let mut pid = None;
    let mut found = vec![];
    for l in out.lines() {
        if let Some(p) = l.strip_prefix('p') {
            pid = p.parse().ok();
        } else if let (Some(n), Some(p)) = (l.strip_prefix('n'), pid)
            && (n == dir || n.starts_with(&format!("{dir}/")))
        {
            found.push(p);
        }
    }
    found
}

/// Processes on this machine, other than this one, whose cwd is `dir` or under it.
pub fn rooted_in(dir: &Path) -> Vec<u32> {
    // lsof and /proc report physical paths.
    let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let dir = dir.to_string_lossy();
    let me = std::process::id();
    let mut pids = if cfg!(target_os = "linux") {
        let inside = |c: &str| c == dir || c.starts_with(&format!("{dir}/"));
        Procs::read()
            .0
            .into_iter()
            .filter(|(_, p)| !p.deleted && p.cwd.as_deref().is_some_and(inside))
            .map(|(pid, _)| pid)
            .collect()
    } else {
        std::process::Command::new(lsof_path())
            .args(["-a", "-d", "cwd", "-Fpn"])
            .output()
            .map(|o| rooted_in_lsof(&String::from_utf8_lossy(&o.stdout), &dir))
            .unwrap_or_default()
    };
    pids.retain(|&p| p != me);
    pids.sort_unstable();
    pids
}

/// What an open-file probe saw: `holders` have their cwd or an open file under the dir;
/// `unseen` are same-uid processes whose cwd and fds could not be read (non-dumpable: an
/// ssh-agent, a browser sandbox helper) and whose command line and environment do not name
/// the dir either. Other uids' unreadable processes — hardened system daemons — never
/// land here. A caller reports or fails closed on them; they never count as holders.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Probe {
    pub holders: Vec<u32>,
    pub unseen: Vec<u32>,
}

/// Processes on this machine, other than this one, with their cwd or any open file under
/// `dir`. Linux reads `/proc`'s fd links; macOS reads one global `lsof` table. Fails closed:
/// a path that does not resolve or a table that could not be read whole is an Err, never
/// "unused". Other users' processes are skipped: these dirs are the user's own agents'. A
/// same-user process whose fds cannot be read is a holder when its argv or environment names
/// the dir (Chrome's `--user-data-dir=`), else `unseen`. Memory maps of closed files are not
/// seen.
pub async fn open_in(dir: &Path) -> Result<Probe, String> {
    let dir = std::fs::canonicalize(dir)
        .map_err(|e| format!("open-file probe of {}: {e}", dir.display()))?;
    if cfg!(target_os = "linux") {
        let probe = dir.clone();
        return tokio::task::spawn_blocking(move || linux_open_in(&probe))
            .await
            .map_err(|e| format!("open-file probe of {}: {e}", dir.display()))?
            .map_err(|e| format!("open-file probe of {}: {e}", dir.display()));
    }
    let mut cmd = tokio::process::Command::new(lsof_path());
    cmd.args(["-w", "-Fpn"]);
    let out = crate::kill::limited(cmd, BLOCK_MAX)
        .await
        .map_err(|e| format!("open-file probe of {}: {e}", dir.display()))?;
    // With no selection lsof has no "no matches" exit: anything but success is a partial table.
    if !out.status.success() {
        return Err(format!(
            "open-file probe of {}: lsof {}: {}",
            dir.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    open_in_lsof(
        &String::from_utf8_lossy(&out.stdout),
        &dir.to_string_lossy(),
        std::process::id(),
    )
    .map(|holders| Probe {
        holders,
        unseen: Vec::new(),
    })
    .map_err(|e| format!("open-file probe of {}: {e}", dir.display()))
}

/// The pids other than `me` with a file under `dir` in an `lsof -Fpn` table. A table that
/// does not list `me` (which always has files open) is partial, and proves nothing.
fn open_in_lsof(out: &str, dir: &str, me: u32) -> Result<Vec<u32>, String> {
    let mine = format!("p{me}");
    if !out.lines().any(|l| l == mine) {
        return Err("lsof table does not list this process: partial".into());
    }
    let mut pids = rooted_in_lsof(out, dir);
    pids.retain(|&p| p != me);
    Ok(pids)
}

/// Whether a NUL-separated argv or environment blob names `dir` or a path under it
/// (`--user-data-dir=<dir>/profile`, `HOME=<dir>`); never a sibling such as `<dir>-2`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn blob_names_dir(blob: &[u8], dir: &str) -> bool {
    blob.split(|&b| b == 0).any(|arg| {
        let arg = String::from_utf8_lossy(arg);
        arg.match_indices(dir)
            .any(|(i, _)| arg[i + dir.len()..].chars().next().is_none_or(|c| c == '/'))
    })
}

/// Whether a `/proc/*/status` body names `uid` as real and effective owner: ours may hold
/// our dirs, a setuid binary runs as its owner. No `Uid:` line fails closed as ours (#438).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn uid_owned(status: &str, uid: &str) -> bool {
    status
        .lines()
        .find_map(|l| l.strip_prefix("Uid:"))
        .is_none_or(|u| u.split_whitespace().take(2).all(|x| x == uid))
}

#[cfg(target_os = "linux")]
fn linux_open_in(dir: &Path) -> Result<Probe, String> {
    use std::io::ErrorKind;
    let dir = dir.to_string_lossy();
    let me = std::process::id();
    // SAFETY: getuid has no preconditions and cannot fail.
    let uid = unsafe { libc::getuid() }.to_string();
    // Real and effective uid both this user's: a process that may hold this user's dirs.
    // An unreadable status fails closed as ours.
    let mine = |pid: u32| match std::fs::read_to_string(format!("/proc/{pid}/status")) {
        Ok(st) => uid_owned(&st, &uid),
        Err(_) => true,
    };
    let mut probe = Probe::default();
    let mut saw_me = false;
    for e in std::fs::read_dir("/proc").map_err(|e| format!("/proc: {e}"))? {
        let e = e.map_err(|e| format!("/proc: {e}"))?;
        let Some(pid) = e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
            continue;
        };
        if pid == me {
            saw_me = true;
            continue;
        }
        let mut hit = false;
        let mut unreadable = false;
        let mut look = |r: std::io::Result<bool>, what: &str| -> Result<(), String> {
            match r {
                Ok(h) => hit |= h,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) if e.kind() == ErrorKind::PermissionDenied => unreadable |= mine(pid),
                Err(e) => return Err(format!("pid {pid} {what}: {e}")),
            }
            Ok(())
        };
        look(
            std::fs::read_link(format!("/proc/{pid}/cwd"))
                .map(|p| inside(&p.to_string_lossy(), &dir)),
            "cwd",
        )?;
        // A fd closed between listing and reading is gone, not a holder.
        look(
            std::fs::read_dir(format!("/proc/{pid}/fd")).map(|fds| {
                fds.flatten().any(|fd| {
                    std::fs::read_link(fd.path()).is_ok_and(|p| inside(&p.to_string_lossy(), &dir))
                })
            }),
            "fds",
        )?;
        // A binary run from the directory, or a library mapped from it: neither is a cwd or an fd.
        look(
            std::fs::read_link(format!("/proc/{pid}/exe")).map(|p| {
                let p = p.to_string_lossy();
                inside(p.strip_suffix(" (deleted)").unwrap_or(&p), &dir)
            }),
            "exe",
        )?;
        look(
            std::fs::read_to_string(format!("/proc/{pid}/maps")).map(|maps| {
                maps.lines().any(|l| {
                    // `addr perms offset dev inode  path`: the first `/` starts the path.
                    l.find('/').is_some_and(|i| {
                        let p = &l[i..];
                        inside(p.strip_suffix(" (deleted)").unwrap_or(p), &dir)
                    })
                })
            }),
            "maps",
        )?;
        if !hit && unreadable {
            let named = ["cmdline", "environ"].iter().any(|f| {
                std::fs::read(format!("/proc/{pid}/{f}")).is_ok_and(|b| blob_names_dir(&b, &dir))
            });
            if named {
                hit = true;
            } else {
                probe.unseen.push(pid);
            }
        }
        if hit {
            probe.holders.push(pid);
        }
    }
    // An empty or foreign /proc (not mounted, another pid namespace) lists nobody: no proof.
    if !saw_me {
        return Err("/proc does not list this process: no process table".into());
    }
    probe.holders.sort_unstable();
    probe.unseen.sort_unstable();
    Ok(probe)
}

#[cfg(not(target_os = "linux"))]
fn linux_open_in(_dir: &Path) -> Result<Probe, String> {
    Ok(Probe::default())
}

/// Waits up to `max` for every process rooted in `dir` to leave; what is still there after.
/// A pane's own hooks (a statusline script) outlive the pane by a second or so: a retire hook
/// that refuses a tree with processes in it would refuse a tree that is about to be free.
pub async fn wait_free(dir: &Path, max: std::time::Duration) -> Vec<u32> {
    let end = tokio::time::Instant::now() + max;
    loop {
        let d = dir.to_path_buf();
        let left = tokio::task::spawn_blocking(move || rooted_in(&d))
            .await
            .unwrap_or_default();
        if left.is_empty() || tokio::time::Instant::now() >= end {
            return left;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// The working directory of a live process on this machine.
pub fn cwd_of(pid: u32) -> Option<String> {
    if cfg!(target_os = "linux") {
        return std::fs::read_link(format!("/proc/{pid}/cwd"))
            .ok()
            .map(|p| p.to_string_lossy().into_owned());
    }
    let out = std::process::Command::new(lsof_path())
        .args(["-a", "-p", &pid.to_string(), "-d", "cwd", "-Fn"])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|l| l.strip_prefix('n').map(str::to_string))
}

/// `cwd` inside `dir` (`dir` itself or under it).
pub fn inside(cwd: &str, dir: &str) -> bool {
    cwd == dir || cwd.starts_with(&format!("{dir}/"))
}

/// Whether a live keep covers `pid` in this process table: the pid itself, or a descendant
/// of the still-running process the keep named, inside that keep's cwd tree and started at
/// or after it. Callers about to signal use the live table so a keep written after the last
/// scan still vetoes the signal.
pub fn keep_covers(
    state: &crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> bool {
    let Some(p) = procs.0.get(&pid) else {
        return false;
    };
    state
        .covering_keep(
            host,
            pid,
            p.started,
            p.cwd.as_deref(),
            |k| {
                procs.0.get(&k.pid).and_then(|x| x.started) == Some(k.started)
                    && procs.under_any(pid, &HashSet::from([k.pid]))
            },
            now,
        )
        .is_some()
}

/// Whether `pid` may be a keep-covered descendant whose cover cannot be proved because its
/// own cwd is unreadable. Only a live keep whose process still runs the named attempt and
/// whose descendant `pid` is — inside the time bound the cover declares — makes this true;
/// callers about to prove or signal it fail closed.
pub fn keep_cover_unknown(
    state: &crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> bool {
    !keeps_cover_unknown_if(state, procs, host, pid, |k| state.keep_live(k, now)).is_empty()
}

fn keeps_cover_unknown_if<'a>(
    state: &'a crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    live: impl Fn(&crate::state::Kept) -> bool,
) -> Vec<&'a crate::state::Kept> {
    let Some(p) = procs.0.get(&pid) else {
        return Vec::new();
    };
    if p.cwd.is_some() {
        return Vec::new();
    }
    let Some(started) = p.started else {
        return Vec::new();
    };
    state
        .kepts()
        .filter(|k| {
            k.host == host
                && k.pid != pid
                && k.cwd.is_some()
                && live(k)
                && started >= k.started
                && procs.0.get(&k.pid).and_then(|x| x.started) == Some(k.started)
                && procs.under_any(pid, &HashSet::from([k.pid]))
        })
        .collect()
}

/// The keep covering `pid` under the automation rule: an `until`-less keep lapsed only
/// because its owner is down still blocks automatic proof or stop.
fn covering_keeps_for_automation<'a>(
    state: &'a crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> Vec<&'a crate::state::Kept> {
    let Some(p) = procs.0.get(&pid) else {
        return Vec::new();
    };
    state.covering_keeps_for_automation(
        host,
        pid,
        p.started,
        p.cwd.as_deref(),
        |k| {
            procs.0.get(&k.pid).and_then(|x| x.started) == Some(k.started)
                && procs.under_any(pid, &HashSet::from([k.pid]))
        },
        now,
    )
}

/// `keep_covers` with the automation rule: an `until`-less keep lapsed only because its
/// owner is down still blocks automatic proof or stop.
pub fn keep_covers_for_automation(
    state: &crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> bool {
    !covering_keeps_for_automation(state, procs, host, pid, now).is_empty()
}

/// The keep that may cover `pid`, with the automation liveness rule, when its unreadable
/// cwd cannot disprove the cover.
fn covering_keeps_unknown_for_automation<'a>(
    state: &'a crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> Vec<&'a crate::state::Kept> {
    keeps_cover_unknown_if(state, procs, host, pid, |k| {
        k.until.is_none() || state.keep_live(k, now)
    })
}

/// `keep_cover_unknown` with the automation liveness rule.
pub fn keep_cover_unknown_for_automation(
    state: &crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
) -> bool {
    !covering_keeps_unknown_for_automation(state, procs, host, pid, now).is_empty()
}

/// Whether a stop that ends `retiring`'s own keeps must still spare `pid` for another
/// agent's cover — proved, or undecidable from an unreadable cwd.
pub fn keep_protected_except(
    state: &crate::state::State,
    procs: &Procs,
    host: &str,
    pid: u32,
    now: DateTime<Utc>,
    retiring: &str,
) -> bool {
    covering_keeps_for_automation(state, procs, host, pid, now)
        .iter()
        .any(|k| k.agent != retiring)
        || covering_keeps_unknown_for_automation(state, procs, host, pid, now)
            .iter()
            .any(|k| k.agent != retiring)
}

/// `dir` with its symlinks resolved, as a process's cwd is reported (macOS's `/var` is
/// `/private/var`); as given when it cannot be resolved.
pub fn real(dir: &str) -> String {
    std::fs::canonicalize(dir).map_or_else(|_| dir.to_string(), |p| p.to_string_lossy().into())
}

/// `pid` and its ancestors in `procs`.
pub fn lineage(procs: &Procs, pid: u32) -> HashSet<u32> {
    let mut out = HashSet::from([pid]);
    let mut at = pid;
    while let Some(p) = procs.0.get(&at).map(|p| p.ppid) {
        if p == 0 || !out.insert(p) {
            break;
        }
        at = p;
    }
    out
}

/// `lsof -Fpn` output → pid → path of each `n` line (one per pid with `-d cwd`).
fn parse_lsof_cwds(s: &str) -> BTreeMap<u32, String> {
    let (mut out, mut pid) = (BTreeMap::new(), None);
    for l in s.lines() {
        if let Some(p) = l.strip_prefix('p') {
            pid = p.parse().ok();
        } else if let (Some(n), Some(p)) = (l.strip_prefix('n'), pid) {
            out.insert(p, n.to_string());
        }
    }
    out
}

/// `procs` with every cwd it can have: /proc gives them on Linux; elsewhere (macOS `ps` has
/// none) `lsof`'s answer fills them in. `None` when no cwd can be read: then no worktree is
/// known to be empty.
pub fn with_cwds(mut procs: Procs, lsof: impl FnOnce() -> Option<String>) -> Option<Procs> {
    if procs.0.values().any(|p| p.cwd.is_some()) {
        return Some(procs);
    }
    let cwds = parse_lsof_cwds(&lsof()?);
    if cwds.is_empty() {
        return None;
    }
    for (pid, cwd) in cwds {
        if let Some(p) = procs.0.get_mut(&pid) {
            p.cwd = Some(cwd);
        }
    }
    Some(procs)
}

/// Every process on this machine with its cwd, or `None` when cwds cannot be read.
pub fn table() -> Option<Procs> {
    with_cwds(Procs::read(), || {
        let out = std::process::Command::new(lsof_path())
            .args(["-w", "-a", "-d", "cwd", "-Fpn"])
            .output()
            .ok()?;
        Some(String::from_utf8_lossy(&out.stdout).into_owned())
    })
}

/// `table` off the async runtime, with a bound: a `lsof` walk or a /proc scan blocks a thread
/// of the blocking pool for up to `BLOCK_MAX`, never the runtime itself. `None` when it cannot
/// answer or ran out of time.
pub async fn table_wait() -> Option<Procs> {
    tokio::time::timeout(BLOCK_MAX, tokio::task::spawn_blocking(table))
        .await
        .ok()?
        .ok()?
}

/// Whether a process table is evidence enough for absence-based clears. An empty table is
/// broken, not proof every process died; one with no working directories at all cannot
/// re-prove cwd-backed scan state, so clearing from it would turn a failed `lsof` read into
/// mass loss of proof.
pub fn clear_safe(procs: &Procs) -> bool {
    !procs.0.is_empty() && procs.0.values().any(|p| p.cwd.is_some())
}

/// Longest a blocking machine read (`lsof`, `du`) may take before the caller moves on without it.
const BLOCK_MAX: std::time::Duration = std::time::Duration::from_secs(30);

/// What a stopper asks before signalling: whether outside proof protects this pid in this table.
pub type Protect<'a> = dyn Fn(&Procs, u32) -> bool + Send + Sync + 'a;

/// A process still rooted in a worktree that a retire or a clean stops.
#[derive(Debug, Clone, PartialEq)]
pub struct Leftover {
    pub pid: u32,
    /// Tells the process from a later one that reused its pid.
    pub started: Option<DateTime<Utc>>,
    pub command: String,
}

/// Seconds between TERM and KILL for leftovers, as `agent-fleet kill`'s default.
pub const GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Descendants of still-proved leftovers that stayed inside one of their process groups. A
/// descendant that left the group — a mux pane in the server's own session, a setsid'd daemon —
/// is a tree of its own. The fleet's own pids and anything under them are never signalled,
/// whatever the parentage says.
fn sweep_group(
    procs: &Procs,
    them: &[&Leftover],
    extra: &mut Vec<Leftover>,
    signalled: &mut HashSet<u32>,
    protected: &(dyn Fn(&Procs, u32) -> bool + Send + Sync),
) {
    let guarded = fleet_pids(procs);
    let groups: HashSet<u32> = them
        .iter()
        .filter_map(|l| procs.0.get(&l.pid).and_then(|p| p.pgid))
        .collect();
    let mut leak: HashMap<u32, String> = them.iter().map(|l| (l.pid, String::new())).collect();
    descendants(procs, &mut leak);
    for pid in leak.keys().copied() {
        let Some(p) = procs.0.get(&pid) else { continue };
        if signalled.contains(&pid)
            || them.iter().any(|l| l.pid == pid)
            || p.zombie
            || p.started.is_none()
            || p.pgid.is_none_or(|g| !groups.contains(&g))
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || protected(procs, pid)
        {
            continue;
        }
        signalled.insert(pid);
        // SAFETY: kill only sends a signal; this pid is a descendant of a proved leftover in
        // one of their process groups, and fleet-owned processes are excluded above.
        unsafe { libc::kill(pid as i32, libc::SIGTERM) };
        extra.push(Leftover {
            pid,
            started: p.started,
            command: p.args.clone().unwrap_or_else(|| p.name.clone()),
        });
    }
}

/// TERM, then KILL after `grace`, each of `them` still in `dir`, plus the descendants still
/// inside one's own process group — a proved leftover's group-mates are the same leak
/// wherever they run, so they are matched by identity (pid + start) instead of cwd, and the
/// sweep re-runs while one stands so a post-snapshot fork is not a pardon. A descendant that
/// made its own session or group — a mux pane, a setsid'd daemon — is a tree of its own and
/// is never signalled, as are the fleet's own pids and anything under them. The table is
/// re-read before each signal, and a pid whose start time changed (reused) is never hit.
/// `Err` when one survives: the worktree then stays.
#[cfg(test)]
pub async fn stop(
    them: &[Leftover],
    dir: &str,
    grace: std::time::Duration,
) -> Result<String, String> {
    let no_protect = |_: &Procs, _: u32| false;
    stop_guarded(them, dir, grace, &no_protect).await
}

/// `stop`, with `protected` naming a pid the proof outside this function may not signal (a
/// live keep's cover, proved or undecidable). A protected named leftover refuses the whole
/// stop before TERM; the group sweep honors it too.
pub async fn stop_guarded(
    them: &[Leftover],
    dir: &str,
    grace: std::time::Duration,
    protected: &(dyn Fn(&Procs, u32) -> bool + Send + Sync),
) -> Result<String, String> {
    let dir = &real(dir);
    let still = |procs: &Procs, l: &Leftover| {
        procs.0.get(&l.pid).is_some_and(|p| {
            p.started.is_some()
                && p.started == l.started
                && p.cwd.as_deref().is_some_and(|c| inside(c, dir))
        })
    };
    // SAFETY: kill only sends a signal; every pid signalled just passed `still` — same
    // process (pid + start time), still rooted in `dir` — so a recycled pid is never hit.
    let signal = |pid: u32, sig| unsafe { libc::kill(pid as i32, sig) };
    let read = || async {
        table_wait()
            .await
            .ok_or_else(|| "processes unknown: no cwd readable".to_string())
    };
    // Identity for the children swept up below: cwd outside `dir` was never their proof, so
    // they are matched by pid + start alone. A zombie is already dead (an init late to reap
    // is not "still runs"), and no start time means identity cannot be proved — no signal.
    let same = |procs: &Procs, l: &Leftover| {
        procs
            .0
            .get(&l.pid)
            .is_some_and(|p| !p.zombie && p.started.is_some() && p.started == l.started)
    };
    let now = read().await?;
    let them: Vec<&Leftover> = them.iter().filter(|l| still(&now, l)).collect();
    if let Some(l) = them.iter().find(|l| protected(&now, l.pid)) {
        return Err(format!(
            "pid {} is covered by a keep; stopped nothing",
            l.pid
        ));
    }
    let mut extra: Vec<Leftover> = Vec::new();
    let mut signalled: HashSet<u32> = HashSet::new();
    for l in &them {
        signal(l.pid, libc::SIGTERM);
    }
    sweep_group(&now, &them, &mut extra, &mut signalled, protected);
    let deadline = std::time::Instant::now() + grace;
    let mut left = them.clone();
    let mut left_x = extra.clone();
    while !(left.is_empty() && left_x.is_empty()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let now = read().await?;
        left.retain(|l| still(&now, l));
        // A leftover still standing may have forked since the last read — its young are the
        // same leak; the one-shot snapshot that missed them is not a pardon.
        sweep_group(&now, &left, &mut extra, &mut signalled, protected);
        left_x = extra.iter().filter(|l| same(&now, l)).cloned().collect();
    }
    let now = read().await?;
    let mut killed: HashSet<u32> = HashSet::new();
    for l in &left {
        if still(&now, l) && !protected(&now, l.pid) {
            signal(l.pid, libc::SIGKILL);
            killed.insert(l.pid);
        }
    }
    for l in &left_x {
        if same(&now, l) && !protected(&now, l.pid) {
            signal(l.pid, libc::SIGKILL);
            killed.insert(l.pid);
        }
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let now = read().await?;
    let survived = left
        .iter()
        .find(|l| still(&now, l))
        .map(|l| l.pid)
        .or_else(|| left_x.iter().find(|l| same(&now, l)).map(|l| l.pid));
    if let Some(pid) = survived {
        return Err(format!("pid {pid} still runs"));
    }
    let said: Vec<String> = them
        .iter()
        .map(|l| {
            if killed.contains(&l.pid) {
                return format!("{} KILL", l.pid);
            }
            // Same pid, same start, but no longer in `dir`: it left, no signal took it.
            let moved = now.0.get(&l.pid).is_some_and(|p| p.started == l.started);
            let how = if moved { "left" } else { "TERM" };
            format!("{} {how}", l.pid)
        })
        .chain(extra.iter().map(|l| {
            let how = if killed.contains(&l.pid) {
                "KILL"
            } else {
                "TERM"
            };
            format!("{} {how}", l.pid)
        }))
        .collect();
    Ok(format!("stopped {}", said.join(", ")))
}

/// Stop processes selected by a proof outside this function, identity-checked by pid and start
/// time before every signal, plus the descendants still inside one's own process group. No
/// start time or a zombie means no signal; one fleet-owned target means nothing is signalled.
#[cfg(test)]
pub async fn stop_identified(
    them: &[Leftover],
    grace: std::time::Duration,
) -> Result<String, String> {
    let no_protect = |_: &Procs, _: u32| false;
    stop_identified_guarded(them, grace, &no_protect).await
}

/// `stop_identified`, with `protected` naming a pid the proof outside this function may not
/// signal (a live keep's cover, proved or undecidable). Both the targets and the group
/// members swept up with them honor it.
pub async fn stop_identified_guarded(
    them: &[Leftover],
    grace: std::time::Duration,
    protected: &(dyn Fn(&Procs, u32) -> bool + Send + Sync),
) -> Result<String, String> {
    if them.is_empty() {
        return Err("no processes named".into());
    }
    let read = || async {
        table_wait()
            .await
            .ok_or_else(|| "processes unknown: no cwd readable".to_string())
    };
    // Identity is pid + start time; a zombie has already exited and no start time proves nothing.
    let same = |procs: &Procs, l: &Leftover| {
        procs
            .0
            .get(&l.pid)
            .is_some_and(|p| !p.zombie && p.started.is_some() && p.started == l.started)
    };
    let now = read().await?;
    let guarded = fleet_pids(&now);
    for l in them {
        if now.0.contains_key(&l.pid)
            && (guarded.contains(&l.pid) || now.under_any(l.pid, &guarded))
        {
            return Err(format!("pid {} is fleet-owned; stopped nothing", l.pid));
        }
    }
    if let Some(l) = them
        .iter()
        .find(|l| same(&now, l) && protected(&now, l.pid))
    {
        return Err(format!(
            "pid {} is covered by a keep; stopped nothing",
            l.pid
        ));
    }
    let targets: Vec<Leftover> = them.iter().filter(|l| same(&now, l)).cloned().collect();
    if targets.is_empty() {
        return Err("no proved process remains".into());
    }
    // SAFETY: kill only sends a signal; every target signalled below has just been matched by
    // pid and start time, so a pid reused after the proof is never hit.
    let signal = |pid: u32, sig| unsafe { libc::kill(pid as i32, sig) };
    for l in &targets {
        signal(l.pid, libc::SIGTERM);
    }
    let mut extra: Vec<Leftover> = Vec::new();
    let mut signalled: HashSet<u32> = HashSet::new();
    let target_refs: Vec<&Leftover> = targets.iter().collect();
    sweep_group(&now, &target_refs, &mut extra, &mut signalled, protected);
    let deadline = std::time::Instant::now() + grace;
    let mut left = targets.clone();
    let mut left_x = extra.clone();
    while !(left.is_empty() && left_x.is_empty()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let now = read().await?;
        left.retain(|l| same(&now, l));
        // A target still standing may have forked since the last read — its young are the same
        // leak; the one-shot snapshot that missed them is not a pardon.
        let left_refs: Vec<&Leftover> = left.iter().collect();
        sweep_group(&now, &left_refs, &mut extra, &mut signalled, protected);
        left_x = extra.iter().filter(|l| same(&now, l)).cloned().collect();
    }
    let mut killed: HashSet<u32> = HashSet::new();
    if !left.is_empty() || !left_x.is_empty() {
        let now = read().await?;
        for l in left.iter().chain(&left_x) {
            if same(&now, l) && !protected(&now, l.pid) {
                signal(l.pid, libc::SIGKILL);
                killed.insert(l.pid);
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let now = read().await?;
        if let Some(l) = left.iter().chain(&left_x).find(|l| same(&now, l)) {
            return Err(format!("pid {} still runs", l.pid));
        }
    }
    let said: Vec<String> = targets
        .iter()
        .map(|l| {
            let how = if killed.contains(&l.pid) {
                "KILL"
            } else {
                "TERM"
            };
            format!("{} {how}", l.pid)
        })
        .chain(extra.iter().map(|l| {
            let how = if killed.contains(&l.pid) {
                "KILL"
            } else {
                "TERM"
            };
            format!("{} {how}", l.pid)
        }))
        .collect();
    Ok(format!("stopped {}", said.join(", ")))
}

/// Session multiplexers a user owns wherever they run. One launched inside the tree
/// daemonizes — reparented, its own session — and keeps the tree as its cwd, which reads
/// exactly like a leftover root; what `stop` would then signal is every pane the server
/// holds, wherever those panes run. A mux is never a leftover and nothing under it is ours.
const MUXES: &[&str] = &["tmux", "screen", "zellij", "abduco", "dtach"];

/// A multiplexer by any of the names it takes: `comm` can carry a suffix (`tmux: server`)
/// or a case (a daemonized `SCREEN`), and argv0's basename is a fallback for both.
fn mux_named(p: &Proc) -> bool {
    fn base(s: &str) -> &str {
        let s = s.rsplit('/').next().unwrap_or(s).trim_start_matches('-');
        s.split(':').next().unwrap_or(s)
    }
    let argv0 = p.args.as_deref().and_then(|a| a.split_whitespace().next());
    std::iter::once(p.name.as_str())
        .chain(argv0)
        .any(|n| MUXES.iter().any(|m| base(n).eq_ignore_ascii_case(m)))
}

/// A login shell: argv0 carries the `-` mark (`-zsh`) sshd and terminals start a person's
/// session with — `comm` drops the dash, so argv is what `kill`'s `login_shells` reads too.
/// What one holds is a person's session: never signalled, and nothing under it is the
/// fleet's.
fn login_shell(p: &Proc) -> bool {
    p.args
        .as_deref()
        .and_then(|a| a.split_whitespace().next())
        .is_some_and(|argv0| argv0.starts_with('-'))
}

/// Pids that must never be a retiring agent's leftovers: the multiplexer, an `agent-fleet`
/// process (the host, a running retire or kill — another agent's CLI included), every agent
/// program (`kill::AGENTS`), a session multiplexer's server (`MUXES`), and what detaches to
/// init by design (`detached_by_design`: an ssh ControlMaster, a live Chrome's crashpad
/// handler). Anything under one of them is somebody else's too.
pub(crate) fn fleet_pids(procs: &Procs) -> HashSet<u32> {
    let mut out: HashSet<u32> = procs
        .0
        .iter()
        .filter(|(_, p)| {
            p.name == "herdr"
                || p.name == "agent-fleet"
                || crate::kill::AGENTS.contains(&p.name.as_str())
                || mux_named(p)
        })
        .map(|(&pid, _)| pid)
        .collect();
    out.extend(detached_by_design(procs));
    out
}

/// What attribution never signals (#449): `fleet_pids`, plus a person's login shell —
/// a mark it carries makes nobody's proof and nothing under it is stopped on one. The
/// tree sweeps keep the `fleet_pids` floor: a dead pane's own reparented shell is the
/// sweep's business, not a mark's.
pub(crate) fn nosignal_pids(procs: &Procs) -> HashSet<u32> {
    let mut out = fleet_pids(procs);
    out.extend(
        procs
            .0
            .iter()
            .filter(|(_, p)| login_shell(p))
            .map(|(&pid, _)| pid),
    );
    out
}

/// The processes still rooted in `dir`, split by who can still claim them. `own` must be
/// PROVED the retiring agent's: a `reparented` process (its launcher is gone — ppid 1, a
/// service manager, a dead group leader) or a descendant of one; anything with a live parent
/// chain the fleet cannot name is `foreign` (an ssh shell, an editor, a tmux session running
/// in the tree) and a retire refuses on it rather than stop it. A live pane's descendant and
/// the caller's own tree are `foreign` whatever their cwd; a zombie counts as neither.
pub fn occupants(procs: &Procs, dir: &str, me: &HashSet<u32>) -> (Vec<Leftover>, Vec<String>) {
    let dir = &real(dir);
    let mut guarded = fleet_pids(procs);
    // A service manager's own is foreign too: a retire must not signal it.
    guarded.extend(
        procs
            .0
            .iter()
            .filter(|(_, p)| p.service.is_some())
            .map(|(&pid, _)| pid),
    );
    let in_dir = |pid: u32| {
        procs
            .0
            .get(&pid)
            .is_some_and(|p| !p.zombie && p.cwd.as_deref().is_some_and(|c| inside(c, dir)))
    };
    // Two passes: the reparented roots, then their in-dir descendants (a leftover's children
    // are not reparented themselves but are part of the same leaked tree).
    let roots: HashSet<u32> = procs
        .0
        .keys()
        .filter(|&&pid| {
            in_dir(pid)
                && !me.contains(&pid)
                && !guarded.contains(&pid)
                && !procs.under_any(pid, &guarded)
                && reparented(procs, pid)
        })
        .copied()
        .collect();
    let (mut own, mut foreign) = (Vec::new(), BTreeSet::new());
    for (&pid, p) in &procs.0 {
        if !in_dir(pid) {
            continue;
        }
        if me.contains(&pid)
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || !(roots.contains(&pid) || procs.under_any(pid, &roots))
        {
            foreign.insert(p.name.clone());
        } else {
            own.push(Leftover {
                pid,
                started: p.started,
                command: p.args.clone().unwrap_or_else(|| p.name.clone()),
            });
        }
    }
    own.sort_by_key(|l| l.pid);
    (own, foreign.into_iter().collect())
}

/// Whether `pid`'s own process is unattributed: reparented to init or a user's service
/// manager, or a member of a process group whose leader is dead — the proofs `stray` and the
/// worktree orphans share.
pub fn reparented(procs: &Procs, pid: u32) -> bool {
    let Some(p) = procs.0.get(&pid) else {
        return false;
    };
    let parent = procs.0.get(&p.ppid);
    if p.ppid == 1 || parent.is_some_and(|x| matches!(x.name.as_str(), "systemd" | "launchd")) {
        return true;
    }
    // A dead group leader alone proves nothing — a pipeline's leader exits while the shell
    // that still parents its members lives on. It counts only with the parent gone too.
    p.pgid
        .is_some_and(|g| g != pid && !procs.0.contains_key(&g))
        && parent.is_none_or(|x| x.zombie)
}

/// The floor for the worktree proofs, as `STRAY_LEADER_MIN`'s: long enough that a process
/// mid-`exec`, its leader gone for a breath, is not caught in the gap.
pub const ORPHAN_MIN: chrono::Duration = STRAY_LEADER_MIN;

/// The floor for `unheld_strays`: an unheld tree may be one a person or an agent made by hand
/// (over ssh, say) and still runs a job in, so a stray there, idle or busy, waits as long as
/// the repository's own worktree sweep does (`--proc-age-min 10`) before it is proved (#366).
pub const UNHELD_MIN: chrono::Duration = chrono::Duration::minutes(10);

/// Whether the same process attempt used no CPU between the two samples. A pid alone never
/// carries evidence across an exec or reuse: the start instant is the attempt's identity.
fn idle_same_attempt(before: &Procs, pid: u32, p: &Proc) -> bool {
    before
        .0
        .get(&pid)
        .is_some_and(|b| b.started.is_some() && b.started == p.started && b.cpu_ms == p.cpu_ms)
}

/// Where a leftover may prove an orphan, and where it may not. `retired` — linked worktrees
/// on disk no up agent is assigned — and `gone` — recorded worktrees no longer on disk — are
/// graves; `live` is every other known worktree (a live agent's, a main checkout, one no
/// spawn produced): a process rooted inside any of them is never proved, even when that
/// worktree nests under a grave's path. `in_deleted` carries the pids `by_worktree` already
/// grouped under a gone root.
pub struct Graves<'a> {
    pub retired: &'a [String],
    pub gone: &'a [String],
    pub live: &'a [String],
    pub in_deleted: &'a HashSet<u32>,
}

/// Orphans a retired or missing worktree left behind, beyond what `stray` and `lock_orphan`
/// prove: a process `reparented` (or whose group leader is dead) whose cwd lies inside a
/// `graves` worktree and that is idle (no CPU between `before` and `procs`) or at least `min`
/// old. `exclude` and anything under the fleet's own names are never proved; neither is a
/// process in a main checkout or a live agent's worktree, and neither is a zombie. `why` is
/// the proof, as `proc.orphaned` reports it.
pub fn worktree_orphans(
    procs: &Procs,
    before: &Procs,
    graves: &Graves<'_>,
    exclude: &HashSet<u32>,
    now: DateTime<Utc>,
    min: chrono::Duration,
) -> HashMap<u32, &'static str> {
    let guarded = fleet_pids(procs);
    let mut out = HashMap::new();
    for (&pid, p) in &procs.0 {
        if p.zombie
            || exclude.contains(&pid)
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || !reparented(procs, pid)
        {
            continue;
        }
        let Some(cwd) = p.cwd.as_deref() else {
            continue;
        };
        if graves.live.iter().any(|l| inside(cwd, l)) {
            continue;
        }
        let why = if graves.in_deleted.contains(&pid) || graves.gone.iter().any(|g| inside(cwd, g))
        {
            "worktree gone"
        } else if graves.retired.iter().any(|r| inside(cwd, r)) {
            "worktree retired"
        } else {
            continue;
        };
        let idle = idle_same_attempt(before, pid, p);
        let old = p.started.is_some_and(|s| now - s >= min);
        if idle || old {
            out.insert(pid, why);
        }
    }
    out
}

/// The `why` of a reparented process found inside a worktree an agent still runs: the fleet
/// reports it (#230's leak made visible where the tree lives) but never proves it killable —
/// a live agent's tree is its own business (its agent can still `kill` the stray itself).
/// `doctor` shows it without a kill hint.
pub const LIVE_WHY: &str = "stray in a live worktree";

/// The `why` of a reparented process inside a linked worktree no live agent is assigned and
/// no spawn in flight claims: proved, so `agent-fleet kill` may take it. The tree itself still
/// exists; what is gone is the agent that could clean up after it.
pub const UNHELD_WHY: &str = "stray in an unheld worktree";

/// Strays in `trees` with the proofs `worktree_orphans` applies (`reparented`, idle or `min`
/// old, nobody else's) — except an `UNHELD_WHY` kill proof, which needs `min` age whatever idle
/// says (an unknown start time proves nothing): a job waiting on a browser or the network looks
/// idle between two samples.
fn strays_in(
    procs: &Procs,
    before: &Procs,
    trees: &[String],
    exclude: &HashSet<u32>,
    now: DateTime<Utc>,
    min: chrono::Duration,
    why: &'static str,
) -> HashMap<u32, &'static str> {
    let idle_proves = why != UNHELD_WHY;
    let guarded = fleet_pids(procs);
    let mut out = HashMap::new();
    for (&pid, p) in &procs.0 {
        if p.zombie
            || exclude.contains(&pid)
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || !reparented(procs, pid)
            || !p
                .cwd
                .as_deref()
                .is_some_and(|c| trees.iter().any(|t| inside(c, t)))
        {
            continue;
        }
        let idle = idle_same_attempt(before, pid, p);
        let old = p.started.is_some_and(|s| now - s >= min);
        if (idle_proves && idle) || old {
            out.insert(pid, why);
        }
    }
    out
}

/// Whether directory name `dir` is agent `name`'s: the name itself, or the name followed by
/// `-` or `.` (`dv-1`, `dv-1-check`, `dv-1.old`; never `dv-10` or `dv-1x`). The same rule as
/// agent-named cache directories.
pub fn named_for(dir: &str, name: &str) -> bool {
    dir == name
        || dir
            .strip_prefix(name)
            .is_some_and(|rest| rest.starts_with('-') || rest.starts_with('.'))
}

/// The one name among `names` that directory `dir` is named for. Two claimants (`dv-1` and
/// `dv-1-shots` both claim `dv-1-shots-x`) make it nobody's: never guess whose it is.
pub fn owner_name<'a>(dir: &str, names: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    let mut m = names.into_iter().filter(|n| named_for(dir, n));
    let one = m.next()?;
    m.next().is_none().then_some(one)
}

/// The linked worktrees under `root` whose directory is named for exactly one of `names` (the
/// live agents on this host): a scratch tree an agent made itself, as `<name>-check`, is held
/// by that agent, never kill ground, until the agent is gone (#317).
pub fn named_worktrees(all: &[(String, bool)], root: &str, names: &[&str]) -> Vec<String> {
    all.iter()
        .filter(|(path, linked)| *linked && inside(path, root) && path != root)
        .filter(|(path, _)| {
            Path::new(path)
                .file_name()
                .and_then(|f| f.to_str())
                .and_then(|dir| owner_name(dir, names.iter().copied()))
                .is_some()
        })
        .map(|(path, _)| path.clone())
        .collect()
}

/// Strays in `trees` — the linked worktrees no live agent holds and no spawn claims — proved
/// killable as `UNHELD_WHY` once it is `UNHELD_MIN` old, idle or not: a job waiting on a
/// browser or the network looks idle between two samples.
pub fn unheld_strays(
    procs: &Procs,
    before: &Procs,
    trees: &[String],
    exclude: &HashSet<u32>,
    now: DateTime<Utc>,
) -> HashMap<u32, &'static str> {
    strays_in(procs, before, trees, exclude, now, UNHELD_MIN, UNHELD_WHY)
}

/// Strays in `trees` — the worktrees up agents are assigned — with the same proofs
/// `worktree_orphans` applies (`reparented`, idle or `min` old, nobody else's): reported, not
/// killed. A `proc.orphaned` with `LIVE_WHY` is what `doctor::killable` skips on purpose.
pub fn live_strays(
    procs: &Procs,
    before: &Procs,
    trees: &[String],
    exclude: &HashSet<u32>,
    now: DateTime<Utc>,
    min: chrono::Duration,
) -> HashMap<u32, &'static str> {
    strays_in(procs, before, trees, exclude, now, min, LIVE_WHY)
}

// ---------- attribution: who a reparented process still belongs to (#449) ----------

/// The fleet's mark in a process's environment, inherited by every child however it
/// detaches: the job id `AGENT_FLEET_JOB` (`run --detach` sets it on the job it leads),
/// and the herdr pane pair `HERDR_SESSION` + `HERDR_PANE_ID` every pane's child carries.
/// `AGENT_FLEET_AGENT` is the human's CLI identity — anyone may export it, so it
/// attributes nobody. A `None` field means the variable is absent; an environment that
/// cannot be read at all (`env_mark` gives `None`) is unknown — never "not owned".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marks {
    /// `AGENT_FLEET_JOB`: a full `agent:<host>/<session>/<name>` id.
    pub agent: Option<String>,
    /// `(HERDR_SESSION, HERDR_PANE_ID)` — both, or no pane marker.
    pub pane: Option<(String, String)>,
}

/// The markers in a NUL-separated `KEY=VALUE` environment blob (`/proc/*/environ` on
/// Linux, the `kern.procargs2` tail on macOS).
pub fn marks_of_env(blob: &[u8]) -> Marks {
    let (mut agent, mut pane, mut session) = (None, None, None);
    for e in blob.split(|&b| b == 0) {
        let Ok(e) = std::str::from_utf8(e) else {
            continue;
        };
        let Some((k, v)) = e.split_once('=') else {
            continue;
        };
        match k {
            "AGENT_FLEET_JOB" => agent = Some(v.to_string()),
            "HERDR_PANE_ID" => pane = Some(v.to_string()),
            "HERDR_SESSION" => session = Some(v.to_string()),
            _ => {}
        }
    }
    let mut m = Marks {
        agent: agent.filter(|a| a.starts_with("agent:")),
        pane: None,
    };
    if let (Some(s), Some(p)) = (session, pane)
        && !s.is_empty()
        && !p.is_empty()
    {
        m.pane = Some((s, p));
    }
    m
}

/// `pid`'s markers, or `None` when its environment cannot be read (another uid, a hardened
/// or non-dumpable process, or it is gone): unknown, never "no marker".
pub fn env_mark(pid: u32) -> Option<Marks> {
    env_blob(pid).map(|b| marks_of_env(&b))
}

#[cfg(target_os = "linux")]
fn env_blob(pid: u32) -> Option<Vec<u8>> {
    std::fs::read(format!("/proc/{pid}/environ")).ok()
}

/// The environment of `pid` from `kern.procargs2`: `argc`, the exec path (NUL padded), the
/// `argc` argv strings, then the environment to the blob's end.
#[cfg(target_os = "macos")]
fn env_blob(pid: u32) -> Option<Vec<u8>> {
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as i32];
    let mut size = 0usize;
    // SAFETY: sysctl with a null oldp only sizes the buffer; the second call fills it.
    let r = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as u32,
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if r != 0 || size == 0 {
        return None;
    }
    let mut buf = vec![0u8; size];
    let r = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as u32,
            buf.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if r != 0 {
        return None;
    }
    let argc = i32::from_ne_bytes(buf.get(..4)?.try_into().ok()?).max(0) as usize;
    let mut rest = &buf[4..];
    let e = rest.iter().position(|&b| b == 0)? + 1;
    rest = &rest[e..];
    while rest.first() == Some(&0) {
        rest = &rest[1..];
    }
    for _ in 0..argc {
        let e = rest.iter().position(|&b| b == 0)? + 1;
        rest = &rest[e..];
    }
    Some(rest.to_vec())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn env_blob(_pid: u32) -> Option<Vec<u8>> {
    None
}

/// Who a marker names: the `AGENT_FLEET_JOB` id itself, else the pane — resolved by time
/// first: the spawn whose `[since, until)` holds the marked process's `started` (a pane is
/// reused; a process belongs to the tenant its start lands under). `panes` — the live
/// holder — is the fallback: for a pane no spawn recorded, or a start at or after the live
/// holder's own spawn. `None` — no marker, a pane no spawn recorded and nobody live, or a
/// start before every tenant.
pub fn mark_owner(
    m: &Marks,
    panes: &PaneOwners,
    spawned: &PaneSpawns,
    started: Option<DateTime<Utc>>,
) -> Option<String> {
    if let Some(a) = &m.agent {
        return Some(a.clone());
    }
    let (sess, pane) = m.pane.as_ref()?;
    let recorded: Vec<_> = spawned
        .iter()
        .filter(|(s, p, ..)| s == sess && p == pane)
        .collect();
    if recorded.is_empty() {
        return panes.get(&(sess.clone(), pane.clone())).cloned();
    }
    if let Some(a) = recorded
        .iter()
        .filter(|(.., since, until)| {
            Some(*since) <= started && until.is_none_or(|u| started < Some(u))
        })
        .max_by_key(|(.., since, _)| *since)
        .map(|(.., a, _, _)| a.clone())
    {
        return Some(a);
    }
    // No recorded tenancy holds the start: only the pane's live holder can still be right,
    // and only for a start at or after its own spawn — a start in an earlier tenant's
    // window that record kept belongs to nobody live.
    let holder = panes.get(&(sess.clone(), pane.clone()))?;
    let holder_since = recorded
        .iter()
        .filter(|(.., a, _, _)| a == holder)
        .map(|(.., since, _)| *since)
        .max();
    match (started, holder_since) {
        (Some(t), Some(s)) if t >= s => Some(holder.clone()),
        (Some(_), Some(_)) => None,
        (None, _) | (Some(_), None) => Some(holder.clone()),
    }
}

/// `(session, pane)` → the agent holding it.
pub type PaneOwners = HashMap<(String, String), String>;

/// `(session, pane, agent, since, until)` per spawn that recorded a pane: `until` is when
/// the tenancy ended — the next spawn on the same pane, or the agent's down time —
/// `None` while it holds.
pub type PaneSpawns = Vec<(String, String, String, DateTime<Utc>, Option<DateTime<Utc>>)>;

/// Every agent id the state ever named — live or not — on `host`: the `agents` map, the
/// `gone` graveyard, spawn requests and `proc.detached` owners, and role holders. A mark
/// naming an id outside it is no attribution an orphan proof may use (#449: a value any
/// human could have set is nobody's proof).
pub fn known_agents(s: &crate::state::State, host: &str) -> HashSet<String> {
    let mut out: HashSet<String> = s
        .agents
        .iter()
        .filter(|(_, a)| a.host == host)
        .map(|(id, _)| id.clone())
        .collect();
    out.extend(s.agents.away_ids().cloned());
    out.extend(
        s.spawns
            .values()
            .filter(|s| s.request.host == host)
            .map(|s| s.request.agent.clone()),
    );
    out.extend(
        s.detached
            .values()
            .filter(|d| d.host == host)
            .map(|d| d.agent.clone()),
    );
    out.extend(s.roles.keys().cloned());
    out
}

/// The pane-mark resolution tables a state's host gives: `(session, pane)` → the live agent
/// holding it, and `(session, pane, agent, since, until)` for every pane a spawn on the
/// host recorded. Shared by `Attrib::of` and `doctor`'s invariant self-check (#449).
pub fn marks_context(s: &crate::state::State, host: &str) -> (PaneOwners, PaneSpawns) {
    let session = |id: &str| {
        id.strip_prefix("agent:")
            .and_then(|r| r.split('/').nth(1))
            .map(str::to_string)
    };
    let panes = s
        .agents
        .iter()
        .filter(|(_, a)| a.host == host)
        .filter_map(|(id, a)| Some(((session(id)?, a.pane.clone()?), id.clone())))
        .collect();
    let mut spawned: PaneSpawns = s
        .spawns
        .values()
        .filter(|sp| sp.request.host == host)
        .filter_map(|sp| {
            Some((
                session(&sp.request.agent)?,
                sp.result()?.pane.clone()?,
                sp.request.agent.clone(),
                sp.since,
                s.agents.away_since(&sp.request.agent),
            ))
        })
        .collect();
    // A tenancy also ends when the pane's next tenant lands: sort by start, then each
    // spawn's `until` is the next one's on the same pane, or its own down — whichever first.
    spawned.sort_by_key(|(.., since, _)| *since);
    for i in 0..spawned.len() {
        let next = spawned[i + 1..]
            .iter()
            .filter(|(s2, p2, ..)| s2 == &spawned[i].0 && p2 == &spawned[i].1)
            .map(|(.., since, _)| *since)
            .min();
        let down = spawned[i].4;
        spawned[i].4 = [next, down].into_iter().flatten().min();
    }
    (panes, spawned)
}

/// One host's attribution context (#449). `env` reads a pid's `Marks` — `env_mark` in
/// production, a fixture in tests. `owner` answers broadly — a live owner's mark, group
/// record or tree cwd spares the process everywhere. `signal_owner` answers narrowly —
/// what a retire may stop and an orphan proof may name: a fleet-issued mark only
/// (`AGENT_FLEET_JOB`, an env-verified `proc.detached` record, or a pane marker whose
/// reparented root's cwd is inside a tree the agent ran).
pub struct Attrib<'a> {
    /// `(session, pane)` → the live agent holding that pane.
    pub panes: PaneOwners,
    /// `(session, pane, agent, since, until)` per spawn on the host that recorded a pane:
    /// a down agent's pane marker still names it through these.
    pub spawned: PaneSpawns,
    /// `run --detach` group id (the leader's pid) → its owner: only records whose leader
    /// is still the recorded process AND whose environment reads `AGENT_FLEET_JOB` of
    /// that agent; an unreadable environment honors nothing.
    pub detached: HashMap<u32, String>,
    /// Linked worktree path → the agent it is assigned, spawned or marked to. A main
    /// checkout is never here: its cwd attributes nobody — a shared checkout's processes
    /// may be the human's.
    pub trees: Vec<(String, String)>,
    /// Every tree a spawn's result names on this host → the agent that ran there: the
    /// pane marker's signal rule checks the leaked root's cwd against it (a linked
    /// worktree, or the shared main checkout of an in-place agent — `spawn` writes the
    /// checkout as `result.worktree` for those).
    pub ran: Vec<(String, String)>,
    /// Every agent id the state named on this host: a mark outside it proves nothing.
    pub known: HashSet<String>,
    /// A pid's `Marks`; injected.
    pub env: Box<dyn Fn(u32) -> Option<Marks> + Send + Sync + 'a>,
    /// `owner`/`signal_owner` answers memoized: a scan asks of every pid, and each answer
    /// walks the ancestors — reading every `/proc/*/environ` on the way more than once is
    /// waste.
    cache: std::cell::RefCell<HashMap<u32, Option<String>>>,
    signal_cache: std::cell::RefCell<HashMap<u32, Option<String>>>,
}

impl<'a> Attrib<'a> {
    /// The context `s` gives for `host` over `procs`: live panes, every pane a spawn
    /// recorded, the `run --detach` groups whose leader still is the recorded process,
    /// and `trees` (the caller knows which linked trees count).
    pub fn of(
        s: &crate::state::State,
        host: &str,
        procs: &Procs,
        trees: Vec<(String, String)>,
        env: impl Fn(u32) -> Option<Marks> + Send + Sync + 'a,
    ) -> Self {
        let (panes, spawned) = marks_context(s, host);
        let mut ran: Vec<(String, String)> = Vec::new();
        for sp in s.spawns.values() {
            if sp.request.host != host {
                continue;
            }
            let Some(w) = sp.result().and_then(|r| r.worktree.as_deref()) else {
                continue;
            };
            let w = real(w);
            if !ran.iter().any(|(p, _)| p == &w) {
                ran.push((w, sp.request.agent.clone()));
            }
        }
        let detached = s
            .detached
            .values()
            .filter(|d| d.host == host)
            .filter(|d| {
                // The record is honored only while the leader is still the recorded
                // process and its environment reads `AGENT_FLEET_JOB` of that agent —
                // an unreadable environment honors nothing.
                procs
                    .0
                    .get(&d.pid)
                    .is_some_and(|p| p.started == Some(d.started))
                    && env(d.pid).as_ref().and_then(|m| m.agent.as_deref())
                        == Some(d.agent.as_str())
            })
            .map(|d| (d.pid, d.agent.clone()))
            .collect();
        Attrib {
            panes,
            spawned,
            detached,
            trees,
            ran,
            known: known_agents(s, host),
            env: Box::new(env),
            cache: std::cell::RefCell::new(HashMap::new()),
            signal_cache: std::cell::RefCell::new(HashMap::new()),
        }
    }

    /// The owner `pid`'s own evidence gives: marker, then `run --detach` group, then a cwd
    /// inside an agent's tree — strongest first. Broad: any of them spares the process.
    fn own(&self, pid: u32, p: &Proc) -> Option<String> {
        if let Some(a) = (self.env)(pid)
            .as_ref()
            .and_then(|m| mark_owner(m, &self.panes, &self.spawned, p.started))
        {
            return Some(a);
        }
        if let Some(a) = p.pgid.and_then(|g| self.detached.get(&g)) {
            return Some(a.clone());
        }
        p.cwd.as_deref().and_then(|c| {
            self.trees
                .iter()
                .filter(|(t, _)| inside(c, t))
                .max_by_key(|(t, _)| t.len())
                .map(|(_, a)| a.clone())
        })
    }

    /// The owner `pid`'s own evidence may SIGNAL for: a `AGENT_FLEET_JOB` mark, a
    /// `proc.detached` group record, or a pane marker whose reparented root's cwd is
    /// inside a tree the agent ran in. A pane mark alone never signals a daemon or a
    /// human's app started from the pane — it spares, no more.
    fn signal_own(&self, procs: &Procs, pid: u32, p: &Proc) -> Option<String> {
        // A leaked root's cwd inside a tree the agent ran backs an inherited mark's
        // claim: a helper that escaped the recorded group — gpg-agent from `git
        // commit -S`, an sccache/gradle daemon a job started — signals only when it
        // also ran where the agent ran.
        let root_in_ran = |a: &str| {
            reparented_root(procs, pid)
                .and_then(|r| procs.0.get(&r))
                .and_then(|r| r.cwd.as_deref())
                .is_some_and(|c| self.ran.iter().any(|(t, o)| o == a && inside(c, t)))
        };
        if let Some(m) = (self.env)(pid) {
            // The job mark signals a member of the recorded `run --detach` group, or a
            // still-parented process — the mark names its own job. A reparented root
            // outside the group needs the root-cwd check like a pane mark does.
            if let Some(a) = m.agent
                && (p.pgid.is_some_and(|g| self.detached.get(&g) == Some(&a))
                    || !reparented(procs, pid)
                    || root_in_ran(&a))
            {
                return Some(a);
            }
            if let Some(a) = mark_owner(
                &Marks {
                    agent: None,
                    pane: m.pane,
                },
                &self.panes,
                &self.spawned,
                p.started,
            ) && root_in_ran(&a)
            {
                return Some(a);
            }
        }
        p.pgid.and_then(|g| self.detached.get(&g)).cloned()
    }

    /// The owner of `pid` or of its nearest attributed ancestor: attribution covers the
    /// whole subtree — a process is its owner's when it or any ancestor is attributed, so
    /// a detached root's descendants stay the owner's however deep they run.
    pub fn owner(&self, procs: &Procs, pid: u32) -> Option<String> {
        if let Some(hit) = self.cache.borrow().get(&pid) {
            return hit.clone();
        }
        let mut at = pid;
        let mut found = None;
        for _ in 0..512 {
            let Some(p) = procs.0.get(&at) else {
                break;
            };
            if let Some(a) = self.own(at, p) {
                found = Some(a);
                break;
            }
            if p.ppid == at || p.ppid <= 1 {
                break;
            }
            at = p.ppid;
        }
        self.cache.borrow_mut().insert(pid, found.clone());
        found
    }

    /// `owner` narrowed to what a retire may stop and an orphan proof may name: `pid` or
    /// the nearest ancestor carrying a fleet-issued attribution. Everything `owner` gives
    /// that this does not is spared — never stopped, never proved.
    pub fn signal_owner(&self, procs: &Procs, pid: u32) -> Option<String> {
        if let Some(hit) = self.signal_cache.borrow().get(&pid) {
            return hit.clone();
        }
        let mut at = pid;
        let mut found = None;
        for _ in 0..512 {
            let Some(p) = procs.0.get(&at) else {
                break;
            };
            if let Some(a) = self.signal_own(procs, at, p) {
                found = Some(a);
                break;
            }
            if p.ppid == at || p.ppid <= 1 {
                break;
            }
            at = p.ppid;
        }
        self.signal_cache.borrow_mut().insert(pid, found.clone());
        found
    }
}

/// The `worktree.procs` publish filter (#449): in any group whose path no live agent
/// holds — an `orphaned` deleted worktree's leftovers, or a forgotten tree's — anything
/// `attrib`'s broad `owner` still gives to a live agent (`up`) drops out: the record is
/// what `doctor::killable`, the hub, the tui and `kill`'s `still_orphaned` proof all
/// read as "the pids the fleet may act on", and a live owner's process is nobody's to
/// signal. A live agent's own tree (`held`) keeps its counts — the record is
/// informational there. An orphaned group left empty is not orphaned.
pub fn drop_live_owned(
    groups: &mut BTreeMap<String, Group>,
    procs: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
    held: &HashSet<String>,
) {
    for (path, g) in groups.iter_mut() {
        if !g.orphaned && held.contains(path) {
            continue;
        }
        g.pids
            .retain(|&pid| attrib.owner(procs, pid).is_none_or(|a| !up.contains(&a)));
        g.orphaned = g.orphaned && !g.pids.is_empty();
    }
}

/// The reparented roots `by` attributes to live agents (`up`), sorted — the shape `ps`
/// and the watch's detached walk both publish. Zombies list nothing.
fn live_roots(
    procs: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
    by: impl Fn(&Attrib<'_>, &Procs, u32) -> Option<String>,
) -> Vec<(u32, String)> {
    let mut out: Vec<(u32, String)> = procs
        .0
        .iter()
        .filter(|(_, p)| !p.zombie)
        .filter(|(pid, _)| reparented(procs, **pid))
        .filter_map(|(pid, _)| {
            by(attrib, procs, *pid)
                .filter(|a| up.contains(a))
                .map(|a| (*pid, a))
        })
        .collect();
    out.sort();
    out
}

/// The reparented roots attribution still gives to live agents (`up`): each is its
/// owner's detached job wherever it leaked — `ps` lists them under the owner and the
/// hog scan never blames them (#449). Broad like every other spare.
pub fn live_owned_roots(
    procs: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
) -> Vec<(u32, String)> {
    live_roots(procs, attrib, up, |a, p, pid| a.owner(p, pid))
}

/// The reparented roots a live agent may be SIGNALLED about (#449): only a
/// fleet-issued mark or verified `proc.detached` record names them — a pane mark
/// alone never makes a helper daemon part of the owner's walk (the watch uses this;
/// `ps`'s coverage stays broad).
pub fn live_signaled_roots(
    procs: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
) -> Vec<(u32, String)> {
    live_roots(procs, attrib, up, |a, p, pid| a.signal_owner(p, pid))
}

/// The nearest ancestor-or-self of `pid` whose process is reparented (its launcher gone):
/// the root of the leaked subtree every orphan judgment runs against. `None` when the
/// parent chain leaves the table unproven.
pub fn reparented_root(procs: &Procs, pid: u32) -> Option<u32> {
    let mut at = pid;
    for _ in 0..512 {
        let x = procs.0.get(&at)?;
        if reparented(procs, at) {
            return Some(at);
        }
        if x.ppid == at || x.ppid <= 1 {
            return Some(at);
        }
        at = x.ppid;
    }
    None
}

/// The `proc.orphaned` proof a dead owner's attribution adds: `reparented` (or
/// leader-dead), idle or `min` old, nobody else's — the bar `worktree_orphans` applies —
/// and `attrib` names an agent no longer up (`up` is the live ids). `why` names it:
/// `"its agent <name> gone"`.
pub fn attributed_strays(
    procs: &Procs,
    before: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
    exclude: &HashSet<u32>,
    now: DateTime<Utc>,
    min: chrono::Duration,
) -> HashMap<u32, String> {
    let guarded = nosignal_pids(procs);
    let mut out = HashMap::new();
    for (&pid, p) in &procs.0 {
        if p.zombie
            || exclude.contains(&pid)
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || !reparented(procs, pid)
        {
            continue;
        }
        let Some(owner) = attrib.signal_owner(procs, pid) else {
            continue;
        };
        // Signals stay narrow: a mark naming an id the state never minted is nobody's
        // proof, and a live owner's never proves.
        if !attrib.known.contains(&owner) || up.contains(&owner) {
            continue;
        }
        let idle = idle_same_attempt(before, pid, p);
        let old = p.started.is_some_and(|s| now - s >= min);
        if idle || old {
            out.insert(
                pid,
                format!("its agent {} gone", crate::spawn::short(&owner)),
            );
        }
    }
    out
}

/// The live half of attribution as a veto over the proofs the scans produced: a process a
/// live agent owns — it or any ancestor marked, group-recorded or rooted in its tree —
/// keeps no proof (#449). The one invariant, not per-case patches.
pub fn spare_live(
    proved: &mut HashMap<u32, String>,
    procs: &Procs,
    attrib: &Attrib<'_>,
    up: &HashSet<String>,
) {
    proved.retain(|pid, _| attrib.owner(procs, *pid).is_none_or(|a| !up.contains(&a)));
}

/// Whether `pid` is `agent`'s own job by its own environment: an `AGENT_FLEET_JOB` mark that
/// only `run --detach` issues. For an explicit `kill` by that agent: a server that set its own
/// process group and was reparented to init has left the recorded group, yet it is the job
/// the agent started. What attribution never signals (`nosignal_pids`, a service manager's
/// own) stays out, and the retire and orphan sweeps keep their narrower rule.
pub fn own_job(procs: &Procs, pid: u32, agent: &str, env: impl Fn(u32) -> Option<Marks>) -> bool {
    let guarded = nosignal_pids(procs);
    procs.0.get(&pid).is_some_and(|p| {
        !p.zombie
            && p.service.is_none()
            && !guarded.contains(&pid)
            && !procs.under_any(pid, &guarded)
            && env(pid).and_then(|m| m.agent).as_deref() == Some(agent)
    })
}

/// Whether a job that `started` may be missing from a process table read at `read_at`: it
/// started after the read, or within a clock tick of it.
pub fn after_read(started: DateTime<Utc>, read_at: DateTime<Utc>) -> bool {
    started >= read_at - chrono::Duration::seconds(1)
}

/// #470: the job sessions on `host` (`State::job_sessions`) no live process holds any more, with
/// their agents: their numbers may be reused, so the host ends them. Also one whose number
/// already was (#477): its pid leads a process newer than the job, so a missed empty window
/// heals. One whose job started after the table was read (`read_at`) is not judged: its
/// processes are not in `procs` yet.
pub fn ended_sessions(
    s: &crate::state::State,
    host: &str,
    procs: &Procs,
    read_at: DateTime<Utc>,
) -> Vec<(u32, String)> {
    s.job_sessions
        .iter()
        .filter_map(|(key, j)| {
            let sid: u32 = key.strip_prefix(&format!("{host}:"))?.parse().ok()?;
            let reused = procs
                .0
                .get(&sid)
                .is_some_and(|l| l.started.is_some_and(|t| t > j.started));
            let held = procs.0.values().any(|p| p.sid == Some(sid));
            (!after_read(j.started, read_at) && (reused || !held)).then(|| (sid, j.agent.clone()))
        })
        .collect()
}

/// #470: `pid` is `agent`'s `run --detach` job by its session, for an explicit `kill` by that
/// agent: one whose environment is unreadable (`PR_SET_DUMPABLE=0`) and that left its recorded
/// group. `run --detach` gives each job its own session, so the session is the job's subtree.
/// Its session is one a job of `agent` on `host` started (`sessions`), it started no earlier
/// than that job, the session is no person's (`logins`, the login shells), and no live process
/// holds the session's pid as a newer leader (a reused session). Zombies, a service manager's
/// own and what attribution never signals stay out.
pub fn own_session_job(
    procs: &Procs,
    pid: u32,
    agent: &str,
    host: &str,
    sessions: &BTreeMap<String, crate::state::JobSession>,
    logins: &[u32],
) -> bool {
    let guarded = nosignal_pids(procs);
    let Some(p) = procs.0.get(&pid) else {
        return false;
    };
    let Some(s) = p.sid else { return false };
    let Some(j) = sessions.get(&format!("{host}:{s}")) else {
        return false;
    };
    let reused = procs
        .0
        .get(&s)
        .is_some_and(|l| l.started.is_none_or(|t| t > j.started));
    j.agent == agent
        && !p.zombie
        && p.service.is_none()
        && !guarded.contains(&pid)
        && !procs.under_any(pid, &guarded)
        && p.started.is_some_and(|t| t >= j.started)
        && !logins.contains(&s)
        && !reused
}

/// The leftovers `attrib` proves `agent`'s anywhere — its fleet-marked or group-recorded
/// processes and the subtrees under them — that a retire stops like the tree's own
/// (`occupants` covers the in-tree ones). Only `signal_owner` names them: a pane marker's
/// leaked daemon the mark alone names stays the human's. Same bar as `occupants`:
/// reparented, or under a reparented root `attrib` gives to `agent`; the fleet's, a
/// service manager's, `me`'s own chain and zombies stay out — a process with a live
/// unattributed parent chain is somebody's shell, never stopped.
pub fn attributed(
    procs: &Procs,
    attrib: &Attrib<'_>,
    agent: &str,
    me: &HashSet<u32>,
) -> Vec<Leftover> {
    let mut guarded = nosignal_pids(procs);
    // A service manager's own is foreign too: a retire must not signal it.
    guarded.extend(
        procs
            .0
            .iter()
            .filter(|(_, p)| p.service.is_some())
            .map(|(&pid, _)| pid),
    );
    let mut out = Vec::new();
    for (&pid, p) in &procs.0 {
        if p.zombie
            || me.contains(&pid)
            || guarded.contains(&pid)
            || procs.under_any(pid, &guarded)
            || attrib.signal_owner(procs, pid).as_deref() != Some(agent)
        {
            continue;
        }
        // Under a reparented attributed root, or reparented itself: a live unattributed
        // parent chain makes it somebody else's.
        let mut at = pid;
        let proved = loop {
            let Some(x) = procs.0.get(&at) else {
                break false;
            };
            if reparented(procs, at) {
                break attrib.signal_owner(procs, at).as_deref() == Some(agent);
            }
            if x.ppid == at || x.ppid <= 1 {
                break false;
            }
            at = x.ppid;
        };
        if proved {
            out.push(Leftover {
                pid,
                started: p.started,
                command: p.args.clone().unwrap_or_else(|| p.name.clone()),
            });
        }
    }
    out.sort_by_key(|l| l.pid);
    out
}

/// TERM a `run --detach` group, then KILL after `grace`: by `pgid`, so a member the last
/// table missed still gets it. The first signal goes only while its leader is still the
/// recorded process (`started`); the KILL holds while any member the TERM saw stands —
/// pid + start + pgid pinned — since a live member keeps the group id from reuse, while
/// signalling a group id a dead leader's reuse could give a stranger would hit somebody
/// else's work.
#[cfg(test)]
pub async fn stop_group(
    pgid: u32,
    started: DateTime<Utc>,
    grace: std::time::Duration,
) -> Result<String, String> {
    let no_protect = |_: &Procs, _: u32| false;
    stop_group_guarded(pgid, started, grace, &no_protect).await
}

/// `stop_group`, with `protected` naming a member the proof outside this function may not
/// signal. The group signal is indivisible, so one protected member refuses the whole group.
pub async fn stop_group_guarded(
    pgid: u32,
    started: DateTime<Utc>,
    grace: std::time::Duration,
    protected: &(dyn Fn(&Procs, u32) -> bool + Send + Sync),
) -> Result<String, String> {
    let read = || async {
        table_wait()
            .await
            .ok_or_else(|| "processes unknown: no cwd readable".to_string())
    };
    // The members standing at signal time, identity-pinned: while a member of a process
    // group lives the group exists and no new group can take its id, so a surviving member
    // — not the leader, which a TERM may take first — is what proves the group below. The
    // table is cwd-aware too: a descendant keep's cover cannot be judged without one.
    let first = read().await?;
    if !first
        .0
        .get(&pgid)
        .is_some_and(|p| p.started == Some(started))
    {
        return Err(format!(
            "group {pgid}: its leader is gone or the pid was reused"
        ));
    }
    let members: Vec<(u32, DateTime<Utc>)> = first
        .0
        .iter()
        .filter(|(_, p)| p.pgid == Some(pgid) && !p.zombie)
        .filter_map(|(&pid, p)| p.started.map(|s| (pid, s)))
        .collect();
    if let Some((pid, _)) = members.iter().find(|(pid, _)| protected(&first, *pid)) {
        return Err(format!(
            "group {pgid}: pid {pid} is covered by a keep; stopped nothing"
        ));
    }
    // SAFETY: kill only sends a signal; the negative pid is the group itself.
    unsafe { libc::kill(-(pgid as i32), libc::SIGTERM) };
    let deadline = tokio::time::Instant::now() + grace;
    let mut how = "TERM";
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let now = read().await?;
        if !now.0.values().any(|p| p.pgid == Some(pgid) && !p.zombie) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            // KILL while the group is still the recorded one: the leader stands, or a
            // member the TERM found still stands pinned by pid + start + pgid. A reused
            // group id never matches the snapshot — its members are other processes.
            let ours = now.0.get(&pgid).is_some_and(|p| p.started == Some(started))
                || members.iter().any(|(pid, s)| {
                    now.0
                        .get(pid)
                        .is_some_and(|p| !p.zombie && p.started == Some(*s) && p.pgid == Some(pgid))
                });
            let exposed = now
                .0
                .iter()
                .filter(|(_, p)| p.pgid == Some(pgid) && !p.zombie)
                .any(|(pid, _)| protected(&now, *pid));
            if exposed {
                return Err(format!(
                    "group {pgid}: a member is covered by a keep; KILL not sent"
                ));
            }
            if ours {
                // SAFETY: as above — a pinned survivor keeps the group the recorded one.
                unsafe { libc::kill(-(pgid as i32), libc::SIGKILL) };
                how = "KILL";
            }
            break;
        }
    }
    Ok(format!("stopped group {pgid} {how}"))
}

/// The disk `dir` occupies, as `du -sk` counts it (KiB × 1024); `None` when du cannot answer.
/// `du` on a big tree blocks and can take a while: `dir_bytes_wait` runs it off the runtime
/// under `BLOCK_MAX` — a retire reports the bytes only when `du` answered in time.
pub async fn dir_bytes_wait(dir: &Path) -> Option<u64> {
    let d = dir.to_path_buf();
    tokio::time::timeout(
        BLOCK_MAX,
        tokio::task::spawn_blocking(move || dir_bytes(&d)),
    )
    .await
    .ok()?
    .ok()?
}

/// The disk `dir` occupies, as `du -sk` counts it (KiB × 1024); `None` when du cannot answer.
pub fn dir_bytes(dir: &Path) -> Option<u64> {
    let out = std::process::Command::new("du")
        .arg("-sk")
        .arg(dir)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| {
            String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .next()
                .and_then(|k| k.parse::<u64>().ok())
                .map(|k| k * 1024)
        })
        .flatten()
}

/// A byte count in the unit that names it best: `3.6 GB`, `412 MB`, `8 KB`, `120 B`.
pub fn bytes(b: u64) -> String {
    let (n, unit) = if b >= 1_000_000_000 {
        (b as f64 / 1e9, "GB")
    } else if b >= 1_000_000 {
        (b as f64 / 1e6, "MB")
    } else if b >= 1_000 {
        (b as f64 / 1e3, "KB")
    } else {
        return format!("{b} B");
    };
    format!("{n:.1} {unit}")
}

#[cfg(test)]
mod tests {
    /// #455 follow-up: four emptied trees of a repo that never answered stayed in the state and
    /// were asked about as orphans.
    #[test]
    fn a_tree_is_gone_when_unlisted_or_when_its_silent_repo_left_no_git() {
        let dir = tempfile::tempdir().unwrap();
        let tree = |name: &str, git: bool| {
            let p = dir.path().join(name);
            std::fs::create_dir(&p).unwrap();
            if git {
                std::fs::write(p.join(".git"), "gitdir: x").unwrap();
            }
            p.to_string_lossy().into_owned()
        };
        let (live, emptied, unlisted) = (
            tree("live", true),
            tree("emptied", false),
            tree("unlisted", true),
        );
        let removed = dir.path().join("nowhere").to_string_lossy().into_owned();
        let known = [live.as_str(), &emptied, &unlisted, &removed];
        assert_eq!(
            gone_trees(known, None),
            [emptied.clone(), removed.clone()],
            "a repo that did not answer"
        );
        // A repo that answers is trusted: a listed tree with no `.git` (a submodule's or a
        // separate git dir's main tree) is live.
        assert_eq!(
            gone_trees(known, Some(&[live.as_str(), &emptied])),
            [unlisted.clone(), removed.clone()],
            "a repo that answered"
        );
        // A stat error proves nothing (root reads anything: then there is nothing to check).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let locked = dir.path().join("locked");
            std::fs::create_dir_all(locked.join("tree")).unwrap();
            let tree = locked.join("tree").to_string_lossy().into_owned();
            let mode =
                |m| std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(m)).unwrap();
            mode(0o000);
            let (probe, got) = (
                Path::new(&tree).join(".git").try_exists(),
                gone_trees([tree.as_str()], None),
            );
            mode(0o755);
            if probe.is_err() {
                assert!(got.is_empty(), "{got:?}");
            }
        }
    }

    use super::*;

    #[test]
    fn embedded_udids_reads_ids_inside_paths_and_values() {
        let id = "01234567-89ab-cdef-0123-456789abcdef";
        let upper = id.to_ascii_uppercase();
        let found = embedded_udids(&format!(
            "launchd_sim /Devices/{upper}/data/x id={id} no-{upper}0"
        ));
        assert_eq!(found, [id.to_string()].into());
    }

    #[test]
    fn a_scratch_worktree_is_named_for_one_live_agent_or_nobody() {
        assert!(named_for("dv-1", "dv-1"));
        assert!(named_for("dv-1-check", "dv-1"));
        assert!(named_for("dv-1.old", "dv-1"));
        assert!(!named_for("dv-10", "dv-1"));
        assert!(!named_for("dv-1x", "dv-1"));
        assert_eq!(
            owner_name("dv-3976-check", ["dv-3976", "dv-39"]),
            Some("dv-3976")
        );
        // Both `dv-1` and `dv-1-shots` claim it: nobody's.
        assert_eq!(owner_name("dv-1-shots-x", ["dv-1", "dv-1-shots"]), None);
        let all = vec![
            ("/w/repo/dv-3976-check".to_string(), true),
            ("/w/repo/dv-3976".to_string(), true),
            ("/w/repo/dv-39761".to_string(), true),
            ("/w/repo/dv-1-shots-x".to_string(), true),
            ("/w/repo/s-9-check".to_string(), true),
            ("/elsewhere/dv-3976-x".to_string(), true),
            ("/w/repo/dv-3976.main".to_string(), false),
        ];
        assert_eq!(
            named_worktrees(&all, "/w", &["dv-3976", "dv-1", "dv-1-shots"]),
            ["/w/repo/dv-3976-check", "/w/repo/dv-3976"],
            "a gone agent's (s-9), an ambiguous, an outside and a main checkout are not held"
        );
    }

    fn procs(list: &[(u32, u32, u32, &str)]) -> Procs {
        Procs(
            list.iter()
                .map(|&(pid, ppid, pgid, name)| {
                    (
                        pid,
                        Proc {
                            ppid,
                            cpu_ms: 0,
                            rss_kb: 0,
                            name: name.into(),
                            cwd: None,
                            deleted: false,
                            args: None,
                            started: None,
                            pgid: Some(pgid),
                            sid: None,
                            zombie: false,
                            service: None,
                        },
                    )
                })
                .collect(),
        )
    }

    #[test]
    fn under_walks_the_parent_chain() {
        // herdr(1) → shell(10) → claude(11); stray claude(20); host(30) → devin(31)
        let t = procs(&[
            (1, 0, 1, "herdr"),
            (10, 1, 1, "zsh"),
            (11, 10, 10, "claude"),
            (20, 0, 20, "claude"),
            (30, 0, 30, "agent-fleet"),
            (31, 30, 30, "devin"),
        ]);
        assert!(t.under(11, "herdr"));
        assert!(!t.under(20, "herdr"));
        assert!(!t.under(11, "agent-fleet"));
        assert!(t.under(31, "agent-fleet"));
        assert!(!t.under(999, "herdr"));
    }

    #[test]
    fn a_live_keep_covers_its_process_and_the_descendants_it_declares() {
        let now = Utc::now();
        let started = now - chrono::Duration::minutes(5);
        let mut t = procs(&[
            (60, 1, 60, "server"),
            (61, 60, 60, "worker"),
            (62, 60, 60, "elsewhere"),
        ]);
        for (pid, cwd) in [(60, "/repo"), (61, "/repo/backend"), (62, "/elsewhere")] {
            let p = t.0.get_mut(&pid).unwrap();
            p.started = Some(started + chrono::Duration::minutes(1));
            p.cwd = Some(cwd.into());
        }
        t.0.get_mut(&60).unwrap().started = Some(started);
        let mut s = crate::state::State::default();
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 60,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: Some(now + chrono::Duration::hours(1)),
            started,
            cwd: Some("/repo".into()),
            since: started,
        });
        assert!(keep_covers(&s, &t, "h", 60, now));
        assert!(keep_covers(&s, &t, "h", 61, now), "declared descendant");
        assert!(
            !keep_covers(&s, &t, "h", 62, now),
            "outside the declared cwd tree"
        );
        t.0.get_mut(&60).unwrap().started = Some(now);
        assert!(
            !keep_covers(&s, &t, "h", 61, now),
            "a reused keep pid covers nothing"
        );
    }

    #[test]
    fn a_failed_cwd_read_makes_no_process_table() {
        assert!(with_cwds(procs(&[(60, 1, 60, "server")]), || None).is_none());
        assert!(
            with_cwds(procs(&[(60, 1, 60, "server")]), || Some(String::new())).is_none(),
            "an empty lsof answer is a failed read, not proof every cwd is unknown"
        );
        let filled = with_cwds(procs(&[(60, 1, 60, "server")]), || {
            Some("p60\nn/repo\n".into())
        })
        .unwrap();
        assert_eq!(filled.0[&60].cwd.as_deref(), Some("/repo"));
    }

    #[test]
    fn an_empty_or_cwdless_process_table_is_no_absence_proof() {
        assert!(!clear_safe(&Procs::default()));
        let mut t = procs(&[(60, 1, 60, "server")]);
        assert!(
            !clear_safe(&t),
            "a table whose cwds all failed to read is broken evidence"
        );
        t.0.get_mut(&60).unwrap().cwd = Some("/repo".into());
        assert!(clear_safe(&t));
    }

    #[test]
    fn a_descendant_keep_cover_with_no_live_cwd_is_unknown_not_disproved() {
        let now = Utc::now();
        let started = now - chrono::Duration::minutes(5);
        let mut t = procs(&[(60, 1, 60, "server"), (61, 60, 60, "worker")]);
        t.0.get_mut(&60).unwrap().started = Some(started);
        t.0.get_mut(&60).unwrap().cwd = Some("/repo".into());
        let child = t.0.get_mut(&61).unwrap();
        child.started = Some(started + chrono::Duration::minutes(1));
        child.cwd = None;
        let mut s = crate::state::State::default();
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 60,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "review server".into(),
            until: Some(now + chrono::Duration::hours(1)),
            started,
            cwd: Some("/repo".into()),
            since: started,
        });
        assert!(
            keep_cover_unknown(&s, &t, "h", 61, now),
            "the unreadable cwd cannot disprove the declared descendant cover"
        );
        t.0.get_mut(&61).unwrap().cwd = Some("/elsewhere".into());
        assert!(
            !keep_cover_unknown(&s, &t, "h", 61, now),
            "a readable cwd decides the cover instead"
        );
        t.0.get_mut(&61).unwrap().cwd = None;
        t.0.get_mut(&61).unwrap().ppid = 1;
        assert!(
            !keep_cover_unknown(&s, &t, "h", 61, now),
            "no descent from the kept process means no cover to doubt"
        );
    }

    #[test]
    fn a_stop_exempts_only_the_retiring_agents_own_cover() {
        let now = Utc::now();
        let started = now - chrono::Duration::minutes(5);
        let mut t = procs(&[(60, 1, 60, "server"), (61, 60, 60, "worker")]);
        t.0.get_mut(&60).unwrap().started = Some(started);
        t.0.get_mut(&60).unwrap().cwd = Some("/repo".into());
        let child_started = started + chrono::Duration::minutes(1);
        let child = t.0.get_mut(&61).unwrap();
        child.started = Some(child_started);
        child.cwd = Some("/repo/backend".into());
        let keep = |pid: u32, agent: &str, started| crate::state::Kept {
            host: "h".into(),
            pid,
            agent: agent.into(),
            by: agent.into(),
            why: "review server".into(),
            until: Some(now + chrono::Duration::hours(1)),
            started,
            cwd: Some("/repo".into()),
            since: started,
        };
        let mut s = crate::state::State::default();
        s.insert_test_keep(keep(60, "agent:h/s/other", started));
        s.insert_test_keep(keep(61, "agent:h/s/retiring", child_started));
        assert!(
            keep_protected_except(&s, &t, "h", 61, now, "agent:h/s/retiring"),
            "the other owner's ancestor cover still protects it"
        );
        assert!(
            keep_protected_except(&s, &t, "h", 61, now, "agent:h/s/other"),
            "the direct keep of the owner not retiring still protects it"
        );
        let mut own = crate::state::State::default();
        own.insert_test_keep(keep(61, "agent:h/s/retiring", child_started));
        assert!(
            !keep_protected_except(&own, &t, "h", 61, now, "agent:h/s/retiring"),
            "the retiring agent's own keep ends with its retire"
        );
        assert!(
            keep_protected_except(&own, &t, "h", 61, now, ""),
            "a tree cleanup that retires no agent honors the same keep"
        );
    }

    #[test]
    fn a_lock_reads_its_holder_and_live_waiters_and_diffs_into_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("sim.lock");
        assert_eq!(read_lock(&dir), Lock::default());
        let me = std::process::id();
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("pid"), "999999999\n").unwrap();
        assert_eq!(read_lock(&dir).holder, None, "a dead holder holds nothing");
        std::fs::write(dir.join("owner"), format!("{me}\n")).unwrap();
        std::fs::write(dir.join("scope"), "e2e, 3 flows\n").unwrap();
        let q = tmp.path().join("sim.lock.waiting");
        std::fs::create_dir(&q).unwrap();
        std::fs::write(q.join("1700000000.1"), format!("{me}\nperf.sh\n/w/b\n")).unwrap();
        std::fs::write(q.join("1600000000.2"), "999999999\nghost\n").unwrap();
        let held = read_lock(&dir);
        let h = held.holder.as_ref().unwrap();
        assert_eq!(
            (h.pid, h.scope.as_deref(), h.cwd.as_deref()),
            (me, Some("e2e, 3 flows"), None)
        );
        assert_eq!(held.waiting.len(), 1, "the dead waiter is dropped");
        let w = &held.waiting[0];
        assert_eq!(
            (w.pid, w.scope.as_deref(), w.cwd.as_deref()),
            (me, Some("perf.sh"), Some("/w/b"))
        );
        assert_eq!(w.since.timestamp(), 1_700_000_000);

        assert_eq!(
            lock_changes(None, &held),
            vec![
                LockChange::ReleasedAll,
                LockChange::Taken(h),
                LockChange::Waiting(w)
            ]
        );
        assert!(lock_changes(Some(&held), &held).is_empty());
        let next = Lock {
            holder: Some(Hold {
                pid: 7,
                ..w.clone()
            }),
            waiting: vec![],
        };
        assert_eq!(
            lock_changes(Some(&held), &next),
            vec![
                LockChange::Released(me),
                LockChange::Taken(next.holder.as_ref().unwrap())
            ]
        );
        assert_eq!(
            lock_changes(Some(&next), &Lock::default()),
            vec![LockChange::Released(7)]
        );
    }

    #[test]
    fn a_tool_whose_group_leader_is_dead_is_a_stray() {
        // The owner (pgid 45872) died nine minutes ago; its java driver sits under init in
        // the dead group on a still-booted sim — too young and too attached for the
        // device-gone proof, orphaned all the same.
        let now = Utc::now();
        let tool = |_pid, ppid, pgid, name: &str, args: &str, m: i64| Proc {
            ppid,
            cpu_ms: 0,
            rss_kb: 0,
            name: name.into(),
            cwd: None,
            deleted: false,
            args: Some(args.into()),
            started: Some(now - chrono::Duration::minutes(m)),
            pgid: Some(pgid),
            sid: None,
            zombie: false,
            service: None,
        };
        let mut t = procs(&[
            (65813, 1, 45872, "java"),
            (555, 1, 555, "zsh"),
            (666, 1, 555, "maestro"),
        ]);
        {
            let j = t.0.get_mut(&65813).unwrap();
            j.args = Some(
                "java -classpath /u/.maestro/lib/maestro-cli.jar maestro.cli.AppKt test flow.yaml"
                    .into(),
            );
            j.started = Some(now - chrono::Duration::minutes(9));
        }
        t.0.get_mut(&666).unwrap().started = Some(now - chrono::Duration::minutes(30));
        let live: HashSet<String> = HashSet::new();
        // Maestro runs as `java`: its args name it, and the dead leader proves it.
        assert_eq!(
            stray(&t, 65813, Some(&live), now),
            Some("group leader dead")
        );
        // A plain java in the same dead group is nobody's device tool.
        t.0.insert(
            65814,
            tool(65814, 1, 45872, "java", "java -jar something.jar", 9),
        );
        assert_eq!(
            stray(&t, 65814, Some(&live), now),
            None,
            "java is a tool only when maestro's args say so"
        );
        let s = |pid, min, table: &Procs| {
            let p = tool(pid, 1, 45872, "xcodebuild", "xcodebuild test", min);
            let mut t = Procs(table.0.clone());
            t.0.insert(pid, p);
            stray(&t, pid, Some(&live), now)
        };
        assert_eq!(s(70001, 9, &t), Some("group leader dead"));
        // Each condition on its own is no proof.
        assert_eq!(s(70001, 1, &t), None, "younger than the floor");
        assert_eq!(
            stray(&t, 666, Some(&live), now),
            None,
            "leader 666 alive (somebody's own terminal run)"
        );
        assert_eq!(
            stray(&t, 555, Some(&live), now),
            None,
            "zsh is no device tool"
        );
        // A child of a proved member is `descendants`' work, not `stray`'s.
        let mut t2 = Procs(t.0.clone());
        t2.0.insert(
            67397,
            tool(67397, 65813, 45872, "xcodebuild", "xcodebuild test", 9),
        );
        assert_eq!(stray(&t2, 67397, Some(&live), now), None, "ppid ≠ 1");
        // The leader may name itself: a tool that leads its own group has a live leader.
        let t3 = procs(&[(1, 1, 1, "xcodebuild")]);
        let p = tool(7, 1, 7, "xcodebuild", "xcodebuild test", 9);
        let mut t3 = Procs(t3.0.clone());
        t3.0.insert(7, p);
        assert_eq!(stray(&t3, 7, Some(&live), now), None, "it is the leader");
        // No device list needed for this proof.
        let t4 = procs(&[(1, 1, 1, "xcodebuild")]);
        let p = tool(7, 1, 45872, "xcodebuild", "xcodebuild test", 9);
        let mut t4 = Procs(t4.0.clone());
        t4.0.insert(7, p);
        assert_eq!(stray(&t4, 7, None, now), Some("group leader dead"));
    }

    #[test]
    fn a_reparented_tool_whose_device_is_gone_is_a_stray() {
        let now = Utc::now();
        let dev = "ABCDEF01-2345-6789-ABCD-EF0123456789";
        // Each tool leads its own live group, so only the device-gone proof can fire.
        let proc = |pid, ppid, name: &str, args: &str, h: i64| {
            let mut t = procs(&[(pid, 1, pid, name)]);
            let p = t.0.get_mut(&pid).unwrap();
            p.ppid = ppid;
            p.args = Some(args.into());
            p.started = Some(now - chrono::Duration::hours(h));
            t
        };
        let live: HashSet<String> = HashSet::new();
        let x = format!(
            "xcodebuild -destination id={dev} test-without-building -xctestrun /w/.build/wda/x.xctestrun"
        );
        // All conditions met: ppid 1, a known tool, leader alive, older than STRAY_MIN,
        // device gone.
        let t = proc(9, 1, "xcodebuild", &x, 3);
        assert_eq!(stray(&t, 9, Some(&live), now), Some("device gone"));
        // Each one missing is no proof.
        let t = proc(9, 42, "xcodebuild", &x, 3);
        assert_eq!(stray(&t, 9, Some(&live), now), None, "ppid ≠ 1");
        let t = proc(9, 1, "zsh", "zsh", 3);
        assert_eq!(stray(&t, 9, Some(&live), now), None, "not a tool");
        let t = proc(9, 1, "xcodebuild", &x, 1);
        assert_eq!(stray(&t, 9, Some(&live), now), None, "too young");
        let live: HashSet<String> = [dev.to_string()].into_iter().collect();
        let t = proc(9, 1, "xcodebuild", &x, 3);
        assert_eq!(stray(&t, 9, Some(&live), now), None, "device there");
        // The toolchain that cannot answer proves nothing this way.
        let live: HashSet<String> = HashSet::new();
        let t = proc(9, 1, "xcodebuild", &x, 3);
        assert_eq!(stray(&t, 9, None, now), None, "no list, no proof");
        let t = proc(9, 1, "xcodebuild", "xcodebuild build -scheme app", 3);
        assert_eq!(
            stray(&t, 9, Some(&live), now),
            None,
            "no device named is no proof"
        );
        // `simctl` takes its device positionally; `log stream` is a tool only by its args.
        let boot = format!("simctl bootstatus {dev} -b");
        let t = proc(9, 1, "simctl", &boot, 3);
        assert_eq!(stray(&t, 9, Some(&live), now), Some("device gone"));
        let stream = format!("log stream --device {dev}");
        let t = proc(9, 1, "log", &stream, 3);
        assert_eq!(stray(&t, 9, Some(&live), now), Some("device gone"));
        let t = proc(9, 1, "log", "log show", 3);
        assert_eq!(stray(&t, 9, Some(&live), now), None);
        let t = proc(
            9,
            1,
            "WebDriverAgentRunner-Runner",
            "WebDriverAgentRunner-Runner -XCTest",
            3,
        );
        assert_eq!(
            stray(&t, 9, Some(&live), now),
            None,
            "the runner names no UDID to check"
        );
    }

    #[test]
    fn a_dead_lock_owner_with_a_reparented_holder_is_an_orphan() {
        // 15 Nov: the shard (pid 27634, `sh scripts/e2e.sh`) held the sim lock while its
        // recorded owner (23363) was dead and init had adopted it.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("sim.lock");
        std::fs::create_dir(&dir).unwrap();
        let me = std::process::id();
        let t = procs(&[
            (27634, 1, 27634, "sh"),
            (2, 400, 2, "sh"),
            (23363, 1, 23363, "sh"),
        ]);
        std::fs::write(dir.join("owner"), "999999999\n").unwrap();
        std::fs::write(dir.join("pid"), "27634\n").unwrap();
        assert_eq!(lock_orphan(&dir, &t), vec![27634]);
        // A live owner holds the lock — nothing to prove.
        std::fs::write(dir.join("owner"), format!("{me}\n")).unwrap();
        assert!(lock_orphan(&dir, &t).is_empty(), "owner alive");
        // A dead holder is no orphan; a holder still under a live parent is not.
        std::fs::write(dir.join("owner"), "999999999\n").unwrap();
        std::fs::write(dir.join("pid"), "888888888\n").unwrap();
        assert!(lock_orphan(&dir, &t).is_empty(), "holder gone too");
        std::fs::write(dir.join("pid"), "2\n").unwrap();
        assert!(lock_orphan(&dir, &t).is_empty(), "holder still parented");
    }

    #[test]
    fn a_dead_lock_owner_orphans_its_whole_group() {
        // The e2e shard's owner died after a maestro failure. Left under a still-held lock:
        // the holder `sh` in its own group, the java driver and its WDA xcodebuild in the
        // dead owner's group — all orphans by definition, no matter their age or device.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("sim.lock");
        std::fs::create_dir(&dir).unwrap();
        let t = procs(&[
            (48607, 1, 48607, "sh"),             // the recorded holder, its own group
            (65813, 1, 45872, "java"),           // a member of the dead owner's group
            (67397, 65813, 45872, "xcodebuild"), // a member's child, same group
            (70000, 999, 45872, "maestro"),      // a member still parented outside it
            (999, 1, 999, "zsh"),                // that live parent, a foreign group
        ]);
        std::fs::write(dir.join("owner"), "999999999\n").unwrap();
        std::fs::write(dir.join("pid"), "48607\n").unwrap();
        // No `pgid` file: nothing beyond the holder is proved.
        assert_eq!(lock_orphan(&dir, &t), vec![48607]);
        std::fs::write(dir.join("pgid"), "45872\n").unwrap();
        assert_eq!(lock_orphan(&dir, &t), vec![48607, 65813, 67397]);
    }

    #[test]
    fn orphans_sweep_their_descendants() {
        let t = procs(&[
            (10, 1, 10, "java"),
            (11, 10, 10, "xcodebuild"),
            (12, 11, 12, "runner"), // a grandchild, another group
            (13, 11, 13, "agent-fleet"),
            (14, 13, 14, "node"),
            (20, 1, 20, "zsh"),
            (21, 20, 20, "vim"),
        ]);
        let mut proved: HashMap<u32, String> = [(10, "w".to_string())].into_iter().collect();
        descendants(&t, &mut proved);
        let mut keys: Vec<u32> = proved.keys().copied().collect();
        keys.sort();
        assert_eq!(keys, vec![10, 11, 12]);
        assert_eq!(proved[&12], "w", "a descendant inherits its root's why");
    }

    #[test]
    fn stat_line_with_a_tricky_name() {
        let s = "42 (a) b (c)) S 7 42 42 0 -1 4194560 100 0 0 0 150 50 10 5 20 0 3 0 1000 9000 512 rest";
        assert_eq!(
            parse_stat(s).map(|t| (t.0, t.1, t.2, t.3, t.4)),
            Some((7, 215, 512, 1000, 42))
        );
        assert_eq!(parse_stat("garbage"), None);
    }

    #[test]
    fn a_zombie_is_read_off_the_state_column_or_proc_stat() {
        let t = parse_ps(
            "  5  1  5  0  0:00.00 Sat Nov 15 20:00:01 2025 Z+ (bun)\n\
             \x20 6  1  6  9  0:01.00 Sat Nov 15 20:00:01 2025 Ss /bin/zsh\n",
        );
        assert!(t[&5].zombie && !t[&6].zombie);
        assert!(stat_zombie("73288 (bun test) Z 60953 1 1 0"));
        assert!(!stat_zombie("7 (a) b) S 1 1 1 0") && !stat_zombie("garbage"));
    }

    #[test]
    fn a_crashpad_handler_is_held_while_the_browser_it_was_started_for_lives() {
        let app = "/Applications/Google Chrome.app/Contents";
        let pad = format!(
            "{app}/Frameworks/G.framework/Helpers/chrome_crashpad_handler --monitor-self --database=/Users/u/Library/Application Support/Google/Chrome/Crashpad"
        );
        let s = format!(
            "    1      0      1  12345   0:05.50 Sat Nov 15 10:00:01 2025 S /sbin/launchd\n\
             \x20 600      1    600   2048   0:01.00 Sat Nov 15 18:00:02 2025 S {pad}\n\
             \x20 601      1    601   2048   0:01.00 Sat Nov 15 12:00:02 2025 S {pad}\n\
             \x20 602      1    602   2048   0:01.00 Sat Nov 15 18:00:03 2025 S /opt/google/chrome/chrome_crashpad_handler --database=/h/.config/google-chrome/Crash Reports\n\
             \x20 700     50    700   2048   0:01.00 Sat Nov 15 18:00:01 2025 S {app}/MacOS/Google Chrome --user-data-dir=/h/.cache/dv-1-shots/profile --headless\n\
             \x20 701    700    700   2048   0:01.00 Sat Nov 15 18:00:02 2025 S {app}/Frameworks/G.framework/Helpers/Google Chrome Helper (Renderer).app/Contents/MacOS/Google Chrome Helper (Renderer) --type=renderer\n\
             \x20 800     50    800   2048   0:01.00 Sat Nov 15 18:00:01 2025 S node /x/chrome-devtools-mcp/build/index.js\n"
        );
        let left = |procs: &Procs| {
            let mut p: HashMap<u32, String> =
                [600, 601, 602].map(|p| (p, "dead".to_string())).into();
            spare_detached(procs, &mut p);
            let mut v: Vec<u32> = p.into_keys().collect();
            v.sort_unstable();
            v
        };
        let procs = Procs(parse_ps(&s));
        assert_eq!(
            left(&procs),
            [601, 602],
            "600 is the live Chrome's; 601 outlived an earlier Chrome; no Linux Chrome runs"
        );
        assert!(fleet_pids(&procs).contains(&600) && !fleet_pids(&procs).contains(&601));
        // Its Chrome gone, the handler is an ordinary orphan again (helpers do not hold it).
        let gone: String = s
            .lines()
            .filter(|l| !l.contains(" 700 "))
            .map(|l| format!("{l}\n"))
            .collect();
        assert_eq!(left(&Procs(parse_ps(&gone))), [600, 601, 602]);
    }

    #[test]
    fn an_ssh_control_master_is_never_proved_orphaned() {
        // ControlPersist forks the master under init and retitles it `ssh: <path> [mux]`.
        let s = "    1      0      1  12345   0:05.50 Sat Nov 15 20:00:01 2025 S /sbin/launchd\n\
                 \x20 500      1    500   2048   0:01.00 Sat Nov 15 18:00:01 2025 Ss ssh: /tmp/cm/a1b2c3 [mux]\n\
                 \x20 501      1    501   2048   0:01.00 Sat Nov 15 18:00:01 2025 S /usr/bin/ssh host true\n\
                 \x20 502    500    500   1024   0:00.10 Sat Nov 15 18:00:02 2025 S /bin/sleep 9\n";
        let procs = Procs(parse_ps(s));
        let mut proved: HashMap<u32, String> = [
            (500, "dead".into()),
            (501, "dead".into()),
            (502, "dead".into()),
        ]
        .into();
        spare_detached(&procs, &mut proved);
        let mut left: Vec<u32> = proved.into_keys().collect();
        left.sort_unstable();
        assert_eq!(
            left,
            [501],
            "the [mux] master and its ProxyCommand are spared"
        );
        // A master started by hand keeps its argv: -M (alone or in a flag cluster) or a
        // ControlMaster option other than `no`.
        for master in [
            "/usr/bin/ssh -M -S /tmp/cm/x host",
            "ssh -fNM -S /tmp/cm/x host",
            "ssh -MM host",
            "ssh -o ControlMaster=auto host",
            "ssh -oControlMaster=yes host",
        ] {
            assert!(ssh_master(Some(master)), "{master}");
        }
        for not in [
            "ssh -o ControlMaster=no host",
            "ssh -i /k/Mine host",
            "/usr/bin/ssh -fN host",
            "vim notes [mux]",
            "vim -M notes",
        ] {
            assert!(!ssh_master(Some(not)), "{not}");
        }
        assert!(!ssh_master(None));
        assert!(fleet_pids(&procs).contains(&500));
    }

    #[test]
    fn ps_output_parses_every_time_shape() {
        let s = "    1      0      1  12345   0:05.50 Sat Nov 15 20:00:01 2025 S /sbin/launchd\n\
                 \x20  42      1      1  20480  12:34:56 Sat Nov 15 08:00:01 2025 S /opt/bin/herdr\n\
                 \x20  99     42     42   4096 2-03:04:05 Sat Nov 15 18:00:01 2025 S /usr/bin/claude\n\
                 \x20 100     42     42    512   7:08.09 Sat Nov 15 19:00:01 2025 S -zsh\n\
                 \x20   7      1      7   1024   1:00.00 Sat Nov 15 19:30:01 2025 S /opt/tool/agent-fleet -p my proj\n\
                 \x20 bad line\n";
        let t = Procs(parse_ps(s));
        assert_eq!(t.0.len(), 5);
        let p = |pid| &t.0[&pid];
        assert_eq!(p(1).cpu_ms, 5_500);
        assert_eq!(p(42).cpu_ms, (12 * 3600 + 34 * 60 + 56) * 1000);
        assert_eq!(p(99).cpu_ms, ((2 * 24 + 3) * 3600 + 4 * 60 + 5) * 1000);
        assert_eq!(p(100).cpu_ms, (7 * 60 + 8) * 1000 + 90);
        assert_eq!(
            (p(42).ppid, p(42).rss_kb, p(42).name.as_str()),
            (1, 20480, "herdr")
        );
        assert_eq!(p(99).name, "claude", "a path yields its basename");
        assert_eq!(p(7).name, "agent-fleet");
        assert_eq!(
            p(7).args.as_deref(),
            Some("/opt/tool/agent-fleet -p my proj")
        );
        assert!(p(7).started.is_some(), "lstart folds to a start time");
        assert_eq!(p(99).pgid, Some(42));
        assert_eq!(p(100).name, "zsh", "a login shell drops its dash");
        assert!(p(1).cwd.is_none() && !p(1).deleted);
        assert!(t.under(99, "herdr"), "the ancestor walk works off it");
    }

    #[test]
    fn worktree_list_skips_bare_and_prunable() {
        let s = "worktree /r/main\nHEAD aaa\nbranch refs/heads/main\n\n\
                 worktree /w/x\nHEAD bbb\ndetached\n\n\
                 worktree /w/gone\nHEAD ccc\nbranch refs/heads/y\nprunable gitdir file points to non-existent location\n";
        assert_eq!(
            parse_worktrees(s),
            vec![
                ("/r/main".into(), "aaa".into(), Some("main".into())),
                ("/w/x".into(), "bbb".into(), None),
            ]
        );
    }

    #[test]
    fn status_names_take_the_new_side_of_a_rename() {
        assert_eq!(
            parse_status(" M src/a.ts\n?? new file.md\nR  old.ts -> new.ts\n"),
            vec!["src/a.ts", "new file.md", "new.ts"]
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_process_running_a_binary_from_the_dir_holds_it() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = std::fs::canonicalize(tmp.path()).unwrap();
        // Named `sleep`: a multicall coreutils picks its program from argv[0] and exits otherwise.
        let bin = dir.join("sleep");
        // A child copies it, never this process: see `write_script`.
        let cp = std::process::Command::new("cp")
            .arg("/bin/sleep")
            .arg(&bin)
            .status();
        assert!(cp.unwrap().success());
        let mut child = std::process::Command::new(&bin)
            .arg("30")
            .current_dir("/")
            .spawn()
            .unwrap();
        assert!(
            child.try_wait().unwrap().is_none(),
            "the child is still running"
        );
        let probe = open_in(&dir).await;
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(probe.unwrap().holders, vec![child.id()]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_has_a_tree() {
        let procs = Procs::read();
        let me = procs.tree(std::process::id());
        assert!(!me.is_empty());
        assert!(procs.sum(&me).0 > 0);
        assert!(procs.tree(u32::MAX).is_empty());
    }

    fn proc(ppid: u32, cpu_ms: u64, cwd: &str, deleted: bool) -> Proc {
        Proc {
            ppid,
            cpu_ms,
            rss_kb: 10,
            name: "p".into(),
            cwd: Some(cwd.into()),
            deleted,
            args: None,
            started: None,
            pgid: None,
            sid: None,
            zombie: false,
            service: None,
        }
    }

    /// `kill` binds TERM and KILL to the attempt its first table read: a reused pid, a
    /// zombie, an unreadable start or no pinned start at all is never signalled.
    #[test]
    fn a_kill_signals_only_the_pinned_process_attempt() {
        let t0: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let with = |started: Option<DateTime<Utc>>, zombie: bool| {
            let mut p = proc(1, 0, "/w", false);
            p.started = started;
            p.zombie = zombie;
            Procs(HashMap::from([(42, p)]))
        };
        assert!(same_attempt(&with(Some(t0), false), 42, Some(t0)));
        let later = t0 + chrono::Duration::seconds(1);
        assert!(
            !same_attempt(&with(Some(later), false), 42, Some(t0)),
            "reused pid"
        );
        let earlier = t0 - chrono::Duration::seconds(1);
        assert!(
            !same_attempt(&with(Some(earlier), false), 42, Some(t0)),
            "another start"
        );
        assert!(!same_attempt(&with(Some(t0), true), 42, Some(t0)), "zombie");
        assert!(
            !same_attempt(&with(None, false), 42, Some(t0)),
            "unreadable start"
        );
        assert!(
            !same_attempt(&with(Some(t0), false), 42, None),
            "nothing pinned"
        );
        assert!(!same_attempt(&with(Some(t0), false), 43, Some(t0)), "gone");
    }

    #[test]
    fn linked_worktrees_under_finds_flat_and_nested_worktrees_but_no_main_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        for d in ["repo/wt", "flat", "repo/main", "repo/plain"] {
            std::fs::create_dir_all(root.join(d)).unwrap();
        }
        std::fs::write(root.join("repo/wt/.git"), "gitdir: x").unwrap();
        std::fs::write(root.join("flat/.git"), "gitdir: x").unwrap();
        std::fs::create_dir(root.join("repo/main/.git")).unwrap();
        let found = linked_worktrees_under(root);
        let want: Vec<String> = ["flat", "repo/wt"]
            .into_iter()
            .map(|p| real(&root.join(p).to_string_lossy()))
            .collect();
        assert_eq!(found, want);
    }

    #[cfg(unix)]
    #[test]
    fn linked_worktrees_under_never_follows_a_symlinked_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let outside = tmp.path().join("outside/wt");
        std::fs::create_dir_all(root.join("repo")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join(".git"), "gitdir: x").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("repo/link")).unwrap();
        assert!(
            linked_worktrees_under(&root).is_empty(),
            "a symlink can point outside the worktrees root"
        );
    }

    #[test]
    fn processes_group_by_worktree_and_orphans_are_flagged() {
        let procs = Procs(HashMap::from([
            (1, proc(0, 0, "/w/a/src", false)),      // the agent
            (2, proc(1, 0, "/w/a", false)),          // under the agent: not a service
            (3, proc(0, 0, "/w/a/web", false)),      // a dev server in a
            (4, proc(0, 0, "/r/main/sub", false)),   // in the main checkout
            (5, proc(0, 0, "/w/gone/x", true)),      // its worktree was deleted
            (7, proc(0, 0, "/w/app/old/y", true)),   // deleted, beside /w/app/live
            (6, proc(0, 0, "/tmp/elsewhere", true)), // deleted, but nowhere near a worktree
        ]));
        let exclude: HashSet<u32> = procs.tree(1).into_iter().collect();
        let wts = vec![
            ("/r/main".to_string(), false),
            ("/w/a".to_string(), true),
            ("/w/app/live".to_string(), true),
        ];
        let g = by_worktree(&procs, &exclude, &wts, |_| Some(false));
        assert_eq!(
            g["/w/a"],
            Group {
                pids: vec![3],
                orphaned: false
            }
        );
        assert_eq!(g["/r/main"].pids, vec![4]);
        assert_eq!(
            g["/w/gone"],
            Group {
                pids: vec![5],
                orphaned: true
            }
        );
        assert_eq!(g["/w/app/old"].pids, vec![7], "the deepest home names it");
        assert_eq!(g.len(), 4, "{g:?}");
    }

    #[test]
    fn an_unreadable_worktree_root_is_not_proof_it_is_gone() {
        let procs = Procs(HashMap::from([(5, proc(0, 0, "/w/gone/x", true))]));
        let wts = vec![("/w/a".to_string(), true)]; // makes /w a worktree home
        let g = by_worktree(&procs, &HashSet::new(), &wts, |_| None);
        assert!(
            !g.contains_key("/w/gone"),
            "a stat error is unknown, never evidence the worktree is gone"
        );
    }

    #[test]
    fn a_deleted_subdirectory_of_a_live_checkout_is_not_an_orphan() {
        let mut herdr = proc(0, 0, "/r", false);
        herdr.name = "herdr".into();
        let procs = Procs(HashMap::from([
            (1, herdr),
            (2, proc(1, 0, "/home/p/app", false)), // a pane shell in the main checkout
            (3, proc(0, 0, "/home/p/app", false)), // a server there
            (4, proc(0, 0, "/home/p/app/design/tmp", true)), // its subdirectory was deleted
            (5, proc(0, 0, "/home/p/gone-wt", true)), // a worktree beside it, deleted
            (6, proc(0, 0, "/home/p/still-here/x", true)), // deleted inside a dir that exists
        ]));
        let wts = vec![
            ("/home/p/app".to_string(), false),
            ("/home/p/app-wt".to_string(), true), // makes /home/p a worktree home
        ];
        let g = by_worktree(&procs, &HashSet::new(), &wts, |d| {
            Some(d == "/home/p/still-here")
        });
        assert_eq!(
            g["/home/p/app"],
            Group {
                pids: vec![3, 4],
                orphaned: false
            }
        );
        assert_eq!(
            g["/home/p/gone-wt"],
            Group {
                pids: vec![5],
                orphaned: true
            }
        );
        assert_eq!(
            g.len(),
            2,
            "no pane shell, no herdr, nothing under an existing dir: {g:?}"
        );
    }

    #[test]
    fn cpu_counts_new_processes_whole() {
        let before = Procs(HashMap::from([(1, proc(0, 1000, "/", false))]));
        let after = Procs(HashMap::from([
            (1, proc(0, 1500, "/", false)),
            (2, proc(1, 300, "/", false)),
        ]));
        assert_eq!(after.cpu_pct(&before, &[1, 2], 1000), 80);
    }

    #[tokio::test]
    async fn a_squash_merged_branch_holds_no_work_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let sh = |cmd: &str| {
            let ok = std::process::Command::new("sh")
                .args(["-c", cmd])
                .current_dir(dir.path())
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@t")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@t")
                .status()
                .unwrap()
                .success();
            assert!(ok, "{cmd}");
        };
        sh(
            "git init -q --bare o.git && git init -q -b main r && cd r && git remote add origin ../o.git \
            && git commit -q --allow-empty -m base && git push -q origin main \
            && git worktree add -q ../sq -b sq && cd ../sq && echo v > c.txt && git add c.txt && git commit -q -m feature \
            && cd ../r && git worktree add -q ../wip -b wip && cd ../wip && echo w > d.txt && git add d.txt && git commit -q -m wip \
            && cd ../r && echo v > c.txt && git add c.txt && git commit -q -m 'feature (#1)' && git push -q origin main",
        );
        let r = dir.path().join("r");
        let wts = worktrees("h", r.to_str().unwrap(), None).await.unwrap();
        let by = |b: &str| wts.iter().find(|w| w.branch.as_deref() == Some(b)).unwrap();
        assert!(
            by("sq").in_main && by("sq").files.is_empty(),
            "{:?}",
            by("sq")
        );
        assert!(
            !by("wip").in_main && by("wip").files == vec!["d.txt".to_string()],
            "{:?}",
            by("wip")
        );
    }

    #[tokio::test]
    async fn a_worktree_with_unpushed_and_dirty_work() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let sh = |cmd: &str| {
            let ok = std::process::Command::new("sh")
                .args(["-c", cmd])
                .current_dir(dir.path())
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .status()
                .unwrap()
                .success();
            assert!(ok, "{cmd}");
        };
        sh(
            "git init -q -b main r && cd r && git -c user.name=t -c user.email=t@t commit -q --allow-empty -m one \
            && echo x > a.txt && git add a.txt && git -c user.name=t -c user.email=t@t commit -q -m two \
            && git worktree add -q ../w -b feat && echo y > ../w/b.txt \
            && printf '[submodule \"lib\"]\\n\\tpath = lib\\n\\turl = x\\n' > ../w/.gitmodules && touch ../w/lib",
        );
        // git resolves the repo path; on macOS the temp dir is reached through a symlink.
        let repo = repo.canonicalize().unwrap();
        let r = repo.to_str().unwrap();
        assert_eq!(repo_of(&format!("{}/../w", r)).await.as_deref(), Some(r));
        let mut wts = worktrees("h", r, repo.parent()).await.unwrap();
        wts.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(wts.len(), 2, "{wts:#?}");
        let w = wts
            .iter()
            .find(|w| w.branch.as_deref() == Some("feat"))
            .unwrap();
        assert_eq!(
            (w.unpushed, w.dirty, w.dirty_submodules),
            (2, 3, 1),
            "no remote has either commit; three files are dirty, one a submodule"
        );
        assert!(w.herdr, "a linked worktree under the herdr directory");
        let main = wts.iter().find(|w| w.path == r).unwrap();
        assert!(!main.herdr, "a main checkout is never herdr's");
        let none = worktrees("h", r, None).await.unwrap();
        assert!(none.iter().all(|w| !w.herdr), "no herdr directory known");
        assert!(w.files.contains(&"b.txt".to_string()), "{:?}", w.files);
        assert!(
            !w.files.contains(&"lib".to_string()),
            "a submodule path is not work: {:?}",
            w.files
        );
        assert!(w.files.contains(&".gitmodules".to_string()));
    }

    #[test]
    fn herdrs_worktree_directory_comes_from_its_config() {
        let home = Path::new("/u");
        assert_eq!(herdr_dir("", home), Path::new("/u/.herdr/worktrees"));
        assert_eq!(
            herdr_dir("[ui]\nx = 1", home),
            Path::new("/u/.herdr/worktrees")
        );
        assert_eq!(
            herdr_dir("[worktrees]\ndirectory = \"~/wt\"", home),
            Path::new("/u/wt")
        );
        assert_eq!(
            herdr_dir("[worktrees]\ndirectory = \"/srv/wt\"", home),
            Path::new("/srv/wt")
        );
    }

    #[test]
    fn a_programs_own_daemon_is_infrastructure_not_a_session() {
        let argv = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(is_infra(&argv(&["/x/bin/codex", "app-server", "daemon"])));
        assert!(is_infra(&argv(&["/x/bin/claude", "daemon"])));
        assert!(!is_infra(&argv(&["/x/bin/codex"])));
        assert!(!is_infra(&argv(&[
            "/x/bin/claude",
            "--dangerously-skip-permissions"
        ])));
        // a "daemon" inside a -p prompt is no daemon — ps splits the quoted argument
        assert!(!is_infra(&argv(&[
            "/x/bin/claude",
            "-p",
            "restart",
            "the",
            "daemon"
        ])));
        assert!(!is_infra(&argv(&["/x/bin/claude", "-p", "daemon"])));
    }

    #[test]
    fn a_daemons_children_are_infrastructure_too() {
        let t = procs(&[(1, 0, 1, "codex"), (2, 1, 1, "codex"), (3, 2, 2, "codex")]);
        let infra: HashSet<u32> = [1].into_iter().collect();
        assert!(t.under_any(3, &infra));
        assert!(!t.under_any(3, &HashSet::new()));
    }

    #[test]
    fn an_unreadable_process_holds_a_dir_its_argv_or_environment_names() {
        let dir = "/h/.cache/dv-1-shots";
        let chrome = b"chrome\0--type=renderer\0--user-data-dir=/h/.cache/dv-1-shots/p\0";
        assert!(blob_names_dir(chrome, dir));
        assert!(blob_names_dir(b"HOME=/x\0XDG=/h/.cache/dv-1-shots\0", dir));
        assert!(!blob_names_dir(b"ssh-agent\0-D\0", dir));
        assert!(
            !blob_names_dir(b"x\0--dir=/h/.cache/dv-1-shots-2\0", dir),
            "a sibling is not the dir"
        );
    }

    #[test]
    fn an_open_file_table_without_this_process_proves_nothing() {
        let out = "p10\nn/w/a\np42\nn/bin/x\n";
        assert_eq!(open_in_lsof(out, "/w/a", 42), Ok(vec![10]));
        assert!(
            open_in_lsof(out, "/w/a", 7).is_err(),
            "a table missing this very process is partial"
        );
        assert!(open_in_lsof("", "/w/a", 7).is_err());
    }

    #[test]
    fn lsof_cwds_under_a_dir_name_their_pids() {
        let out = "p10\nfcwd\nn/w/a\np11\nfcwd\nn/w/a/sub\np12\nfcwd\nn/w/ab\np13\nfcwd\nn/x\n";
        assert_eq!(rooted_in_lsof(out, "/w/a"), vec![10, 11]);
    }

    #[tokio::test]
    async fn wait_free_returns_once_the_trees_processes_are_gone_and_names_those_that_stay() {
        let dir = tempfile::tempdir().unwrap();
        let start = |secs: &str| {
            tokio::process::Command::new("sleep")
                .arg(secs)
                .current_dir(dir.path())
                .kill_on_drop(true)
                .spawn()
                .unwrap()
        };
        let quick = start("1");
        let t = std::time::Instant::now();
        assert!(
            wait_free(dir.path(), std::time::Duration::from_secs(8))
                .await
                .is_empty()
        );
        assert!(
            t.elapsed() < std::time::Duration::from_secs(6),
            "{:?}",
            t.elapsed()
        );
        drop(quick);
        let stays = start("30");
        let left = wait_free(dir.path(), std::time::Duration::from_millis(600)).await;
        assert_eq!(left, vec![stays.id().unwrap()]);
    }

    #[test]
    fn lsof_is_found_by_absolute_path_when_the_supervisor_path_lacks_it() {
        assert_eq!(pick_lsof(|p| p == "/usr/sbin/lsof"), "/usr/sbin/lsof");
        assert_eq!(pick_lsof(|p| p == "/usr/bin/lsof"), "/usr/bin/lsof");
        assert_eq!(
            pick_lsof(|_| true),
            "/usr/sbin/lsof",
            "macOS keeps it in sbin"
        );
        assert_eq!(pick_lsof(|_| false), "lsof", "else whatever PATH finds");
    }

    #[test]
    fn occupants_splits_an_agents_leftovers_from_foreign_occupants() {
        let at = |ppid: u32, name: &str| {
            let mut p = proc(ppid, 0, "/w/dv-9/srv", false);
            p.name = name.into();
            p
        };
        let t = Procs(HashMap::from([
            (10, at(1, "node")),        // a reparented dev server: the agent's own
            (11, at(10, "npm")),        // under the agent's own: own too
            (12, at(1, "claude")),      // an agent program is never a leftover
            (13, at(12, "bash")),       // and nothing under one is either
            (14, at(1, "agent-fleet")), // the fleet's own: foreign
            (15, at(1, "node")),        // the caller's own pid: foreign
            (16, {
                let mut p = at(1, "vi");
                p.zombie = true;
                p
            }), // already dead: neither
            (17, proc(1, 0, "/w/other/x", false)), // outside the worktree: ignored
            // A live non-fleet parent (an sshd, a tmux server) is rooted elsewhere: what it
            // holds in the tree is never proved the agent's own and stays a refusal.
            (18, proc(1, 0, "/", false)),
            (19, at(18, "bash")),
            (20, proc(1, 0, "/w/other", false)),
            (21, at(20, "zsh")),
            // A tmux server launched in the tree daemonizes and keeps the tree as cwd — the
            // reparented shape of a leftover — but it is never proved, and the pane it holds
            // in the tree is never swept either. Its comm is "tmux: server", not "tmux".
            (22, at(1, "tmux: server")),
            (23, at(22, "bash")),
            // A screen daemon reports itself as SCREEN.
            (24, at(1, "SCREEN")),
            (25, at(24, "sh")),
            // An ssh ControlMaster a `git push` in the tree backgrounded keeps the tree as cwd;
            // it and its ProxyCommand serve other sessions: never a leftover.
            (26, {
                let mut p = at(1, "ssh");
                p.args = Some("ssh: /tmp/cm/a1b2c3 [mux]".into());
                p
            }),
            (27, at(26, "nc")),
        ]));
        let me: HashSet<u32> = [15].into_iter().collect();
        let (own, foreign) = occupants(&t, "/w/dv-9", &me);
        assert_eq!(own.iter().map(|l| l.pid).collect::<Vec<_>>(), vec![10, 11]);
        assert_eq!(
            foreign,
            vec![
                "SCREEN",
                "agent-fleet",
                "bash",
                "claude",
                "nc",
                "node",
                "sh",
                "ssh",
                "tmux: server",
                "zsh"
            ]
        );
    }

    #[test]
    fn worktree_orphans_proves_only_a_reparented_process_in_a_dead_worktree() {
        let now = Utc::now();
        let at = |ppid: u32, pgid: u32, cwd: &str| {
            let mut p = proc(ppid, 0, cwd, false);
            p.name = "node".into();
            p.pgid = Some(pgid);
            p.started = Some(now - chrono::Duration::hours(1));
            p
        };
        let t = Procs(HashMap::from([
            // a parent still around, its own group leader
            (5, proc(1, 0, "/w/live", false)),
            // reparented to init, cwd in a retired worktree, old: proved
            (20, at(1, 20, "/wt/ret/x")),
            // reparented, cwd deleted under a gone worktree, idle: proved
            (21, {
                let mut p = at(1, 21, "/wt/gone/x");
                p.deleted = true;
                p
            }),
            // parent alive and its own group leader: not reparented, same cwd as 20
            (22, at(5, 5, "/wt/ret/x")),
            // reparented in a retired worktree, but new and busy: not proved
            (23, {
                let mut p = at(1, 23, "/wt/ret/x");
                p.started = Some(now);
                p.cpu_ms = 9;
                p
            }),
            // an agent program rooted there is never proved
            (24, {
                let mut p = at(1, 24, "/wt/ret/x");
                p.name = "claude".into();
                p
            }),
            // neither is a session mux's server, whatever tree it daemonized in
            (30, {
                let mut p = at(1, 30, "/wt/ret/x");
                p.name = "tmux".into();
                p
            }),
            // the sweep's own pids are never proved
            (25, at(1, 25, "/wt/ret/x")),
            // a live agent's worktree is nobody's graveyard
            (26, at(1, 26, "/w/live/x")),
            // reparented under a live tree nested inside a grave path: not proved
            (29, at(1, 29, "/wt/ret/live/x")),
            // its group leader died and its parent is gone from the table: reparented
            // without ppid 1, proved under a gone root
            (27, at(66, 99, "/wt/gone/y")),
            // `by_worktree` already grouped it under the deleted root: cwd needn't match
            (28, at(1, 28, "/far/away")),
            (6, {
                let mut p = proc(1, 0, "/w/live", false);
                p.name = "bash".into();
                p.pgid = Some(6);
                p
            }),
        ]));
        let mut before = Procs::default();
        for (&pid, p) in &t.0 {
            before.0.insert(pid, p.clone());
        }
        before.0.get_mut(&23).unwrap().cpu_ms = 0; // 23 burned 9 ms between samples
        let retired = vec!["/wt/ret".to_string()];
        let gone = vec!["/wt/gone".to_string()];
        let in_deleted: HashSet<u32> = [28].into_iter().collect();
        let exclude: HashSet<u32> = [25].into_iter().collect();
        let live = vec!["/w/live".to_string(), "/wt/ret/live".to_string()];
        let graves = Graves {
            retired: &retired,
            gone: &gone,
            in_deleted: &in_deleted,
            live: &live,
        };
        let found = worktree_orphans(&t, &before, &graves, &exclude, now, ORPHAN_MIN);
        assert_eq!(
            found,
            HashMap::from([
                (20, "worktree retired"),
                (21, "worktree gone"),
                (27, "worktree gone"),
                (28, "worktree gone"),
            ])
        );
    }

    #[test]
    fn idle_evidence_dies_with_the_process_attempt_it_measured() {
        let now = Utc::now();
        let young = now - chrono::Duration::seconds(2);
        let previous = now - chrono::Duration::seconds(30);
        let fixture = |cwd: &str| {
            let mut p = proc(1, 0, cwd, false);
            p.pgid = Some(40);
            p.started = Some(young);
            p
        };
        let stale_before = |p: &Proc| {
            let mut b = p.clone();
            b.started = Some(previous);
            Procs(HashMap::from([(40, b)]))
        };

        let p = fixture("/wt/gone/x");
        let t = Procs(HashMap::from([(40, p.clone())]));
        let retired = Vec::new();
        let gone = vec!["/wt/gone".to_string()];
        let in_deleted = HashSet::new();
        let live = Vec::new();
        let graves = Graves {
            retired: &retired,
            gone: &gone,
            in_deleted: &in_deleted,
            live: &live,
        };
        assert!(
            worktree_orphans(
                &t,
                &stale_before(&p),
                &graves,
                &HashSet::new(),
                now,
                ORPHAN_MIN
            )
            .is_empty(),
            "the earlier sample named another process attempt"
        );
        let same = Procs(HashMap::from([(40, p.clone())]));
        assert_eq!(
            worktree_orphans(&t, &same, &graves, &HashSet::new(), now, ORPHAN_MIN),
            HashMap::from([(40, "worktree gone")]),
            "the same attempt's unchanged cpu is idle evidence"
        );

        let p = fixture("/w/live/x");
        let t = Procs(HashMap::from([(40, p.clone())]));
        let trees = vec!["/w/live".to_string()];
        assert!(
            live_strays(
                &t,
                &stale_before(&p),
                &trees,
                &HashSet::new(),
                now,
                ORPHAN_MIN
            )
            .is_empty(),
            "a live-tree stray likewise needs the same attempt's idle evidence"
        );
        let same = Procs(HashMap::from([(40, p.clone())]));
        assert_eq!(
            live_strays(&t, &same, &trees, &HashSet::new(), now, ORPHAN_MIN),
            HashMap::from([(40, LIVE_WHY)])
        );
    }

    #[test]
    fn idle_evidence_needs_a_known_process_start() {
        let now = Utc::now();
        let mut p = proc(1, 0, "/wt/gone/x", false);
        p.pgid = Some(40);
        p.started = None;
        let t = Procs(HashMap::from([(40, p.clone())]));
        let before = Procs(HashMap::from([(40, p)]));
        let retired = Vec::new();
        let gone = vec!["/wt/gone".to_string()];
        let in_deleted = HashSet::new();
        let live = Vec::new();
        let graves = Graves {
            retired: &retired,
            gone: &gone,
            in_deleted: &in_deleted,
            live: &live,
        };
        assert!(
            worktree_orphans(&t, &before, &graves, &HashSet::new(), now, ORPHAN_MIN).is_empty(),
            "two unknown starts are no proof of one process attempt"
        );
    }

    #[test]
    fn unheld_strays_proves_a_reparented_stray_in_an_unheld_worktree() {
        let now = Utc::now();
        let at = |ppid: u32, pgid: u32, cwd: &str| {
            let mut p = proc(ppid, 0, cwd, false);
            p.name = "node".into();
            p.pgid = Some(pgid);
            p.started = Some(now - chrono::Duration::hours(1));
            p
        };
        let t = Procs(HashMap::from([
            // reparented into a worktree no live agent holds, old: proved
            (40, at(1, 40, "/wt/free/x")),
            // reparented into it but young and busy: not proved
            (41, {
                let mut p = at(1, 41, "/wt/free/x");
                p.started = Some(now);
                p.cpu_ms = 9;
                p
            }),
            // a fleet process is never proved
            (42, {
                let mut p = at(1, 42, "/wt/free/x");
                p.name = "agent-fleet".into();
                p
            }),
            // nor is a process under one
            (43, {
                let mut p = at(42, 43, "/wt/free/x");
                p.pgid = Some(43);
                p
            }),
            // the caller's own pids are never proved
            (44, at(1, 44, "/wt/free/x")),
            // outside the unheld tree: no proof here
            (45, at(1, 45, "/wt/other/x")),
        ]));
        let mut before = Procs::default();
        for (&pid, p) in &t.0 {
            before.0.insert(pid, p.clone());
        }
        before.0.get_mut(&41).unwrap().cpu_ms = 0;
        let trees = vec!["/wt/free".to_string()];
        let exclude: HashSet<u32> = [44].into_iter().collect();
        let found = unheld_strays(&t, &before, &trees, &exclude, now);
        assert_eq!(found, HashMap::from([(40, UNHELD_WHY)]));
    }

    #[test]
    fn an_unheld_busy_stray_waits_unheld_min_not_orphan_min() {
        // #366: a job someone may still be running over ssh, 3 min old: no verdict, busy or
        // idle (a job waiting on a browser or the network looks idle between two samples).
        let now = Utc::now();
        let at = |age: Option<i64>, cpu_ms: u64| {
            let mut p = proc(1, cpu_ms, "/wt/free/x", false);
            p.pgid = Some(40);
            p.started = age.map(|m| now - chrono::Duration::minutes(m));
            p
        };
        let trees = vec!["/wt/free".to_string()];
        let found = |age: Option<i64>, busy: bool| {
            let t = Procs(HashMap::from([(40, at(age, if busy { 9 } else { 0 }))]));
            let before = Procs(HashMap::from([(40, at(age, 0))]));
            unheld_strays(&t, &before, &trees, &HashSet::new(), now)
        };
        assert!(UNHELD_MIN > ORPHAN_MIN);
        for busy in [true, false] {
            assert!(found(Some(3), busy).is_empty(), "3 min old: too young");
            assert_eq!(found(Some(11), busy), HashMap::from([(40, UNHELD_WHY)]));
            assert!(found(None, busy).is_empty(), "no start time: never proved");
        }
    }

    #[test]
    fn live_strays_flags_a_reparented_stray_in_a_live_worktree_but_kills_nothing() {
        let now = Utc::now();
        let at = |ppid: u32, pgid: u32, cwd: &str| {
            let mut p = proc(ppid, 0, cwd, false);
            p.name = "node".into();
            p.pgid = Some(pgid);
            p.started = Some(now - chrono::Duration::hours(1));
            p
        };
        let t = Procs(HashMap::from([
            // a live parent, its own group leader
            (5, {
                let mut p = proc(0, 0, "/w/live", false);
                p.pgid = Some(5);
                p
            }),
            // reparented into the live tree, old: the flag
            (30, at(1, 30, "/w/live/x")),
            // reparented into it but young and busy: not proved
            (31, {
                let mut p = at(1, 31, "/w/live/x");
                p.started = Some(now);
                p.cpu_ms = 9;
                p
            }),
            // a live parent in the tree: the stray's own shell still owns it
            (32, at(5, 5, "/w/live/x")),
            // reparented in a dead worktree: `worktree_orphans`'s ground, not this one's
            (33, at(1, 33, "/wt/dead/x")),
            // a fleet process is never flagged
            (34, {
                let mut p = at(1, 34, "/w/live/x");
                p.name = "agent-fleet".into();
                p
            }),
            // the caller's own pids are never flagged
            (35, at(1, 35, "/w/live/x")),
        ]));
        let mut before = Procs::default();
        for (&pid, p) in &t.0 {
            before.0.insert(pid, p.clone());
        }
        before.0.get_mut(&31).unwrap().cpu_ms = 0;
        let trees = vec!["/w/live".to_string()];
        let exclude: HashSet<u32> = [35].into_iter().collect();
        let found = live_strays(&t, &before, &trees, &exclude, now, ORPHAN_MIN);
        assert_eq!(found, HashMap::from([(30, LIVE_WHY)]));
    }

    // ---------- attribution (#449) ----------

    /// `(session, pane, agent, since, until)` — a `PaneSpawns` row with borrowed strings.
    type SpawnFixture<'a> = Vec<(
        &'a str,
        &'a str,
        &'a str,
        DateTime<Utc>,
        Option<DateTime<Utc>>,
    )>;

    /// An `Attrib` with a fixed per-pid marker fixture; `ran` is every tree a spawn
    /// recorded for an agent (linked worktree or an in-place main checkout). Every agent
    /// id the fixture names counts as known to the state.
    fn attrib_of(
        panes: Vec<(&str, &str, &str)>,
        spawned: SpawnFixture<'_>,
        detached: Vec<(u32, &str)>,
        ran: Vec<(&str, &str)>,
        marks: HashMap<u32, Option<Marks>>,
    ) -> Attrib<'static> {
        let mut known: HashSet<String> = HashSet::new();
        for (_, _, a) in &panes {
            known.insert(a.to_string());
        }
        for (_, _, a, ..) in &spawned {
            known.insert(a.to_string());
        }
        for (_, a) in &detached {
            known.insert(a.to_string());
        }
        for (_, a) in &ran {
            known.insert(a.to_string());
        }
        for m in marks.values().flatten() {
            if let Some(a) = &m.agent {
                known.insert(a.clone());
            }
        }
        Attrib {
            panes: panes
                .into_iter()
                .map(|(s, p, a)| ((s.to_string(), p.to_string()), a.to_string()))
                .collect(),
            spawned: spawned
                .into_iter()
                .map(|(s, p, a, t, u)| (s.to_string(), p.to_string(), a.to_string(), t, u))
                .collect(),
            detached: detached
                .into_iter()
                .map(|(g, a)| (g, a.to_string()))
                .collect(),
            trees: Vec::new(),
            ran: ran
                .into_iter()
                .map(|(t, a)| (t.to_string(), a.to_string()))
                .collect(),
            known,
            env: Box::new(move |pid| marks.get(&pid).cloned().flatten()),
            cache: std::cell::RefCell::new(HashMap::new()),
            signal_cache: std::cell::RefCell::new(HashMap::new()),
        }
    }

    fn reparented(pid: u32, now: DateTime<Utc>) -> Proc {
        let mut p = proc(1, 0, "/tmp/x", false);
        p.name = "node".into();
        p.pgid = Some(pid);
        p.started = Some(now - chrono::Duration::hours(1));
        p
    }

    #[test]
    fn marks_of_env_reads_the_job_and_pane_markers() {
        let blob = b"PATH=/bin\0AGENT_FLEET_JOB=agent:h/s/a-1\0HERDR_SESSION=s\0HERDR_PANE_ID=w:1\0OTHER=1\0";
        let m = marks_of_env(blob);
        assert_eq!(m.agent.as_deref(), Some("agent:h/s/a-1"));
        assert_eq!(m.pane, Some(("s".to_string(), "w:1".to_string())));
        // The pane marker needs both halves.
        assert_eq!(marks_of_env(b"HERDR_PANE_ID=w:1\0").pane, None);
        // A non-agent value is no marker.
        assert_eq!(marks_of_env(b"AGENT_FLEET_JOB=x\0").agent, None);
        // `AGENT_FLEET_AGENT` is the human's CLI identity: it attributes nobody, whoever
        // sets it.
        assert_eq!(
            marks_of_env(b"AGENT_FLEET_AGENT=agent:h/s/a-1\0").agent,
            None
        );
    }

    #[test]
    fn a_live_agents_marked_detached_child_is_its_owners_never_an_orphan() {
        // The #449 incident: a live in-place agent's detached job, reparented in the main
        // checkout, marked by the pane env it inherited. Attributed to its agent — never
        // ORPHAN while the agent is up.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, {
            let mut p = reparented(30, now);
            p.cwd = Some("/repo/main".into());
            p
        })]));
        let before = t.0.iter().map(|(&k, v)| (k, v.clone())).collect();
        let before = Procs(before);
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: None,
                pane: Some(("s".into(), "w:1".into())),
            }),
        )]);
        let attrib = attrib_of(
            vec![("s", "w:1", "agent:h/s/r-1")],
            Vec::new(),
            Vec::new(),
            vec![("/repo/main", "agent:h/s/r-1")],
            marks,
        );
        assert_eq!(attrib.owner(&t, 30).as_deref(), Some("agent:h/s/r-1"));
        // The pane mark spares broadly and signals narrowly: the root's cwd is inside a
        // tree the agent ran, so a retire may signal it — but while the agent is up no
        // orphan proof ever lands.
        assert_eq!(
            attrib.signal_owner(&t, 30).as_deref(),
            Some("agent:h/s/r-1")
        );
        let up: HashSet<String> = ["agent:h/s/r-1".to_string()].into_iter().collect();
        let found = attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
        assert!(found.is_empty(), "a live agent's own is never an orphan");
    }

    #[test]
    fn after_its_agent_retires_the_marked_leftover_is_an_orphan() {
        // The same process, its agent gone: the pane marker resolves through the spawn
        // record (the pane is no longer held by anyone live), and the orphan proof lands.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, {
            let mut p = reparented(30, now);
            p.cwd = Some("/repo/main".into());
            p
        })]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: None,
                pane: Some(("s".into(), "w:1".into())),
            }),
        )]);
        let attrib = attrib_of(
            Vec::new(),
            vec![(
                "s",
                "w:1",
                "agent:h/s/r-1",
                now - chrono::Duration::hours(3),
                None,
            )],
            Vec::new(),
            vec![("/repo/main", "agent:h/s/r-1")],
            marks,
        );
        let up: HashSet<String> = HashSet::new();
        let found = attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
        assert_eq!(
            found,
            HashMap::from([(30, "its agent r-1 gone".to_string())])
        );
    }

    #[test]
    fn attributed_idle_evidence_dies_with_the_process_attempt_it_measured() {
        let now = Utc::now();
        let mut p = reparented(30, now);
        p.started = Some(now - chrono::Duration::seconds(2));
        p.cwd = Some("/repo/main".into());
        let t = Procs(HashMap::from([(30, p.clone())]));
        let mut old = p.clone();
        old.started = Some(now - chrono::Duration::seconds(30));
        let before = Procs(HashMap::from([(30, old)]));
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: None,
                pane: Some(("s".into(), "w:1".into())),
            }),
        )]);
        let attrib = attrib_of(
            Vec::new(),
            vec![(
                "s",
                "w:1",
                "agent:h/s/r-1",
                now - chrono::Duration::hours(3),
                None,
            )],
            Vec::new(),
            vec![("/repo/main", "agent:h/s/r-1")],
            marks,
        );
        assert!(
            attributed_strays(
                &t,
                &before,
                &attrib,
                &HashSet::new(),
                &HashSet::new(),
                now,
                ORPHAN_MIN
            )
            .is_empty(),
            "a reused pid must not inherit the prior process's idle evidence"
        );
        let same = Procs(HashMap::from([(30, p)]));
        assert_eq!(
            attributed_strays(
                &t,
                &same,
                &attrib,
                &HashSet::new(),
                &HashSet::new(),
                now,
                ORPHAN_MIN
            ),
            HashMap::from([(30, "its agent r-1 gone".to_string())])
        );
    }

    #[test]
    fn a_job_marked_root_outside_the_recorded_group_signals_only_where_the_agent_ran() {
        // A daemon that inherited `AGENT_FLEET_JOB` but escaped the recorded group —
        // gpg-agent from `git commit -S`, an sccache/gradle daemon the job started: the
        // mark spares it broadly, and signals it only when its leaked root also ran in
        // a tree the agent ran.
        let now = Utc::now();
        let root_at = |cwd: &str| {
            Procs(HashMap::from([(30, {
                let mut p = reparented(30, now);
                p.cwd = Some(cwd.into());
                p
            })]))
        };
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: Some("agent:h/s/r-1".into()),
                pane: None,
            }),
        )]);
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![("/repo/wt-1", "agent:h/s/r-1")],
            marks.clone(),
        );
        let t = root_at("/var/lib/daemon");
        // Broadly the job's — spared while it lives.
        assert_eq!(attrib.owner(&t, 30).as_deref(), Some("agent:h/s/r-1"));
        // Narrowly nobody's: the mark alone, out of the group and out of its trees.
        assert_eq!(attrib.signal_owner(&t, 30), None);
        // A member of the recorded group signals — it IS the job.
        let grouped = attrib_of(
            Vec::new(),
            Vec::new(),
            vec![(30, "agent:h/s/r-1")],
            vec![("/repo/wt-1", "agent:h/s/r-1")],
            marks.clone(),
        );
        assert_eq!(
            grouped.signal_owner(&t, 30).as_deref(),
            Some("agent:h/s/r-1")
        );
        // So does a leaked root cwd'd inside a tree the agent ran.
        let t = root_at("/repo/wt-1/target");
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![("/repo/wt-1", "agent:h/s/r-1")],
            marks,
        );
        assert_eq!(
            attrib.signal_owner(&t, 30).as_deref(),
            Some("agent:h/s/r-1")
        );
    }

    #[test]
    fn the_orphan_record_drops_a_live_owners_pids() {
        // (#449): the `worktree.procs` record is what `doctor::killable` and `kill`'s
        // `still_orphaned` read as actionable — a pid a live agent still owns must not
        // be in a deleted worktree's published group.
        let now = Utc::now();
        let in_gone = |pid| {
            let mut p = reparented(pid, now);
            p.cwd = Some("/w/gone".into());
            p
        };
        let t = Procs(HashMap::from([
            (30, in_gone(30)),
            (31, in_gone(31)),
            (32, in_gone(32)),
        ]));
        let marks = HashMap::from([
            (
                30,
                Some(Marks {
                    agent: Some("agent:h/s/r-1".into()),
                    pane: None,
                }),
            ),
            (
                32,
                Some(Marks {
                    agent: Some("agent:h/s/r-1".into()),
                    pane: None,
                }),
            ),
        ]);
        let attrib = attrib_of(Vec::new(), Vec::new(), Vec::new(), Vec::new(), marks);
        let up: HashSet<String> = ["agent:h/s/r-1".to_string()].into_iter().collect();
        let mut groups = BTreeMap::from([
            (
                "/w/mixed".to_string(),
                Group {
                    pids: vec![30, 31],
                    orphaned: true,
                },
            ),
            (
                "/w/all-owned".to_string(),
                Group {
                    pids: vec![32],
                    orphaned: true,
                },
            ),
            (
                "/w/live".to_string(),
                Group {
                    pids: vec![30],
                    orphaned: false,
                },
            ),
            (
                "/w/forgotten".to_string(),
                Group {
                    pids: vec![30, 31],
                    orphaned: false,
                },
            ),
        ]);
        let held: HashSet<String> = ["/w/live".to_string()].into_iter().collect();
        drop_live_owned(&mut groups, &t, &attrib, &up, &held);
        assert_eq!(groups["/w/mixed"].pids, vec![31]);
        assert!(groups["/w/mixed"].orphaned, "somebody's stray still there");
        assert!(
            groups["/w/all-owned"].pids.is_empty() && !groups["/w/all-owned"].orphaned,
            "nothing left to act on — not orphaned"
        );
        assert_eq!(
            groups["/w/forgotten"].pids,
            vec![31],
            "no live agent holds the forgotten tree — the owner's pid drops like an orphan's"
        );
        assert_eq!(
            groups["/w/live"].pids,
            vec![30],
            "a live tree's record keeps its agent's own processes"
        );
    }

    #[test]
    fn a_pane_marked_daemon_out_of_the_agents_trees_is_spared_never_signalled() {
        // A shared daemon the pane's tenant started somewhere else (a build daemon, an
        // editor service): the mark spares it from every orphan proof, but its leaked
        // root's cwd is in no tree the agent ran — a retire must not signal it, and a
        // dead owner never proves it.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, {
            let mut p = reparented(30, now);
            p.cwd = Some("/var/lib/daemon".into());
            p
        })]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: None,
                pane: Some(("s".into(), "w:1".into())),
            }),
        )]);
        let attrib = attrib_of(
            vec![("s", "w:1", "agent:h/s/r-1")],
            Vec::new(),
            Vec::new(),
            vec![("/repo/wt-1", "agent:h/s/r-1")],
            marks,
        );
        // Broadly the pane tenant's: spared while it lives, covered like its own.
        assert_eq!(attrib.owner(&t, 30).as_deref(), Some("agent:h/s/r-1"));
        // Narrowly nobody's: no fleet-issued mark reaches it.
        assert_eq!(attrib.signal_owner(&t, 30), None);
        assert!(
            attributed(&t, &attrib, "agent:h/s/r-1", &HashSet::new()).is_empty(),
            "a retire signals it never"
        );
        // And with the tenant down it still proves nothing — the mark alone is no proof.
        let found = attributed_strays(
            &t,
            &before,
            &attrib,
            &HashSet::new(),
            &HashSet::new(),
            now,
            ORPHAN_MIN,
        );
        assert!(
            found.is_empty(),
            "a pane-marked out-of-tree daemon is never proved"
        );
    }

    #[test]
    fn a_mark_with_an_unknown_agent_id_proves_nothing() {
        // An env any process may carry names nobody the state knows: the reparented
        // process is not proved on it.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, reparented(30, now))]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let marks = HashMap::from([(
            30,
            Some(Marks {
                agent: Some("agent:h/s/ghost".into()),
                pane: None,
            }),
        )]);
        let mut attrib = attrib_of(Vec::new(), Vec::new(), Vec::new(), Vec::new(), marks);
        attrib.known.clear();
        assert_eq!(attrib.owner(&t, 30).as_deref(), Some("agent:h/s/ghost"));
        let found = attributed_strays(
            &t,
            &before,
            &attrib,
            &HashSet::new(),
            &HashSet::new(),
            now,
            ORPHAN_MIN,
        );
        assert!(found.is_empty(), "an unknown id is nobody's proof");
    }

    #[test]
    fn a_pane_marker_names_the_tenant_the_process_started_under() {
        // Pane reuse: `w:1` held r-old in `[t0, t1)`, then r-new from `t1`. A process
        // started inside a tenancy names its holder — the live pane map is only a
        // fallback.
        let now = Utc::now();
        let t0 = now - chrono::Duration::hours(5);
        let t1 = now - chrono::Duration::hours(3);
        let m = Marks {
            agent: None,
            pane: Some(("s".into(), "w:1".into())),
        };
        let spawned: PaneSpawns = vec![
            (
                "s".into(),
                "w:1".into(),
                "agent:h/s/r-old".into(),
                t0,
                Some(t1),
            ),
            ("s".into(), "w:1".into(), "agent:h/s/r-new".into(), t1, None),
        ];
        let panes: PaneOwners =
            HashMap::from([(("s".into(), "w:1".into()), "agent:h/s/r-new".into())]);
        assert_eq!(
            mark_owner(&m, &panes, &spawned, Some(now - chrono::Duration::hours(4))),
            Some("agent:h/s/r-old".to_string())
        );
        assert_eq!(
            mark_owner(&m, &panes, &spawned, Some(now - chrono::Duration::hours(2))),
            Some("agent:h/s/r-new".to_string())
        );
        // A start before every recorded tenancy names nobody — not the live holder.
        assert_eq!(
            mark_owner(&m, &panes, &spawned, Some(now - chrono::Duration::hours(9))),
            None
        );
        // No start time: the live holder is the only defensible tenant.
        assert_eq!(
            mark_owner(&m, &panes, &spawned, None),
            Some("agent:h/s/r-new".to_string())
        );
        // A pane no spawn recorded resolves to its live holder, or nobody.
        assert_eq!(
            mark_owner(
                &Marks {
                    agent: None,
                    pane: Some(("s".into(), "w:9".into())),
                },
                &panes,
                &spawned,
                Some(now),
            ),
            None
        );
    }

    #[test]
    fn a_detach_group_record_attributes_its_members() {
        // `run --detach` recorded pgid 40 for the agent: a member of that group is its
        // owner's without any env read; the group outlives the CLI that spawned it.
        let now = Utc::now();
        let t = Procs(HashMap::from([
            (40, {
                let mut p = reparented(40, now);
                p.cwd = None;
                p
            }),
            (41, {
                let mut p = reparented(41, now);
                p.pgid = Some(40);
                p.cwd = None;
                p
            }),
        ]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            vec![(40, "agent:h/s/d-1")],
            Vec::new(),
            HashMap::new(),
        );
        assert_eq!(attrib.owner(&t, 41).as_deref(), Some("agent:h/s/d-1"));
        let up = HashSet::new();
        let found = attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
        assert_eq!(
            found,
            HashMap::from([
                (40, "its agent d-1 gone".to_string()),
                (41, "its agent d-1 gone".to_string())
            ])
        );
    }

    /// A `run --detach` server that set its own process group and was reparented to init is
    /// its agent's own job by its mark, for that agent alone.
    #[test]
    fn a_job_that_left_its_group_is_still_its_agents_own() {
        let now = Utc::now();
        let t = Procs(HashMap::from([(41, reparented(41, now))]));
        let env = |pid: u32| {
            (pid == 41).then(|| Marks {
                agent: Some("agent:h/s/d-1".into()),
                pane: None,
            })
        };
        assert!(own_job(&t, 41, "agent:h/s/d-1", env));
        assert!(!own_job(&t, 41, "agent:h/s/x-2", env), "another agent's");
        assert!(!own_job(&t, 41, "agent:h/s/d-1", |_| None), "no mark");
        let mut svc = t.0[&41].clone();
        svc.service = Some("unit".into());
        let t = Procs(HashMap::from([(41, svc)]));
        assert!(
            !own_job(&t, 41, "agent:h/s/d-1", env),
            "a service manager's own"
        );
    }

    /// #470: a job that hides its environment (`PR_SET_DUMPABLE=0`) and left its group is its
    /// agent's by the session it started in; never another agent's, a person's login session,
    /// a reused session, or a process older than the job.
    #[test]
    fn a_job_that_hides_its_environment_is_its_agents_by_its_session() {
        let now = Utc::now();
        let job = now - chrono::Duration::minutes(30);
        let mut p = reparented(41, now);
        p.started = Some(job + chrono::Duration::seconds(1));
        p.sid = Some(500);
        let t = Procs(HashMap::from([(41, p.clone())]));
        let sessions = BTreeMap::from([(
            "h:500".to_string(),
            crate::state::JobSession {
                agent: "agent:h/s/b-1".into(),
                started: job,
            },
        )]);
        let own = |t: &Procs, agent: &str, logins: &[u32]| {
            own_session_job(t, 41, agent, "h", &sessions, logins)
        };
        assert!(own(&t, "agent:h/s/b-1", &[]));
        assert!(!own(&t, "agent:h/s/x-2", &[]), "another agent's");
        assert!(
            !own(&t, "agent:h/s/b-1", &[500]),
            "a person's login session"
        );
        assert!(
            !own_session_job(&t, 41, "agent:h/s/b-1", "h2", &sessions, &[]),
            "another host's session"
        );
        let mut nosid = p.clone();
        nosid.sid = None;
        let t1 = Procs(HashMap::from([(41, nosid)]));
        assert!(!own(&t1, "agent:h/s/b-1", &[]), "no session read");
        let mut other = p.clone();
        other.sid = Some(501);
        let t1 = Procs(HashMap::from([(41, other)]));
        assert!(!own(&t1, "agent:h/s/b-1", &[]), "another session");
        let mut old = p.clone();
        old.started = Some(job - chrono::Duration::seconds(1));
        let t2 = Procs(HashMap::from([(41, old)]));
        assert!(!own(&t2, "agent:h/s/b-1", &[]), "older than the job");
        // The session's pid now leads a newer process: a reused session.
        let mut leader = reparented(500, now);
        leader.started = Some(now);
        let t3 = Procs(HashMap::from([(41, p.clone()), (500, leader)]));
        assert!(!own(&t3, "agent:h/s/b-1", &[]), "a reused session");
        let mut zombie = p.clone();
        zombie.zombie = true;
        let t4 = Procs(HashMap::from([(41, zombie)]));
        assert!(!own(&t4, "agent:h/s/b-1", &[]), "a zombie");
        let mut svc = p.clone();
        svc.service = Some("unit".into());
        let t5 = Procs(HashMap::from([(41, svc)]));
        assert!(!own(&t5, "agent:h/s/b-1", &[]), "a service manager's own");
        // A session no live process holds has ended: its host ends the record.
        let mut st = crate::state::State::default();
        st.job_sessions = sessions.clone();
        st.job_sessions.insert(
            "h:600".into(),
            crate::state::JobSession {
                agent: "agent:h/s/c-1".into(),
                started: job,
            },
        );
        st.job_sessions.insert(
            "h2:700".into(),
            crate::state::JobSession {
                agent: "agent:h2/s/d-1".into(),
                started: job,
            },
        );
        assert_eq!(
            ended_sessions(&st, "h", &t, now),
            [(600, "agent:h/s/c-1".to_string())],
            "500 is held by pid 41; h2's is its own host's to end"
        );
        // A job started after the table was read is not in it yet: not ended.
        assert!(ended_sessions(&st, "h", &t, job).is_empty());
        // #477: a session whose pid now leads a newer process was reused: the old one ended,
        // even though a process holds the number. Its own leader holds it as itself.
        let mut newer = reparented(500, now);
        newer.started = Some(now);
        newer.sid = Some(500);
        let mut own_leader = newer.clone();
        own_leader.started = Some(job);
        let reused = Procs(HashMap::from([(41, p.clone()), (500, newer)]));
        let mut ended = ended_sessions(&st, "h", &reused, now);
        ended.sort();
        assert_eq!(
            ended,
            [
                (500, "agent:h/s/b-1".to_string()),
                (600, "agent:h/s/c-1".to_string())
            ]
        );
        let led = Procs(HashMap::from([(41, p.clone()), (500, own_leader)]));
        assert_eq!(
            ended_sessions(&st, "h", &led, now),
            [(600, "agent:h/s/c-1".to_string())]
        );
        let stat =
            "1031523 (brain) S 1 1031523 1031511 0 -1 4194560 1 0 0 0 1 2 3 4 20 0 1 0 99 5 6";
        assert_eq!(parse_stat(stat).map(|t| t.5), Some(1031511));
    }

    /// #481 review: once a job's leader exits and its group record clears, another agent's
    /// record claiming the session (a later `started` of its own say) takes nothing: the job
    /// that still holds it stays its owner's to kill, never the claimant's.
    #[test]
    fn another_agent_cannot_take_over_a_live_job_session() {
        use crate::event::{Actor, ActorKind, Envelope, Known, ProcessDetached};
        let now = Utc::now();
        let t0 = now - chrono::Duration::hours(1);
        let (a, b) = ("agent:h/s/a", "agent:h/s/b");
        let rec = |by: &str, agent: &str, started: Option<DateTime<Utc>>, sid| {
            Envelope::new(
                Actor {
                    kind: if by.starts_with("host:") {
                        ActorKind::Host
                    } else {
                        ActorKind::Agent
                    },
                    id: by.into(),
                },
                "p",
                Known::ProcessDetached(ProcessDetached {
                    host: "h".into(),
                    pid: 600,
                    agent: agent.into(),
                    cmd: None,
                    started,
                    sid,
                }),
            )
            .into_event()
        };
        let mut s = crate::state::State::default();
        s.apply(&rec(a, a, Some(t0), Some(600)));
        // The leader exits: the host clears the group record; the session stays a's.
        s.apply(&rec("host:h", a, None, None));
        s.apply(&rec(
            b,
            b,
            Some(t0 + chrono::Duration::minutes(1)),
            Some(600),
        ));
        assert_eq!(s.job_sessions["h:600"].agent, a);
        // a's child still holds the session, its leader pid is gone.
        let mut child = reparented(41, now);
        child.started = Some(t0 + chrono::Duration::minutes(10));
        child.sid = Some(600);
        let procs = Procs(HashMap::from([(41, child)]));
        assert!(ended_sessions(&s, "h", &procs, now).is_empty());
        let own = |agent| own_session_job(&procs, 41, agent, "h", &s.job_sessions, &[]);
        assert!(own(a), "still a's job");
        assert!(!own(b), "never b's");
    }

    #[test]
    fn a_subtree_under_an_attributed_root_is_the_owners() {
        // Live case 2: a heartbeat four levels under a detached release gate. The leaf's
        // own env and cwd show nothing — the attributed root above it owns it.
        let now = Utc::now();
        let mut root = reparented(50, now);
        root.cwd = Some("/repo/main".into());
        let mut mid = proc(50, 0, "/repo/main", false);
        mid.pgid = Some(50);
        mid.started = Some(now - chrono::Duration::hours(1));
        let mut leaf = proc(51, 0, "/tmp", false);
        leaf.pgid = Some(50);
        leaf.started = Some(now - chrono::Duration::hours(1));
        let t = Procs(HashMap::from([(50, root), (51, mid), (52, leaf)]));
        let marks = HashMap::from([(
            50,
            Some(Marks {
                agent: Some("agent:h/s/r-9".into()),
                pane: None,
            }),
        )]);
        let attrib = attrib_of(Vec::new(), Vec::new(), Vec::new(), Vec::new(), marks);
        assert_eq!(attrib.owner(&t, 52).as_deref(), Some("agent:h/s/r-9"));
        assert_eq!(attrib.owner(&t, 51).as_deref(), Some("agent:h/s/r-9"));
    }

    #[test]
    fn a_main_checkout_cwd_attributes_to_nobody() {
        // The shared main checkout holds nobody's processes by cwd alone: the in-place
        // agent may leave them to the human — "unattributed, kept", never a proof.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, {
            let mut p = reparented(30, now);
            p.cwd = Some("/repo/main".into());
            p
        })]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let mut attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            HashMap::new(),
        );
        // Only LINKED trees attribute; the main checkout is not among them.
        attrib.trees = vec![("/repo/wt-1".to_string(), "agent:h/s/a-1".to_string())];
        assert_eq!(attrib.owner(&t, 30), None);
        let up = HashSet::new();
        let found = attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
        assert!(found.is_empty());
    }

    #[test]
    fn an_unreadable_environment_is_unknown_never_an_orphan() {
        // env_mark's None is unknown, not "not owned": no marker attribution fires, and
        // the process proves nothing on that strength.
        let now = Utc::now();
        let t = Procs(HashMap::from([(30, {
            let mut p = reparented(30, now);
            p.cwd = Some("/anywhere".into());
            p
        })]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            HashMap::new(),
        );
        assert_eq!(attrib.owner(&t, 30), None);
        let up = HashSet::new();
        assert!(
            attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN)
                .is_empty()
        );
    }

    #[test]
    fn attributed_collects_only_the_retiring_agents_leftovers() {
        // Retire's share: the retiring agent's marked procs and what runs under them —
        // reparented roots and their descendants — never another agent's, never a service's.
        let now = Utc::now();
        let mut root = reparented(60, now);
        root.cwd = Some("/repo/main".into());
        let mut kid = proc(60, 0, "/repo/main", false);
        kid.pgid = Some(60);
        kid.started = Some(now - chrono::Duration::hours(1));
        let mut other = reparented(70, now);
        other.cwd = Some("/repo/main".into());
        // pid 81: itself marked, also under the attributed reparented root.
        let mut marked_kid = proc(60, 0, "/repo/main", false);
        marked_kid.pgid = Some(90);
        marked_kid.started = Some(now - chrono::Duration::hours(1));
        let mut svc = reparented(80, now);
        svc.service = Some("x.service".into());
        svc.cwd = Some("/repo/main".into());
        let t = Procs(HashMap::from([
            (60, root),
            (61, kid),
            (70, other),
            (80, svc),
            (81, marked_kid),
        ]));
        let marks = HashMap::from([
            (
                60,
                Some(Marks {
                    agent: Some("agent:h/s/a-1".into()),
                    pane: None,
                }),
            ),
            (
                70,
                Some(Marks {
                    agent: Some("agent:h/s/b-2".into()),
                    pane: None,
                }),
            ),
            (
                80,
                Some(Marks {
                    agent: Some("agent:h/s/a-1".into()),
                    pane: None,
                }),
            ),
            (
                81,
                Some(Marks {
                    agent: Some("agent:h/s/a-1".into()),
                    pane: None,
                }),
            ),
        ]);
        // The marked reparented roots' cwd sits in the checkout each agent ran in —
        // the mark alone, out of it, would never signal.
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![
                ("/repo/main", "agent:h/s/a-1"),
                ("/repo/main", "agent:h/s/b-2"),
            ],
            marks,
        );
        let got: Vec<u32> = attributed(&t, &attrib, "agent:h/s/a-1", &HashSet::new())
            .iter()
            .map(|l| l.pid)
            .collect();
        assert_eq!(got, vec![60, 61, 81]);
    }

    #[test]
    fn a_child_of_a_marked_root_outside_the_ran_trees_is_not_attributed() {
        // The kill-side gap (#449): gpg-agent escapes the job's tree and scdaemon
        // spawns under it still parented, inheriting AGENT_FLEET_JOB. kill's `marked`
        // set is `attributed`, so the child is no more the agent's own than its
        // correctly-spared parent — the mark alone, out of the agent's `ran` trees,
        // signals nobody.
        let now = Utc::now();
        let mut root = reparented(50, now);
        root.cwd = Some("/var/lib/daemon".into());
        let mut kid = proc(50, 0, "/var/lib/daemon", false);
        kid.pgid = Some(50);
        kid.started = Some(now - chrono::Duration::minutes(5));
        let t = Procs(HashMap::from([(50, root), (51, kid)]));
        let marks = HashMap::from([
            (
                50,
                Some(Marks {
                    agent: Some("agent:h/s/a".into()),
                    pane: None,
                }),
            ),
            (
                51,
                Some(Marks {
                    agent: Some("agent:h/s/a".into()),
                    pane: None,
                }),
            ),
        ]);
        // The agent ran /repo/wt-1 — the escaped helper's cwd is nowhere near it.
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![("/repo/wt-1", "agent:h/s/a")],
            marks,
        );
        assert!(
            attributed(&t, &attrib, "agent:h/s/a", &HashSet::new()).is_empty(),
            "inheriting the mark under an unproved root signals nobody"
        );
    }

    #[test]
    fn a_chain_under_a_detached_root_is_the_owners_while_it_lives_and_orphan_after() {
        // The live incident's shape (af-lead's case 2): heartbeat <- e2e.sh <- bun <-
        // gate.sh, the gate reparented and marked. Owner up: no member is ORPHAN. Owner
        // retired: the root is ORPHAN, `descendants` spreads the proof down, and retire's
        // `attributed` takes the whole subtree.
        let now = Utc::now();
        let mut gate = reparented(70, now);
        gate.cwd = Some("/repo/main".into());
        gate.args = Some("bash release-gate.sh".into());
        let mut bun = proc(70, 0, "/repo/main", false);
        bun.pgid = Some(70);
        bun.args = Some("bun run e2e".into());
        bun.started = Some(now - chrono::Duration::hours(1));
        let mut e2e = proc(71, 0, "/repo/main", false);
        e2e.pgid = Some(70);
        e2e.args = Some("e2e.sh".into());
        e2e.started = Some(now - chrono::Duration::hours(1));
        let mut beat = proc(72, 0, "/tmp", false);
        beat.pgid = Some(70);
        beat.args = Some("sim-heartbeat".into());
        beat.started = Some(now - chrono::Duration::hours(1));
        let t = Procs(HashMap::from([
            (70, gate),
            (71, bun),
            (72, e2e),
            (73, beat),
        ]));
        let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
        let marks = HashMap::from([(
            70,
            Some(Marks {
                agent: Some("agent:h/s/r-9".into()),
                pane: None,
            }),
        )]);
        // The reparented gate's cwd is the checkout r-9 ran in — the mark then signals
        // its whole leaked subtree.
        let attrib = attrib_of(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![("/repo/main", "agent:h/s/r-9")],
            marks,
        );
        // Owner up: every member attributes to it and nothing is ORPHAN.
        for pid in [70, 71, 72, 73] {
            assert_eq!(
                attrib.owner(&t, pid).as_deref(),
                Some("agent:h/s/r-9"),
                "{pid}"
            );
        }
        let up: HashSet<String> = ["agent:h/s/r-9".to_string()].into_iter().collect();
        let mut proved =
            attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
        // The veto stands over a maximal proof set — no leaf is orphaned on its own.
        for &pid in t.0.keys() {
            proved.entry(pid).or_insert_with(|| "other proof".into());
        }
        spare_live(&mut proved, &t, &attrib, &up);
        assert!(
            proved.is_empty(),
            "a live owner's subtree is never an orphan"
        );
        // Owner retired: the root is proved, the proof descends, retire takes all four.
        let found = attributed_strays(
            &t,
            &before,
            &attrib,
            &HashSet::new(),
            &HashSet::new(),
            now,
            ORPHAN_MIN,
        );
        assert_eq!(
            found,
            HashMap::from([(70, "its agent r-9 gone".to_string())])
        );
        let mut proved = found;
        descendants(&t, &mut proved);
        assert_eq!(proved.len(), 4, "the whole subtree proves with the root");
        let got: HashSet<u32> = attributed(&t, &attrib, "agent:h/s/r-9", &HashSet::new())
            .into_iter()
            .map(|l| l.pid)
            .collect();
        assert_eq!(got, [70, 71, 72, 73].into_iter().collect());
    }

    #[test]
    fn the_invariant_holds_over_generated_forests() {
        // The one rule, generated: ownership inherits down the process tree — broad to
        // SPARE (any mark, record or linked-tree cwd names an owner through any ancestor),
        // narrow to SIGNAL (a fleet-issued mark only: the job env, a group record, or a
        // pane mark whose leaked root sits in a tree the agent ran). ORPHAN names a
        // reparented root whose signal-owner is a known agent not up. Both owners are
        // mirrored below straight from the generated structure, and the flagged set is
        // asserted exactly — in both directions.
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn below(&mut self, n: usize) -> usize {
                (self.next() % n as u64) as usize
            }
        }
        for seed in 1..400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) + 1);
            let now = Utc::now();
            let agents = ["agent:h/s/a", "agent:h/s/b", "agent:h/s/c"];
            // What each agent ran in: its linked tree, and the shared main checkout for
            // the in-place one — the pane mark signals only through these.
            let ran: Vec<(&str, &str)> = vec![
                ("/wt/a", "agent:h/s/a"),
                ("/repo/main", "agent:h/s/a"),
                ("/wt/b", "agent:h/s/b"),
                ("/wt/c", "agent:h/s/c"),
            ];
            let cwds = [
                "/wt/a",
                "/wt/b",
                "/wt/c",
                "/repo/main",
                "/var/lib/daemon",
                "/tmp",
            ];
            let n = 1 + rng.below(30);
            // Forest: pids 10..10+n; each roots at init or hangs under an earlier pid.
            let mut t = Procs::default();
            let mut marks: HashMap<u32, Option<Marks>> = HashMap::new();
            let mut detached: Vec<(u32, &str)> = Vec::new();
            for i in 0..n {
                let pid = 10 + i as u32;
                let ppid = if i == 0 || rng.below(4) == 0 {
                    1
                } else {
                    10 + rng.below(i) as u32
                };
                let mut p = proc(
                    ppid,
                    rng.below(10) as u64,
                    cwds[rng.below(cwds.len())],
                    false,
                );
                if rng.below(8) == 0 {
                    p.cwd = None;
                }
                if rng.below(10) == 0 {
                    p.zombie = true;
                }
                // Fleet's own and the people's sessions show up in the table too.
                match rng.below(12) {
                    0 => p.name = "agent-fleet".into(),
                    1 => p.name = "tmux".into(),
                    2 => p.args = Some("-zsh".into()),
                    _ => {}
                }
                p.started = Some(now - chrono::Duration::minutes(1 + rng.below(400) as i64));
                // One leader per ~7 processes; members share its group id.
                p.pgid = match rng.below(8) {
                    0 => {
                        detached.push((pid, agents[rng.below(agents.len())]));
                        Some(pid)
                    }
                    1 if !detached.is_empty() => Some(detached[rng.below(detached.len())].0),
                    _ => Some(pid),
                };
                match rng.below(5) {
                    0 => {
                        // A fleet job mark — one draw in five names an id the state never
                        // minted: spared from nothing, a proof of nobody.
                        let id = if rng.below(5) == 0 {
                            "agent:h/s/ghost"
                        } else {
                            agents[rng.below(agents.len())]
                        };
                        marks.insert(
                            pid,
                            Some(Marks {
                                agent: Some(id.to_string()),
                                pane: None,
                            }),
                        );
                    }
                    1 => {
                        marks.insert(
                            pid,
                            Some(Marks {
                                agent: None,
                                pane: Some(("s".into(), "w:1".into())),
                            }),
                        );
                    }
                    2 => {
                        marks.insert(pid, Some(Marks::default()));
                    }
                    _ => {}
                }
                t.0.insert(pid, p);
            }
            let trees: Vec<(String, String)> = ["/wt/a", "/wt/b", "/wt/c"]
                .iter()
                .zip(agents.iter())
                .map(|(t, a)| (t.to_string(), a.to_string()))
                .collect();
            let pane_holder = agents[rng.below(agents.len())];
            let mut attrib = attrib_of(
                vec![("s", "w:1", pane_holder)],
                Vec::new(),
                detached.clone(),
                ran.clone(),
                marks.clone(),
            );
            attrib.trees = trees.clone();
            // The state knows the three agents — never a drawn ghost.
            attrib.known = agents.iter().map(|a| a.to_string()).collect();
            let up: HashSet<String> = agents
                .iter()
                .filter(|_| rng.below(3) > 0)
                .map(|a| a.to_string())
                .collect();

            // --- the mirrors: the owners recomputed from the generated inputs ---

            let detached_map: HashMap<u32, String> =
                detached.iter().map(|(g, a)| (*g, a.to_string())).collect();
            // The mark `pid` carries, broad: its job id, else the pane's live holder.
            let mark_at = |at: u32| -> Option<String> {
                let m = marks.get(&at).cloned().flatten()?;
                m.agent.or(m
                    .pane
                    .filter(|p| p == &("s".to_string(), "w:1".to_string()))
                    .map(|_| pane_holder.to_string()))
            };
            let tree_owner = |cwd: Option<&str>| -> Option<String> {
                let c = cwd?;
                trees
                    .iter()
                    .filter(|(t, _)| inside(c, t))
                    .max_by_key(|(t, _)| t.len())
                    .map(|(_, a)| a.clone())
            };
            // Broad: nearest ancestor-or-self with a mark, record or linked-tree cwd;
            // the walk stops at ppid 1.
            let owner_mirror = |pid: u32| -> Option<String> {
                let mut at = pid;
                for _ in 0..512 {
                    let x = t.0.get(&at)?;
                    if let Some(a) = mark_at(at)
                        .or_else(|| x.pgid.and_then(|g| detached_map.get(&g)).cloned())
                        .or_else(|| tree_owner(x.cwd.as_deref()))
                    {
                        return Some(a);
                    }
                    if x.ppid == at || x.ppid <= 1 {
                        return None;
                    }
                    at = x.ppid;
                }
                None
            };
            // The reparented root `at` belongs to, for the pane-mark signal rule.
            let root_of = |mut at: u32| -> Option<u32> {
                for _ in 0..512 {
                    let x = t.0.get(&at)?;
                    if super::reparented(&t, at) || x.ppid == at || x.ppid <= 1 {
                        return Some(at);
                    }
                    at = x.ppid;
                }
                None
            };
            // Narrow: the same walk, but only fleet-issued evidence counts — the job
            // mark (group member, still parented, or the leaked root cwd'd in a tree
            // its agent ran), the pane mark under the same root-cwd rule, or a group
            // record.
            let signal_mirror = |pid: u32| -> Option<String> {
                let root_in_ran = |at: u32, a: &str| {
                    root_of(at)
                        .and_then(|r| t.0.get(&r))
                        .and_then(|r| r.cwd.as_deref())
                        .is_some_and(|c| ran.iter().any(|(t, o)| *o == a && inside(c, t)))
                };
                let mut at = pid;
                for _ in 0..512 {
                    let x = t.0.get(&at)?;
                    let m = marks.get(&at).cloned().flatten();
                    if let Some(id) = m.as_ref().and_then(|m| m.agent.clone())
                        && (x.pgid.is_some_and(|g| detached_map.get(&g) == Some(&id))
                            || !super::reparented(&t, at)
                            || root_in_ran(at, &id))
                    {
                        return Some(id);
                    }
                    if m.as_ref().and_then(|m| m.pane.clone())
                        == Some(("s".to_string(), "w:1".to_string()))
                        && root_in_ran(at, pane_holder)
                    {
                        return Some(pane_holder.to_string());
                    }
                    if let Some(a) = x.pgid.and_then(|g| detached_map.get(&g)) {
                        return Some(a.clone());
                    }
                    if x.ppid == at || x.ppid <= 1 {
                        return None;
                    }
                    at = x.ppid;
                }
                None
            };

            // 1. Both owners equal their mirror — the attribution itself, at every pid.
            for &pid in t.0.keys() {
                assert_eq!(
                    attrib.owner(&t, pid),
                    owner_mirror(pid),
                    "seed {seed}: owner({pid})"
                );
                let (want, got) = (signal_mirror(pid), attrib.signal_owner(&t, pid));
                if want != got {
                    eprintln!("--- seed {seed} pid {pid}: want {want:?} got {got:?}");
                    for (&k, p) in &t.0 {
                        eprintln!(
                            "  {k}: ppid={} pgid={:?} cwd={:?} name={} args={:?} marks={:?}",
                            p.ppid,
                            p.pgid,
                            p.cwd,
                            p.name,
                            p.args,
                            marks.get(&k)
                        );
                    }
                    panic!("seed {seed}: signal_owner({pid})");
                }
            }

            // 2. The flagged set, exactly: reparented ∧ known signal-owner not up ∧
            //    not in or under what the fleet never signals — no zombie. (Every fixture
            //    is idle and old.)
            let fleet = nosignal_pids(&t);
            let before = Procs(t.0.iter().map(|(&k, v)| (k, v.clone())).collect());
            let found =
                attributed_strays(&t, &before, &attrib, &up, &HashSet::new(), now, ORPHAN_MIN);
            let expected: HashMap<u32, String> =
                t.0.iter()
                    .filter(|(pid, p)| {
                        !p.zombie
                            && !t.under_any(**pid, &fleet)
                            && super::reparented(&t, **pid)
                            && signal_mirror(**pid)
                                .is_some_and(|o| attrib.known.contains(&o) && !up.contains(&o))
                    })
                    .map(|(pid, _)| {
                        let o = signal_mirror(*pid).unwrap();
                        (*pid, format!("its agent {} gone", crate::spawn::short(&o)))
                    })
                    .collect();
            assert_eq!(found, expected, "seed {seed}: flagged set");

            // 3. The veto is the host's own production path: nothing broadly owned by a
            //    live agent keeps any proof.
            let mut proved: HashMap<u32, String> =
                t.0.keys().map(|&p| (p, "any proof".into())).collect();
            spare_live(&mut proved, &t, &attrib, &up);
            for &pid in proved.keys() {
                let owned = attrib.owner(&t, pid);
                assert!(
                    owned.as_deref().is_none_or(|a| !up.contains(a)),
                    "seed {seed}: veto kept {pid} though {owned:?} is live"
                );
            }

            // 4. A retired owner's signal-attributed reparented subtrees are taken
            //    whole; nobody else's is.
            for a in agents.iter().copied() {
                let got: HashSet<u32> = attributed(&t, &attrib, a, &HashSet::new())
                    .into_iter()
                    .map(|l| l.pid)
                    .collect();
                let expected: HashSet<u32> =
                    t.0.iter()
                        .filter(|(pid, p)| {
                            if p.zombie || t.under_any(**pid, &fleet) || p.service.is_some() {
                                return false;
                            }
                            if signal_mirror(**pid).as_deref() != Some(a) {
                                return false;
                            }
                            let mut at = **pid;
                            loop {
                                let Some(x) = t.0.get(&at) else { break false };
                                if super::reparented(&t, at) {
                                    break signal_mirror(at).as_deref() == Some(a);
                                }
                                if x.ppid == at || x.ppid <= 1 {
                                    break false;
                                }
                                at = x.ppid;
                            }
                        })
                        .map(|(pid, _)| *pid)
                        .collect();
                assert_eq!(got, expected, "seed {seed}: retire set for {a}");
            }
        }
    }

    /// A real `run --detach`-style group: TERM takes it while the leader is the recorded
    /// process; a group whose leader is gone is never signalled — its pgid may be a
    /// stranger's.
    #[cfg(unix)]
    #[tokio::test]
    async fn stop_group_signals_only_while_the_recorded_leader_stands() {
        use std::os::unix::process::CommandExt;
        let mut c = std::process::Command::new("sleep");
        c.arg("30")
            .process_group(0)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let mut child = c.spawn().unwrap();
        let pid = child.id();
        let started =
            tokio::task::spawn_blocking(move || Procs::read().0.get(&pid).and_then(|p| p.started))
                .await
                .unwrap()
                .unwrap();
        let line = stop_group(pid, started, std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(line, format!("stopped group {pid} TERM"));
        let _ = child.wait();
        // The leader now gone, a second call signals nothing.
        let err = stop_group(pid, started, std::time::Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(err.contains("leader is gone"), "{err}");
    }

    /// A protected member vetoes the indivisible group signal before anything is sent.
    #[cfg(unix)]
    #[tokio::test]
    async fn stop_group_guarded_refuses_a_protected_member() {
        use std::os::unix::process::CommandExt;
        let mut c = std::process::Command::new("sleep");
        c.arg("30")
            .process_group(0)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let mut child = c.spawn().unwrap();
        let pid = child.id();
        let started = Procs::read().0.get(&pid).and_then(|p| p.started).unwrap();
        let protect = |_: &Procs, p: u32| p == pid;
        let err = stop_group_guarded(pid, started, std::time::Duration::from_secs(1), &protect)
            .await
            .unwrap_err();
        assert!(err.contains("covered by a keep"), "{err}");
        assert!(alive(pid), "the protected group was not signalled");
        let line = stop_group(pid, started, std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(line, format!("stopped group {pid} TERM"));
        let _ = child.wait();
    }

    /// A member that ignores TERM keeps its group — and the group id — alive: the KILL
    /// still lands, pinned by the members the TERM saw, never by a leader already gone.
    #[cfg(unix)]
    #[tokio::test]
    async fn stop_group_kills_a_term_ignoring_member_after_the_leader_falls() {
        use std::os::unix::process::CommandExt;
        let dir = tempfile::tempdir().unwrap();
        let member_file = dir.path().join("member");
        let script = format!(
            "(trap '' TERM; exec sleep 30) & echo $! > {}; exec sleep 30",
            member_file.display()
        );
        let mut c = std::process::Command::new("sh");
        c.args(["-c", &script])
            .process_group(0)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let mut child = c.spawn().unwrap();
        let pid = child.id();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let member: u32 = std::fs::read_to_string(&member_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let started =
            tokio::task::spawn_blocking(move || Procs::read().0.get(&pid).and_then(|p| p.started))
                .await
                .unwrap()
                .unwrap();
        let line = stop_group(pid, started, std::time::Duration::from_millis(800))
            .await
            .unwrap();
        assert_eq!(line, format!("stopped group {pid} KILL"), "{line}");
        let _ = child.wait();
        // The member is init's to reap now: dead is what matters, zombie or gone.
        for _ in 0..20 {
            if Procs::read().0.get(&member).is_none_or(|p| p.zombie) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("member {member} ignored TERM and survived the group's KILL");
    }

    #[test]
    fn fleet_marked_reads_the_pointer_then_the_gone_trees_admin_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let gd = repo.join(".git/worktrees/wt");
        std::fs::create_dir_all(&gd).unwrap();
        let wt = tmp.path().join("wt");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(wt.join(".git"), format!("gitdir: {}", gd.display())).unwrap();
        let (w, r) = (
            wt.to_str().unwrap().to_string(),
            repo.to_str().unwrap().to_string(),
        );
        assert!(!fleet_marked(&w, Some(&r)), "no marker yet");
        std::fs::write(gd.join(SPAWN_MARK), "agent-x").unwrap();
        assert!(fleet_marked(&w, Some(&r)), "the pointer finds the marker");
        std::fs::remove_dir_all(&wt).unwrap();
        assert!(
            !fleet_marked(&w, Some(&r)),
            "a marker alone proves nothing: the admin dir must name the tree back"
        );
        std::fs::write(
            gd.join("gitdir"),
            format!("{}\n", wt.join(".git").display()),
        )
        .unwrap();
        assert!(
            fleet_marked(&w, Some(&r)),
            "rm -rf of the tree leaves the marker in the admin dir"
        );
        assert!(
            !fleet_marked(&w, None),
            "without the repo there is nothing to guess from"
        );
    }

    #[tokio::test]
    async fn stop_identified_terms_the_process_it_proved() {
        // Double-forked, as a real leaked process is: the test itself is inside the fleet's
        // tree, and a direct child must never pass the fleet-owned guard.
        let out = std::process::Command::new("sh")
            .args(["-c", "nohup sleep 30 >/dev/null 2>&1 & echo $!"])
            .output()
            .unwrap();
        assert!(out.status.success());
        let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let procs = Procs::read();
        let started = procs.0.get(&pid).and_then(|p| p.started);
        let got = stop_identified(
            &[Leftover {
                pid,
                started,
                command: "sleep 30".into(),
            }],
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(got.contains(&format!("{pid} TERM")), "{got}");
        assert!(!alive(pid), "sleep was stopped before its thirty seconds");
    }

    #[tokio::test]
    async fn stop_identified_guarded_refuses_a_protected_target() {
        let out = std::process::Command::new("sh")
            .args(["-c", "nohup sleep 30 >/dev/null 2>&1 & echo $!"])
            .output()
            .unwrap();
        assert!(out.status.success());
        let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let started = Procs::read().0.get(&pid).and_then(|p| p.started);
        let protect = |_: &Procs, p: u32| p == pid;
        let err = stop_identified_guarded(
            &[Leftover {
                pid,
                started,
                command: "sleep".into(),
            }],
            std::time::Duration::from_secs(1),
            &protect,
        )
        .await
        .unwrap_err();
        assert!(err.contains("covered by a keep"), "{err}");
        assert!(alive(pid), "the protected target was not signalled");
        let _ = stop_identified(
            &[Leftover {
                pid,
                started,
                command: "sleep".into(),
            }],
            std::time::Duration::from_secs(2),
        )
        .await;
    }

    #[tokio::test]
    async fn stop_identified_guarded_never_signals_a_protected_group_child() {
        let dir = tempfile::tempdir().unwrap();
        let child_file = dir.path().join("child");
        let script = format!(
            "nohup sh -c 'sleep 30 & echo $! > {}; exec sleep 30' >/dev/null 2>&1 & echo $!",
            child_file.display()
        );
        let out = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(out.status.success());
        let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        let mut child = 0;
        for _ in 0..20 {
            if let Ok(n) = std::fs::read_to_string(&child_file) {
                child = n.trim().parse().unwrap();
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_ne!(child, 0, "the group member announced itself");
        let procs = Procs::read();
        let started = procs.0.get(&pid).and_then(|p| p.started);
        let protect = |_: &Procs, p: u32| p == child;
        let line = stop_identified_guarded(
            &[Leftover {
                pid,
                started,
                command: "sh".into(),
            }],
            std::time::Duration::from_secs(2),
            &protect,
        )
        .await
        .unwrap();
        let child_alive = alive(child);
        // Clean the protected child up after observing the guard, whatever the assertions say.
        let procs = Procs::read();
        let child_started = procs.0.get(&child).and_then(|p| p.started);
        let _ = stop_identified(
            &[Leftover {
                pid: child,
                started: child_started,
                command: "sleep".into(),
            }],
            std::time::Duration::from_secs(2),
        )
        .await;
        assert!(line.contains(&format!("{pid} TERM")), "{line}");
        assert!(!alive(pid));
        assert!(
            child_alive,
            "a protected descendant inside the proved group is never signalled"
        );
    }

    #[tokio::test]
    async fn stop_identified_sweeps_a_child_inside_the_proved_group() {
        let dir = tempfile::tempdir().unwrap();
        let child_file = dir.path().join("child");
        let script = format!(
            "nohup sh -c 'sleep 30 & echo $! > {}; exec sleep 30' >/dev/null 2>&1 & echo $!",
            child_file.display()
        );
        let out = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(out.status.success());
        let pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        let mut child = 0;
        for _ in 0..20 {
            if let Ok(n) = std::fs::read_to_string(&child_file) {
                child = n.trim().parse().unwrap();
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_ne!(child, 0, "the group member announced itself");
        let procs = Procs::read();
        let started = procs.0.get(&pid).and_then(|p| p.started);
        stop_identified(
            &[Leftover {
                pid,
                started,
                command: "sh".into(),
            }],
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(!alive(pid));
        assert!(
            !alive(child),
            "a fork inside the proved process group is the same leak"
        );
    }

    #[test]
    fn a_service_units_cgroup_leaf_is_kept_and_a_scope_is_not() {
        // A systemd --user unit under the manager's app.slice, and a system unit.
        assert_eq!(
            service_unit("0::/user.slice/user-1000.slice/user@1000.service/app.slice/x.service"),
            Some("x.service".to_string())
        );
        assert_eq!(
            service_unit("0::/system.slice/sshd.service"),
            Some("sshd.service".to_string())
        );
        // A login session, and a tmux/herdr pane: scopes, never a service.
        assert_eq!(
            service_unit("0::/user.slice/user-1000.slice/session-3.scope"),
            None
        );
        assert_eq!(
            service_unit(
                "0::/user.slice/user-1000.slice/user@1000.service/session.slice/herdr-fleet.scope"
            ),
            None
        );
        assert_eq!(
            service_unit(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/run-u42.scope"
            ),
            None
        );
        // A slice leaf, init.scope and the root are no service either.
        assert_eq!(service_unit("0::/user.slice/user-1000.slice"), None);
        assert_eq!(service_unit("0::/init.scope"), None);
        assert_eq!(service_unit("0::/"), None);
        // cgroup v1: the `name=systemd` hierarchy carries the unit; the others don't.
        assert_eq!(
            service_unit(
                "11:pids:/user.slice\n2:cpu:/\n1:name=systemd:/user.slice/user-1000.slice/user@1000.service/app.slice/x.service"
            ),
            Some("x.service".to_string())
        );
        assert_eq!(service_unit("11:pids:/user.slice/session-3.scope"), None);
    }

    #[test]
    fn a_launchd_jobs_list_row_names_its_pid() {
        let list = "PID\tStatus\tLabel\n\
                    123\t0\tcom.example.srv\n\
                    -\t0\tcom.example.off\n\
                    200\t-7\tcom.example.other\n\
                    300\t0\tapplication.com.example.gui\n\
                    400\t0\tagent-fleet.host\n";
        let u = launchd_units(list);
        assert_eq!(u[&123], "com.example.srv");
        assert_eq!(u[&200], "com.example.other");
        assert_eq!(
            u.len(),
            2,
            "no row for the header, a job not running, a GUI app or the fleet's own jobs"
        );
    }

    #[test]
    fn the_scanners_own_unit_never_marks_a_process_service_owned() {
        // Whatever unit `agent-fleet` itself runs in — the host's service — never
        // exempts: a ready-script leftover reparented into it must stay provable.
        let own = Some("agent-fleet.service");
        assert_eq!(
            unless_own(service_unit("0::/system.slice/x.service"), own),
            Some("x.service".to_string())
        );
        assert_eq!(
            unless_own(service_unit("0::/system.slice/agent-fleet.service"), own),
            None
        );
    }

    #[test]
    fn spare_services_spares_only_proved_service_pids() {
        let srv = |ppid: u32, unit: Option<&str>| {
            let mut p = proc(ppid, 0, "/w/dv-9", false);
            p.service = unit.map(str::to_string);
            p
        };
        // 10: a proved service unit's process; 11: a proved pid whose own leaf is a
        // scope under that service — no service ownership; 12: an ordinary orphan;
        // 13: a service pid nothing proved.
        let t = Procs(HashMap::from([
            (10, srv(1, Some("x.service"))),
            (11, srv(10, None)),
            (12, srv(1, None)),
            (13, srv(1, Some("y.service"))),
        ]));
        let mut proved = HashMap::from([
            (10, "worktree retired".to_string()),
            (11, "worktree retired".to_string()),
            (12, "worktree retired".to_string()),
        ]);
        let serviced = spare_services(&t, &mut proved);
        assert_eq!(
            serviced,
            HashMap::from([(10, "x.service".to_string())]),
            "only what it spared is reported"
        );
        let mut left: Vec<u32> = proved.keys().copied().collect();
        left.sort_unstable();
        assert_eq!(
            left,
            [11, 12],
            "a scope-leaf child of a .service stays provable"
        );
    }

    #[test]
    fn a_service_process_is_not_its_worktrees_process() {
        let mut srv = proc(0, 0, "/w/gone/x", true);
        srv.service = Some("files.service".into());
        let procs = Procs(HashMap::from([
            (5, proc(0, 0, "/w/gone/y", true)),
            (6, srv),
        ]));
        let wts = vec![("/w/a".to_string(), true)]; // makes /w a worktree home
        let g = by_worktree(&procs, &HashSet::new(), &wts, |_| Some(false));
        assert_eq!(
            g["/w/gone"].pids,
            vec![5],
            "the service manager's own is out"
        );
        assert!(g["/w/gone"].orphaned);
    }

    #[test]
    fn a_service_process_in_a_retiring_tree_is_foreign() {
        let at = |ppid: u32, name: &str, unit: Option<&str>| {
            let mut p = proc(ppid, 0, "/w/dv-9/srv", false);
            p.name = name.into();
            p.service = unit.map(str::to_string);
            p
        };
        let t = Procs(HashMap::from([
            (10, at(1, "node", Some("srv.service"))),
            (11, at(10, "sh", Some("srv.service"))),
        ]));
        let (own, foreign) = occupants(&t, "/w/dv-9", &HashSet::new());
        assert!(
            own.is_empty(),
            "a service manager's own is never a leftover"
        );
        assert_eq!(foreign, vec!["node", "sh"]);
    }

    #[test]
    fn bytes_names_each_unit() {
        assert_eq!(bytes(120), "120 B");
        assert_eq!(bytes(8_400), "8.4 KB");
        assert_eq!(bytes(412_000_000), "412.0 MB");
        assert_eq!(bytes(3_650_000_000), "3.6 GB");
    }

    #[test]
    fn dir_bytes_counts_what_du_counts() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("f"), [0u8; 4096]).unwrap();
        let n = dir_bytes(dir.path()).unwrap();
        assert!(n >= 4096, "{n}");
        assert!(dir_bytes(&dir.path().join("none")).is_none());
    }

    #[test]
    fn uid_owned_counts_only_same_uid_procs_as_unseen() {
        let body = "Name:\tssh-agent\nUid:\t1000\t1000\t1000\t1000\n";
        // Ours and unreadable: lands in `unseen`, keeps the tree (#438).
        assert!(uid_owned(body, "1000"));
        // A hardened daemon of another uid is ignored, as the orphan `judge` does.
        assert!(!uid_owned("Uid:\t0\t0\t0\t0\n", "1000"));
        // A setuid binary's effective owner counts, not ours.
        assert!(!uid_owned("Uid:\t1000\t0\t0\t0\n", "1000"));
        // No `Uid:` line at all fails closed as ours.
        assert!(uid_owned("Name:\todd\n", "1000"));
    }
}
