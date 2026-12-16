//! Fleet host for one machine and OpenCode server: presence, health, replica and mail.

use crate::presence::older;
use crate::tell::{Delivery, Key, Mail, Move, next_delivery};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Notify;

use crate::client::{Client, Refused, Sent};
use crate::event::*;
use crate::pane::{Local, PaneMove, PaneStore, PaneWrite};
use crate::scan;
use crate::state::State;
use crate::store::{Standing, Store, UnknownCursor};

/// Whether `w`, canonicalized, is canonical tree `real_t` or inside it. Removing the tree removes either.
fn inside_tree(w: &str, real_t: &str) -> bool {
    Path::new(&scan::real(w)).starts_with(Path::new(real_t))
}

/// The spawns with no result yet that claim tree `t` on this host: by their request's
/// worktree — inside `t` counts, since removing the outer tree removes it too — or as the
/// `marked` agent. Returns `(spawn id, agent)`.
fn claims_on(state: &State, host: &str, t: &str, marked: Option<&str>) -> Vec<(String, String)> {
    let real_t = scan::real(t);
    state
        .spawns
        .iter()
        .filter(|(_, s)| s.result().is_none() && s.request.host == host)
        .filter(|(_, s)| {
            s.request
                .worktree
                .as_deref()
                .is_some_and(|w| inside_tree(w, &real_t))
                || marked == Some(s.request.agent.as_str())
        })
        .map(|(id, s)| (id.clone(), s.request.agent.clone()))
        .collect()
}

/// The spawns whose claim on tree `t` is stale: `claims_on` whose agent is dead for `after`.
/// None while a retire other than attempt `mine` owns the tree: its table state, not this
/// writer, decides (#505). The retire that wrote `mine` resolves them after its claim.
fn stale_claims(
    state: &State,
    host: &str,
    t: &str,
    marked: Option<&str>,
    after: Duration,
    now: DateTime<Utc>,
    mine: Option<DateTime<Utc>>,
) -> Vec<(String, String)> {
    if state
        .retiring
        .get(&crate::state::worktree_key(host, t))
        .is_some_and(|r| Some(r.at) != mine)
    {
        return Vec::new();
    }
    claims_on(state, host, t, marked)
        .into_iter()
        .filter(|(_, agent)| crate::sweep::dead_for(state, agent, now).is_some_and(|d| d >= after))
        .collect()
}

/// How long a retire this host started may stay unended before a pass writes its end for it.
// ponytail: keyed by host name, so a second host process on the machine may end a retire that
// runs longer than this; store the session on the claim if one tree's retire ever nears it.
const RETIRE_STUCK: chrono::Duration = chrono::Duration::minutes(10);

/// The retires `host` started that no running task owns any more: a restart cut them off, or
/// their end was never written. Each is `(path, attempt)`; its end is `done: false`, so the
/// tree is never left owned by a retire nothing runs (#505).
fn orphaned_retires(
    state: &State,
    host: &str,
    live: &HashSet<(String, DateTime<Utc>)>,
    now: DateTime<Utc>,
) -> Vec<(String, DateTime<Utc>)> {
    let prefix = format!("{host}:");
    state
        .retiring
        .iter()
        .filter(|(k, r)| {
            r.by == host && now - r.at >= RETIRE_STUCK && !live.contains(&((*k).clone(), r.at))
        })
        .filter_map(|(k, r)| k.strip_prefix(&prefix).map(|p| (p.to_string(), r.at)))
        .collect()
}

/// Whether something came alive on tree `t` since a retire judged it dead: an owner (`os`, or
/// the `marked` agent) is up, or a spawn naming `t` has its agent up, claims it or boots in it
/// (`live_claim`). The tree is not judged again: a clock a stale-claim resolution restarted, or
/// an extra dead by decree (`reap_extras`), is not refused (#505 review D).
fn came_alive(
    state: &State,
    host: &str,
    t: &str,
    os: &[String],
    marked: Option<&str>,
    now: DateTime<Utc>,
) -> bool {
    let up = |a: &str| state.agents.contains_key(a);
    let real_t = scan::real(t);
    os.iter().map(String::as_str).chain(marked).any(up)
        || state
            .spawns
            .values()
            .filter(|s| s.request.host == host)
            .filter(|s| {
                [
                    s.request.worktree.as_deref(),
                    s.result().and_then(|r| r.worktree.as_deref()),
                ]
                .into_iter()
                .flatten()
                .any(|w| inside_tree(w, &real_t))
            })
            .any(|s| up(&s.request.agent) || live_claim(state, &s.request.agent, now))
}

/// A retire this process runs, keyed by its tree and attempt (`retiring_live`): the entry goes
/// when this is dropped, on every return and on a panic, and never takes another attempt's
/// (#505 review E).
pub(crate) struct LiveRetire<'a> {
    set: &'a Mutex<HashSet<(String, DateTime<Utc>)>>,
    key: (String, DateTime<Utc>),
}

impl<'a> LiveRetire<'a> {
    fn new(
        set: &'a Mutex<HashSet<(String, DateTime<Utc>)>>,
        key: String,
        at: DateTime<Utc>,
    ) -> Self {
        set.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((key.clone(), at));
        Self {
            set,
            key: (key, at),
        }
    }
}

impl Drop for LiveRetire<'_> {
    fn drop(&mut self) {
        // A poisoned lock still holds the set: the entry goes either way.
        let mut set = self.set.lock().unwrap_or_else(|p| p.into_inner());
        set.remove(&self.key);
    }
}

fn agent_state(v: &Value) -> AgentState {
    serde_json::from_value(v.clone()).unwrap_or(AgentState::Unknown)
}

// ---------- the host agent ----------

pub struct Config {
    pub host: String,
    pub session: String,
    /// OpenCode V2 client shared with session lifecycle operations.
    pub oc: crate::opencode::Oc,
    pub replica: PathBuf,
    pub data_dir: PathBuf,
    /// Repositories whose worktrees to watch besides the ones agents work in.
    pub repos: Vec<String>,
    /// `owner/repo` → the local checkout a `spawn.requested` is executed against, from the
    /// `--repo` flags; `checkouts_now` adds the repos connected with `agent-fleet repo add`.
    pub checkouts: BTreeMap<String, PathBuf>,
    /// The machine's config dir (`spawn::machine_dir`): its fleet.toml, brief and `[repos]`.
    pub config_dir: Option<PathBuf>,
    /// Lock directories to report as resources: (name, directory).
    pub locks: Vec<(String, PathBuf)>,
    /// Minutes an agent may idle/block after working before its lead is told it's stalled.
    pub stall_min: u64,
    /// Minutes an agent's BLOCKED/QUESTION may go unanswered while it idles before the lead is re-rung.
    pub waiting_min: u64,
    /// `host --stuck-act`: let the host act on a stuck cause itself — keystrokes and
    /// handoffs. Off (the default) it only classifies, records `agent.stuck`, and tells.
    pub stuck_act: bool,
}

impl Config {
    /// The checkouts this host serves now: the machine's `[repos]`, re-read at each call so a
    /// repo connected after the host started is served without a restart, under the `--repo`
    /// flags, which win on a conflict.
    pub fn checkouts_now(&self) -> Result<BTreeMap<String, PathBuf>> {
        let mut all = match &self.config_dir {
            Some(d) => crate::setup::registered(d)?,
            None => BTreeMap::new(),
        };
        all.extend(self.checkouts.clone());
        Ok(all)
    }

    /// The `ios` check preset is on: a repo this host serves turns it on (`spawn::ios_on`).
    /// Re-read at each call, like the checkouts.
    pub fn ios(&self) -> bool {
        self.checkouts_now()
            .is_ok_and(|c| crate::spawn::ios_on(&c, self.config_dir.as_deref()))
    }
}

/// One consistent read of the replica: `state` is the fold of the whole log, both frozen at
/// the same instant. The per-tick loops share snapshots through `Host::view` instead of each
/// re-reading and re-folding the whole log.
#[derive(Clone, Default)]
pub(crate) struct View {
    /// The share of the log the loops' dedupe scans read (`dedupe_worthy`'s kinds), in
    /// arrival order, capped at `VIEW_EVENTS_MAX`. The whole log is in the replica; holding
    /// all of it here is what grew the host without bound (#228).
    pub(crate) events: Vec<Event>,
    pub(crate) state: State,
}

/// The most events `View.events` holds. Its scans dedupe over an episode, a report's life or
/// `orphanpr::RETELL` and this fleet's mail is hundreds of events a day, so the tail still
/// reaches weeks back — while a hard cap is what bounds the host's RSS (#228).
const VIEW_EVENTS_MAX: usize = if cfg!(test) { 64 } else { 32_768 };

/// What the dedupe scans keep from the log (`View.events`): `msg.sent` and `msg.delivered`
/// (`unsent`, `stuck`'s escalation index), `agent.renamed` (`adopt::serve`), `agent.up` /
/// `agent.state` sightings of `working` (`reached_working`), `agent.signal` `prompt`
/// (`Host::took_turn`) and `turn_end` (`stuck::account_resumes`). The rest — health, usage,
/// other signals — is the bulk of the log and none of the scans'.
fn dedupe_worthy(e: &Event) -> bool {
    match &e.body {
        Body::Known(Known::MsgSent(_) | Known::MsgDelivered(_) | Known::AgentRenamed(_)) => true,
        Body::Known(Known::AgentState(d)) => d.state == AgentState::Working,
        Body::Known(Known::AgentUp(u)) => u.state == AgentState::Working,
        Body::Known(Known::AgentSeen(u)) => u.state == AgentState::Working,
        // A program's own `prompt` proves a ring started its turn (#349).
        Body::Known(Known::AgentSignal(d)) => matches!(d.signal.as_str(), "prompt" | "turn_end"),
        _ => false,
    }
}

pub(crate) struct Host {
    pub(crate) cfg: Config,
    pub(crate) client: Client,
    pub(crate) replica: Mutex<Store>,
    /// `view()`'s latest snapshot; swapped only when the log grew.
    view: Mutex<Arc<View>>,
    /// The retires this process runs now, by `<host>:<path>` and attempt: one not here is
    /// nobody's (`LiveRetire`).
    retiring_live: Mutex<HashSet<(String, DateTime<Utc>)>>,
    /// Local session generations. `PaneStore` hands out one ordered write permit at a time:
    /// a report is applied whole before the next one moves a pane (#535).
    panes: PaneStore,
    next_epoch: AtomicU64,
    /// Sequences inventory reports. Every row of one inventory carries its sequence; a detection
    /// applied after it carries a newer one, so the older list cannot remove it.
    next_report: AtomicU64,
    connection: AtomicU64,
    environments: Mutex<HashMap<String, (String, crate::opencode::SessionInfo)>>,
    /// Agents that left their pane since the delivery loop's last pass.
    incarnations: Mutex<Incarnations>,
    /// Reads a filesystem's free space (#577): `real_fs`; a test's never short.
    pub(crate) fs: crate::sweep::FsReader,
    /// Wakes the delivery loop.
    pub(crate) wake: Notify,
    /// A created session may not have started its brief when SSE first reports it.
    pub(crate) presence_wake: Notify,
    started: Instant,
    n: Counters,
    /// The run mode (serving, draining for a replaced binary, exiting) with the work in flight
    /// behind its one lock, so a mode change and a guard's registration cannot slip apart.
    run: Mutex<crate::run_mode::Run>,
}

/// Held while the host does work a restart would cut short.
pub(crate) struct Busy<'a> {
    run: &'a Mutex<crate::run_mode::Run>,
    id: u64,
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.run.lock().unwrap().unguard(self.id);
    }
}

/// Since start; reported in `host.health`.
#[derive(Default)]
struct Counters {
    rings: AtomicU64,
    ring_failures: AtomicU64,
    opencode_errors: AtomicU64,
    write_failures: AtomicU64,
    spooled: AtomicU64,
}

fn bump(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

/// How often the host reads the locks it watches.
const LOCKS_EVERY: Duration = Duration::from_secs(5);

/// How often the host samples agents' processes and the worktrees.
const SCAN_EVERY: Duration = Duration::from_secs(300);

/// A failed ring is retried at most this often.
const RETRY_AFTER: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 60 });
/// How often the host reads each agent program's usage quota.
const QUOTA_EVERY: Duration = Duration::from_secs(60);

/// The expensive disk-use breakdown (`dust`, never du) is refreshed at most this often.
const DUST_EVERY: Duration = Duration::from_secs(30 * 60);

/// One whole breakdown's budget (#248): roots it has not reached when this runs out keep the
/// size they last measured, and are tried first next time.
const DUST_TIMEOUT: Duration = Duration::from_secs(10);

/// `devin auth status` refreshes devin's cached quota; run at most this often.
const DEVIN_STATUS_EVERY: Duration = Duration::from_secs(15 * 60);

/// agy's `/usage` probe starts a CLI process; five minutes is fresh enough for the ten-minute
/// spawn gate without multiplying its logs or process churn. The probe's own log goes to the
/// null device, so it does not write one `cli-*.log` per read.
const AGY_PROBE_EVERY: Duration = Duration::from_secs(5 * 60);
#[cfg(not(windows))]
const NULL_DEVICE: &str = "/dev/null";
#[cfg(windows)]
const NULL_DEVICE: &str = "NUL";

fn backoff(d: Duration) -> Duration {
    (d * 2).min(Duration::from_secs(60))
}

/// What the quota sampler remembers between reads.
#[derive(Default)]
struct Quotas {
    /// The last published read per program, for change detection (`read_at` aside).
    published: HashMap<String, AgentQuota>,
    /// Sources already reported missing this run.
    missing: HashSet<String>,
    /// When `devin auth status` last ran.
    devin_status: Option<Instant>,
    /// The asynchronous `agy /usage` probe; joining it never blocks the scan loop.
    agy_probe: Option<tokio::task::JoinHandle<Option<AgentQuota>>>,
    /// When the last agy probe started.
    agy_probe_started: Option<Instant>,
}

/// `name` is a runnable file on PATH.
fn on_path(name: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(name).is_file()))
}

/// The build and download caches every toolchain fills, relative to home (#248). With registered
/// worktrees and `IOS_CACHE_ROOTS` these are everything the breakdown measures: no other path
/// in home is ever opened, so no TCC folder or network volume can make macOS ask the user for
/// access.
const CACHE_ROOTS: [&str; 5] = [
    ".cache",
    ".npm",
    ".bun/install/cache",
    ".cargo/registry",
    "Library/Caches/agent-fleet",
];

/// The caches the `ios` check preset adds (`[checks] ios = true`, #255): Xcode's builds and
/// simulators, Maestro, Playwright's browsers and agents' headless Chrome profiles.
const IOS_CACHE_ROOTS: [&str; 5] = [
    ".maestro",
    "Library/Caches/ms-playwright",
    "Library/Developer/Xcode/DerivedData",
    "Library/Developer/CoreSimulator/Devices",
    "Library/Application Support/Google/Chrome-headless",
];

/// Refuse symlinks in every component, not just the final directory.
fn plain_directory(path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let mut part = PathBuf::new();
    for c in path.components() {
        if matches!(c, std::path::Component::ParentDir) {
            return false;
        }
        part.push(c.as_os_str());
        if !std::fs::symlink_metadata(&part).is_ok_and(|m| m.is_dir()) {
            return false;
        }
    }
    true
}

fn path_without_symlinks(path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let mut part = PathBuf::new();
    let mut missing = false;
    for c in path.components() {
        if matches!(c, std::path::Component::ParentDir) {
            return false;
        }
        part.push(c.as_os_str());
        if missing {
            continue;
        }
        match std::fs::symlink_metadata(&part) {
            Ok(m) if m.file_type().is_symlink() => return false,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(_) => return false,
        }
    }
    true
}

/// A missing .worktree is still a protected future root; an unreadable checkout or a
/// symlinked root makes the whole sweep unsafe rather than silently removing protection.
fn registered_worktree_roots(checkouts: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut roots = Vec::new();
    for checkout in checkouts {
        if !plain_directory(checkout) {
            bail!(
                "registered checkout {} is unavailable or contains a symlink",
                checkout.display()
            );
        }
        let root = checkout.join(".worktree");
        match std::fs::symlink_metadata(&root) {
            Ok(m) if m.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => bail!("{} is not a real directory", root.display()),
            Err(e) => return Err(e).with_context(|| format!("read {}", root.display())),
        }
        roots.push(root);
    }
    roots.sort();
    roots.dedup();
    Ok(roots)
}

/// What one breakdown measures: each registered checkout's `.worktree` and
/// `.claude/worktrees` (Claude Code's subagent worktrees), and the
/// `CACHE_ROOTS` present under `home`, with `IOS_CACHE_ROOTS` when `ios`. A symlink is never a
/// root (dust follows one handed to it), and nothing on a mount home is not on is (#240).
fn disk_roots(
    home: &Path,
    checkouts: &[PathBuf],
    mounts: &HashSet<PathBuf>,
    ios: bool,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let real_dir = |p: &Path| !foreign(p, home, mounts) && plain_directory(p);
    let mut trees: Vec<PathBuf> = checkouts
        .iter()
        .flat_map(|c| [c.join(".worktree"), c.join(".claude").join("worktrees")])
        .filter(|p| real_dir(p))
        .collect();
    trees.sort();
    trees.dedup();
    let ios_roots: &[&str] = if ios { &IOS_CACHE_ROOTS } else { &[] };
    let mut caches: Vec<PathBuf> = CACHE_ROOTS
        .iter()
        .chain(ios_roots)
        .map(|c| home.join(c))
        .filter(|p| real_dir(p))
        .collect();
    caches.sort();
    (trees, caches)
}

/// `p` sits on a mount that `home` is not on: a network volume such as ~/OrbStack's NFS, or
/// any other disk. Decided from the mount table alone — a `stat` of the mount would itself be
/// the access macOS asks the user about (#240).
fn foreign(p: &Path, home: &Path, mounts: &HashSet<PathBuf>) -> bool {
    mounts
        .iter()
        .any(|m| p.starts_with(m) && !home.starts_with(m))
}

/// Every mount point on this machine. Read from the table the kernel keeps
/// (`getmntinfo(MNT_NOWAIT)` asks no filesystem anything); empty if it cannot be read.
fn mount_points() -> HashSet<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::OsStrExt;
        let mut buf: *mut libc::statfs = std::ptr::null_mut();
        // SAFETY: on success `buf` points at `n` statfs records in libc's own buffer, valid
        // until the next getmntinfo call; they are copied out before this returns.
        let n = unsafe { libc::getmntinfo(&mut buf, libc::MNT_NOWAIT) };
        if n <= 0 || buf.is_null() {
            return HashSet::new();
        }
        let all = unsafe { std::slice::from_raw_parts(buf, n as usize) };
        all.iter()
            .map(|m| {
                // SAFETY: f_mntonname is a NUL-terminated C string the kernel filled.
                let c = unsafe { std::ffi::CStr::from_ptr(m.f_mntonname.as_ptr()) };
                PathBuf::from(std::ffi::OsStr::from_bytes(c.to_bytes()))
            })
            .collect()
    }
    #[cfg(not(target_os = "macos"))]
    {
        std::fs::read_to_string("/proc/self/mounts")
            .map(|s| parse_mounts(&s))
            .unwrap_or_default()
    }
}

/// The mount points in a `/proc/self/mounts` table; `\040`-style octal escapes decoded.
#[cfg_attr(target_os = "macos", allow(dead_code))]
fn parse_mounts(table: &str) -> HashSet<PathBuf> {
    table
        .lines()
        .filter_map(|l| l.split_whitespace().nth(1))
        .filter(|p| *p != "/")
        .map(|p| {
            let b = p.as_bytes();
            let mut out = Vec::with_capacity(b.len());
            let mut i = 0;
            while i < b.len() {
                let oct = b
                    .get(i + 1..i + 4)
                    .filter(|o| o.iter().all(|c| (b'0'..=b'7').contains(c)));
                match oct {
                    Some(o) if b[i] == b'\\' => {
                        out.push(
                            o.iter()
                                .fold(0u8, |a, c| a.wrapping_mul(8).wrapping_add(c - b'0')),
                        );
                        i += 4;
                    }
                    _ => {
                        out.push(b[i]);
                        i += 1;
                    }
                }
            }
            PathBuf::from(String::from_utf8_lossy(&out).into_owned())
        })
        .collect()
}

/// The `dust` argv for one scan: a JSON byte report of each root at `depth`, capped at `lines`
/// entries. No path ever appears in a filter — only `disk_roots`' do.
/// Roots go as `OsString`s: a non-UTF-8 name survives to dust unmangled.
fn dust_args(roots: &[PathBuf], lines: usize, depth: usize) -> Vec<std::ffi::OsString> {
    // `-x`: a mount nested deeper inside a root is never descended (#240).
    let mut args: Vec<std::ffi::OsString> = ["-j", "-x", "-o", "b", "-P", "-d"]
        .map(std::ffi::OsString::from)
        .into();
    args.push(depth.to_string().into());
    args.push("-n".into());
    args.push(lines.to_string().into());
    args.extend(roots.iter().map(|r| r.as_os_str().to_os_string()));
    args
}

/// One `dust` run's stdout, niced and bounded at `limit`; `None` when it cannot run or fails.
async fn dust_output(
    roots: &[PathBuf],
    lines: usize,
    depth: usize,
    limit: Duration,
) -> Option<String> {
    if roots.is_empty() {
        return None;
    }
    let mut run = tokio::process::Command::new("nice");
    run.args(["-n", "10", "dust"])
        .args(dust_args(roots, lines, depth));
    let out = crate::kill::limited(run, limit).await.ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn dust_scan(
    roots: &[PathBuf],
    label: &str,
    lines: usize,
    limit: Duration,
) -> Vec<DiskEntry> {
    let Some(s) = dust_output(roots, lines, 0, limit).await else {
        return Vec::new();
    };
    let mut entries = crate::stats::parse_dust_json(label, &s);
    if entries.is_empty() && roots.len() == 1 {
        // One root at depth 0: dust drops the "(total)" wrapper; the top node is the root.
        entries = crate::stats::parse_dust_self(label, &s);
    }
    entries
}

/// A cache root measured one directory deep, split into provably agent-owned directories and
/// the rest. Direct children only: attribution is by the directory's name, never by guessing at
/// what a nested path belongs to.
async fn cache_dust_scan(
    root: &Path,
    agents: &BTreeMap<String, Option<String>>,
    limit: Duration,
) -> Vec<DiskEntry> {
    let roots = [root.to_path_buf()];
    let Some(s) = dust_output(&roots, 4096, 1, limit).await else {
        return Vec::new();
    };
    split_cache_dust(root, &s, agents)
}

/// `measured` plus the swap files' size and `other`: whatever of `used` nothing measured
/// accounts for. Neither is a walk. Zero lines are left out; clones counted twice can make
/// `measured` exceed `used`, and then there is no `other`.
fn with_swap_and_other(mut measured: Vec<DiskEntry>, swap: u64, used: u64) -> Vec<DiskEntry> {
    let sum: u64 = measured.iter().map(|e| e.bytes).sum::<u64>() + swap;
    for (name, bytes) in [("swap", swap), ("other", used.saturating_sub(sum))] {
        if bytes > 0 {
            measured.push(DiskEntry {
                root: name.into(),
                path: name.into(),
                bytes,
                agent: None,
            });
        }
    }
    measured
}

/// Split one `.cache` depth-1 dust report into the agent-owned direct children it can prove
/// through spawn records, plus the unowned remainder as the root's entry. Attributed bytes are
/// subtracted once, so the breakdown never double-counts them.
fn split_cache_dust(
    root: &Path,
    json: &str,
    agents: &BTreeMap<String, Option<String>>,
) -> Vec<DiskEntry> {
    let Some(total) = crate::stats::parse_dust_self("cache", json).pop() else {
        return Vec::new();
    };
    let mut owned = Vec::new();
    let mut owned_bytes = 0u64;
    for mut e in crate::stats::parse_dust_json("cache", json) {
        let Some(dir) = Path::new(&e.path).file_name().map(|n| n.to_string_lossy()) else {
            continue;
        };
        let Some(name) = crate::cache::owner_name(&dir, agents.keys().map(String::as_str)) else {
            continue;
        };
        let Some(agent) = agents[name].clone() else {
            continue;
        };
        owned_bytes = owned_bytes.saturating_add(e.bytes);
        e.agent = Some(agent);
        owned.push(e);
    }
    let mut out = Vec::new();
    let rest = total.bytes.saturating_sub(owned_bytes);
    if rest > 0 {
        out.push(DiskEntry {
            root: "cache".into(),
            path: root.to_string_lossy().into_owned(),
            bytes: rest,
            agent: None,
        });
    }
    out.extend(owned);
    out
}

/// What the breakdown knows of one root, kept between breakdowns so a root this one's budget
/// did not reach still reports the size it last measured.
#[derive(Default)]
struct RootSize {
    entries: Vec<DiskEntry>,
    /// When `entries` was measured.
    at: Option<Instant>,
    /// It ran out of time with the whole budget to itself: too big to measure in one.
    gave_up: bool,
}

type Sizes = HashMap<PathBuf, RootSize>;

/// The order one breakdown measures `roots` in: never measured first, then least recently
/// measured, and a root that gave up last — it can never starve the rest. A root cut off by
/// leftover time stays at the front, so next time it gets the whole budget.
fn scan_order(
    mut roots: Vec<(PathBuf, &'static str)>,
    sizes: &Sizes,
) -> Vec<(PathBuf, &'static str)> {
    roots.sort_by_key(|(p, _)| sizes.get(p).map_or((false, None), |k| (k.gave_up, k.at)));
    roots
}

/// The cached answer to "what uses the disk" on `volume`: registered worktrees, the subagent
/// worktrees in `checkouts`, the declared caches, swap, and `other`. Roots are measured one at a
/// time — parallel walks only fight over the same kernel metadata work — until `DUST_TIMEOUT`.
/// Empty when `dust` is absent or nothing was ever measured; free space itself is statvfs and
/// does not depend on this.
async fn dust_breakdown(
    volume: PathBuf,
    checkouts: Vec<PathBuf>,
    ios: bool,
    cache_agents: &BTreeMap<String, Option<String>>,
    sizes: &mut Sizes,
) -> Vec<DiskEntry> {
    if !on_path("dust") {
        return Vec::new();
    }
    let Some(base) = directories::BaseDirs::new() else {
        return Vec::new();
    };
    let home = base.home_dir();
    let (trees, caches) = disk_roots(home, &checkouts, &mount_points(), ios);
    let roots: Vec<(PathBuf, &str)> = trees
        .into_iter()
        .map(|p| (p, "worktrees"))
        .chain(caches.into_iter().map(|p| (p, "cache")))
        .collect();
    sizes.retain(|p, _| roots.iter().any(|(r, _)| r == p));
    let deadline = Instant::now() + DUST_TIMEOUT;
    for (i, (root, label)) in scan_order(roots, sizes).into_iter().enumerate() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let got = if label == "cache" && root.file_name().is_some_and(|n| n == ".cache") {
            cache_dust_scan(&root, cache_agents, left).await
        } else {
            dust_scan(std::slice::from_ref(&root), label, 1, left).await
        };
        let known = sizes.entry(root).or_default();
        if got.is_empty() {
            // The first root had the whole budget.
            known.gave_up |= i == 0;
        } else {
            *known = RootSize {
                entries: got,
                at: Some(Instant::now()),
                gave_up: false,
            }
        }
    }
    let out: Vec<DiskEntry> = sizes.values().flat_map(|k| k.entries.clone()).collect();
    if out.is_empty() {
        return Vec::new();
    }
    let used = rustix::fs::statvfs(&volume)
        .map(|s| (s.f_blocks - s.f_bavail) * s.f_frsize)
        .unwrap_or(0);
    let swap = crate::stats::machine_usage().swap_total;
    crate::stats::fit_disk_entries(with_swap_and_other(out, swap, used), 6 * 1024)
}

struct ProbeOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// Collect a child process's output, keeping what it already wrote when `stop` (the probe's
/// timer; a test's own signal, so no wall clock decides it) resolves first and it is killed.
/// `Command::output` would drop the partial output with the future; a logged-out agy prints its
/// authentication failure and then stays alive waiting for a code.
async fn command_output_partial(
    mut command: tokio::process::Command,
    stop: impl std::future::Future<Output = ()>,
) -> Option<ProbeOutput> {
    async fn read_pipe<R>(mut pipe: R, into: Arc<Mutex<Vec<u8>>>)
    where
        R: AsyncRead + Unpin,
    {
        let mut chunk = [0; 8192];
        loop {
            match pipe.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => into.lock().unwrap().extend_from_slice(&chunk[..n]),
            }
        }
    }

    command.process_group(0);
    let mut child = command.spawn().ok()?;
    // Now, not after: tokio's `Child::id` is `None` once the child is reaped, and both the
    // wait and the kill below reap it (#342).
    let pgid = child.id();
    let stdout_pipe = child.stdout.take()?;
    let stderr_pipe = child.stderr.take()?;
    let stdout_bytes = Arc::new(Mutex::new(Vec::new()));
    let stderr_bytes = Arc::new(Mutex::new(Vec::new()));
    let mut stdout = tokio::spawn(read_pipe(stdout_pipe, stdout_bytes.clone()));
    let mut stderr = tokio::spawn(read_pipe(stderr_pipe, stderr_bytes.clone()));
    let killed = tokio::select! {
        _ = child.wait() => false,
        () = stop => true,
    };
    if killed {
        let _ = child.kill().await;
    }
    // A killed shell can leave a child behind holding the pipes open. Give the readers a short
    // grace to drain what is already there, but never let that descendant outwait the probe:
    // the child's own process group catches what the shell left running. A group that died
    // cleanly (child out, every pipe at EOF) is not signalled — its pgid may already be
    // another family's.
    let collect = futures_util::future::join(&mut stdout, &mut stderr);
    let drained = tokio::time::timeout(Duration::from_millis(200), collect)
        .await
        .is_ok();
    stdout.abort();
    stderr.abort();
    if (killed || !drained)
        && let Some(pgid) = pgid
    {
        // SAFETY: kill only sends a signal; the negative pid is the child's own group.
        unsafe { libc::kill(-(pgid as i32), libc::SIGKILL) };
    }
    Some(ProbeOutput {
        stdout: std::mem::take(&mut *stdout_bytes.lock().unwrap()),
        stderr: std::mem::take(&mut *stderr_bytes.lock().unwrap()),
    })
}

/// Whether `agent`'s spawn still holds its tree as the ownership table reads it: claimed, or
/// booting, and not yet gone stale (`tree_of`). Retirement checks the same ownership table.
fn live_claim(state: &State, agent: &str, now: DateTime<Utc>) -> bool {
    matches!(
        crate::tree::tree_of(state, &[agent.to_string()], now),
        crate::tree::Tree::Claimed { .. } | crate::tree::Tree::Booting { .. }
    )
}

/// A scanned worktree as orphan ground: its canonical path, and whether it is linked rather
/// than the repository's main checkout. Git canonicalizes the paths it prints while a configured
/// repo path may pass through a symlink, so both sides are canonicalized before the comparison.
fn worktree_ground(w: &WorktreeState) -> (String, bool) {
    let path = crate::scan::real(&w.path);
    let linked = path != crate::scan::real(&w.repo);
    (path, linked)
}

/// One `agy -p "/usage"` probe. stdin is /dev/null because a logged-out CLI otherwise waits for
/// an authentication code; the timeout kills the process rather than letting it hold the host's
/// quota loop.
async fn agy_probe(host: String) -> Option<AgentQuota> {
    agy_probe_cmd(
        Path::new("agy"),
        host,
        tokio::time::sleep(Duration::from_secs(20)),
    )
    .await
}

async fn agy_probe_cmd(
    program: &Path,
    host: String,
    stop: impl std::future::Future<Output = ()>,
) -> Option<AgentQuota> {
    // Stamp the read when the probe starts, not when the process exits: a cap line written while
    // the probe was in flight is newer evidence than the answer that probe had already received.
    let read_at = Utc::now();
    let mut command = tokio::process::Command::new(program);
    command
        .args([
            "-p",
            "/usage",
            "--output-format",
            "json",
            "--log-file",
            NULL_DEVICE,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let out = command_output_partial(command, stop).await?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    crate::quota::agy_output(&host, &stdout, read_at)
        .or_else(|| crate::quota::agy_output(&host, &stderr, read_at))
}

/// State, process table and per-repository PR cache shared by a dead-tree pass.
struct DeadScan<'a> {
    state: &'a crate::state::State,
    now: chrono::DateTime<chrono::Utc>,
    procs: scan::Procs,
    prs: HashMap<String, Result<Vec<crate::worktree::Pr>, String>>,
}

/// How one tree is claimed for a guarded retire (`retire_dead`'s own trees, `reap_extras`'s
/// attributed ones, #442): the agents owning it, the marker's name when there is one, how long
/// the tree's state (`tree::tree_of`; `Dead` only once every owner is down) against the `after` the caller requires, the earliest
/// provable existence the `unseen` check needs, whether its name-matched sibling trees retire
/// with it, and whether a keep still writes its work out as patches.
struct Candidacy {
    os: Vec<String>,
    marked: Option<String>,
    tree: crate::tree::Tree,
    after: Duration,
    born: Option<chrono::DateTime<chrono::Utc>>,
    siblings: bool,
    stash_kept: bool,
    /// A sweep under the disk floor (#577): an unreadable process keeps no tree.
    floor: bool,
}

impl Host {
    pub(crate) fn new(cfg: Config, client: Client, replica: Store) -> Self {
        Self {
            cfg,
            client,
            replica: Mutex::new(replica),
            view: Mutex::default(),
            retiring_live: Mutex::default(),
            panes: PaneStore::default(),
            next_epoch: AtomicU64::new(1),
            next_report: AtomicU64::new(1),
            connection: AtomicU64::new(0),
            environments: Mutex::default(),
            incarnations: Default::default(),
            fs: if cfg!(test) {
                crate::sweep::roomy_fs
            } else {
                crate::sweep::real_fs
            },
            wake: Notify::new(),
            presence_wake: Notify::new(),
            started: Instant::now(),
            n: Counters::default(),
            run: Mutex::default(),
        }
    }

    /// A guard for work a restart would cut short (`what` names it), or `None` once the host
    /// left `Serving`: the mode check and the registration are one locked write, so the work
    /// either holds the guard the drain waits for or never starts.
    pub(crate) fn busy_guard(&self, what: impl Into<String>) -> Option<Busy<'_>> {
        let mut run = self.run.lock().unwrap();
        let id = run.guard(what.into())?;
        Some(Busy { run: &self.run, id })
    }

    pub(crate) fn is_busy(&self) -> bool {
        self.run.lock().unwrap().busy()
    }

    /// What is in flight.
    pub(crate) fn busy_work(&self) -> Vec<String> {
        self.run.lock().unwrap().busy_work()
    }

    /// `Replaced` moves `Serving` to `Draining`; a second drain or one after exit is refused.
    pub(crate) fn drain(&self, for_commit: String, deadline: tokio::time::Instant) -> bool {
        self.run
            .lock()
            .unwrap()
            .apply(crate::run_mode::ModeEvent::Replaced {
                at: Utc::now(),
                deadline,
                for_commit,
            })
    }

    /// `BusyEmpty` or `Deadline` closes the drain. The update loop calls this only in `Draining`.
    pub(crate) fn finish_draining(&self) -> bool {
        self.run
            .lock()
            .unwrap()
            .finish_drain(tokio::time::Instant::now())
    }

    /// No new work once serving stops: both `Draining` and `Exiting` count.
    pub(crate) fn is_draining(&self) -> bool {
        !self.run.lock().unwrap().serving()
    }

    /// Record what the self-update timer last saw of `origin/main`; refused once draining.
    pub(crate) fn set_behind(&self, since: Option<chrono::DateTime<chrono::Utc>>) {
        let event = match since {
            Some(at) => crate::run_mode::ModeEvent::Ahead { at },
            None => crate::run_mode::ModeEvent::CaughtUp,
        };
        self.run.lock().unwrap().apply(event);
    }

    pub(crate) fn behind_since(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.run.lock().unwrap().behind_since()
    }

    /// The session (the `agent.up` id) the replica holds for `agent`: what its `agent.down` and
    /// `agent.state` carry, so the fold refuses them for any later session (#455).
    #[cfg(test)]
    fn session_of(&self, agent: &str) -> Option<String> {
        let view = self.view().ok()?;
        let a = view.state.agents.get(agent)?;
        (!a.session.is_empty()).then(|| a.session.clone())
    }

    /// The current session of the root coordinator when that coordinator is on this host. A
    /// machine's rotation file must never be completed or reset by the coordinator of another.
    fn local_coordinator_session(&self, view: &View) -> Option<String> {
        let coord = view.state.coordinator()?;
        let agent = view.state.agents.get(coord)?;
        (agent.host == self.cfg.host).then(|| view.state.session_of(coord))?
    }

    /// The replica as one (events, state) snapshot. The first call folds the whole log; each
    /// later call reads only the rows that arrived since — the loops never scan the table again.
    pub(crate) fn view(&self) -> Result<Arc<View>> {
        let mut cur = self.view.lock().unwrap();
        let new = {
            let replica = self.replica.lock().unwrap();
            // A refused row may already be folded: start over without it.
            // ponytail: reads every verdict each call; the file only grows on a refusal.
            for v in self.client.apply_verdicts(&replica)? {
                eprintln!(
                    "agent-fleet host: the hub refused {} ({} {}); dropped from this host's state",
                    v.id, v.status, v.why
                );
                *cur = Arc::new(View::default());
            }
            let last = cur.state.last.clone();
            match replica.after(last.as_deref(), usize::MAX >> 1) {
                Ok(new) => new,
                // The replica was replaced under this connection: fold its new log from scratch.
                Err(err) if err.downcast_ref::<UnknownCursor>().is_some() => {
                    *cur = Arc::new(View::default());
                    replica.all()?
                }
                Err(err) => return Err(err),
            }
        };
        if new.is_empty() {
            return Ok(cur.clone());
        }
        let mut next = (**cur).clone();
        for e in new {
            next.state.apply(&e);
            if dedupe_worthy(&e) {
                next.events.push(e);
            }
        }
        if next.events.len() > VIEW_EVENTS_MAX {
            next.events.drain(..next.events.len() - VIEW_EVENTS_MAX);
        }
        *cur = Arc::new(next);
        Ok(cur.clone())
    }

    fn stats(&self) -> HostStats {
        let (max_rss_kb, cpu_ms) = crate::stats::self_usage();
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        HostStats {
            uptime_s: self.started.elapsed().as_secs(),
            max_rss_kb,
            cpu_ms,
            rings: get(&self.n.rings),
            ring_failures: get(&self.n.ring_failures),
            opencode_errors: get(&self.n.opencode_errors),
            write_failures: get(&self.n.write_failures),
            spooled: get(&self.n.spooled),
        }
    }

    pub(crate) fn actor(&self) -> Actor {
        Actor {
            kind: ActorKind::Host,
            id: format!("host:{}", self.cfg.host),
        }
    }

    fn agent_id(&self, name: &str) -> String {
        format!("agent:{}/{}/{}", self.cfg.host, self.cfg.session, name)
    }

    /// Writes to the hub (or the spool) and to the local replica, so this host sees its own
    /// writes even while the hub is down. Copies merge by id, so the later echo is a no-op.
    /// Returns whether the event was written. One that was not stays out of the replica.
    /// `task.assigned` is exclusive: it goes through the sequencer, never the spool.
    pub(crate) async fn publish(&self, e: Envelope<Known>) -> bool {
        let ty = e.body.type_name();
        let sent = match &e.body {
            Known::TaskAssigned(_) => self
                .client
                .write_exclusive(&e)
                .await
                .map(|duplicate| Sent::Accepted { duplicate }),
            // A handoff request moves the replaced incarnation's one state machine: decide it
            // against the hub now, never spool it into a later state (#640).
            Known::SpawnRequested(r) if r.replaces.is_some() => self
                .client
                .write_exclusive(&e)
                .await
                .map(|duplicate| Sent::Accepted { duplicate }),
            _ => self.client.write(&e).await,
        };
        let spooled = match sent {
            Ok(Sent::Spooled(why)) => {
                bump(&self.n.spooled);
                eprintln!("agent-fleet host: {ty} spooled ({why})");
                true
            }
            Ok(Sent::Accepted { .. }) => false,
            Err(err) => {
                bump(&self.n.write_failures);
                eprintln!("agent-fleet host: {ty} NOT written: {err:#}");
                return false;
            }
        };
        let e = e.into_event();
        let appended = {
            let replica = self.replica.lock().unwrap();
            if spooled {
                replica.append_local(&e)
            } else {
                replica.append(&e)
            }
        };
        if let Err(err) = appended {
            eprintln!("agent-fleet host: replica append: {err}");
        }
        true
    }

    pub(crate) fn presence(&self, body: Known) -> Envelope<Known> {
        Envelope::new(self.actor(), self.cfg.session.clone(), body)
    }

    fn current(&self, pane: &str, epoch: u64) -> bool {
        self.panes
            .read()
            .running(pane)
            .is_some_and(|l| l.epoch == epoch)
    }

    /// Records the agent in `pane` and publishes `agent.up`. Returns the generation to watch.
    #[cfg(test)]
    pub(crate) async fn agent_up(&self, pane: &str, info: &Value) -> u64 {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        self.agent_listed_ordered(pane, info, None, Instant::now(), report, &mut write)
            .await
    }

    /// As `agent_up`, for a re-listing checked against `hub`, the hub's own state: the same
    /// program this host still holds and the hub has up in this pane is seen again in its
    /// session (`agent.seen`), not born again (#455). Without the hub's word it is a birth, so
    /// an agent the hub lost (a replaced log, a refused `agent.up`) comes back.
    ///
    /// `write` is the ordered permit of the inventory report this detection is part of; `report` is
    /// that report's sequence. Every publication it makes is inside the permit, so no concurrent
    /// report can move the pane between the decision and the write.
    async fn agent_listed_ordered(
        &self,
        pane: &str,
        info: &Value,
        _hub: Option<&State>,
        asked: Instant,
        report: u64,
        write: &mut PaneWrite<'_>,
    ) -> u64 {
        let epoch = self.next_epoch.fetch_add(1, Ordering::Relaxed);
        let prior = write.get(pane);
        if prior.as_ref().is_some_and(|p| report <= p.seen()) {
            return epoch;
        }
        // Revalidate under the same short fence used for rotation's generation switch.
        let dir = self.cfg.config_dir.as_deref().unwrap_or(&self.cfg.data_dir);
        let _presence = match crate::rotate::rotation_lock(dir).await {
            Ok(lock) => lock,
            Err(err) => {
                eprintln!("agent-fleet host: presence fence: {err:#}");
                return epoch;
            }
        };
        let Some(name) = info["name"].as_str().filter(|n| !n.is_empty()) else {
            return epoch;
        };
        let candidate = self.agent_id(name);
        match crate::rotate::presence_allowed(dir, &self.client, &self.cfg.oc, &candidate, pane)
            .await
        {
            Ok(true) => {}
            Ok(false) => return epoch,
            Err(err) => {
                eprintln!("agent-fleet host: presence {pane} not proved: {err:#}");
                return epoch;
            }
        }
        // Ignore the snapshot captured before the fence: it may predate a rotation.
        let authority = match self.client.state().await {
            Ok(state) => state,
            Err(err) => {
                eprintln!("agent-fleet host: presence hub recheck: {err:#}");
                return epoch;
            }
        };
        if authority
            .agents
            .get(&candidate)
            .is_some_and(|a| a.pane.as_deref() != Some(pane))
        {
            return epoch;
        }
        let hub = Some(&authority);
        let agent = candidate;
        if !self.heard_session(&agent, pane, asked) {
            return epoch;
        }
        let state = agent_state(&info["agent_status"]);
        // The same agent re-detected keeps its counter, so a delivery in flight still sees it.
        let held = write
            .running(pane)
            .filter(|l| l.agent == agent)
            .map(|l| l.working);
        let kind = info["agent"].as_str().map(str::to_string);
        // A new OpenCode session invalidates delivery attempts, but a birth for it may
        // already have been accepted by the hub (for example during a rotation).
        let owed = self.owes_up(&agent);
        let seen_session = hub.and_then(|hub| {
            hub.agents
                .get(&agent)
                .filter(|a| a.pane.as_deref() == Some(pane) && !a.session.is_empty())
                .filter(|a| kind.is_none() || a.kind == kind)
                .map(|a| a.session.clone())
        });
        // Clearing an already-confirmed incarnation could erase its own ring history.
        if owed && seen_session.is_none() {
            self.publish_cleared(&agent).await;
        }
        let body = match seen_session.clone() {
            Some(session) => Known::AgentSeen(AgentSeen {
                agent: agent.clone(),
                session,
                state,
            }),
            None => Known::AgentUp(AgentUp {
                agent: agent.clone(),
                host: self.cfg.host.clone(),
                kind,
                state,
                pane: Some(pane.to_string()),
            }),
        };
        let born = matches!(body, Known::AgentUp(_));
        let event = match body {
            Known::AgentUp(up) => self.birth(up),
            seen => self.presence(seen),
        };
        let id = event.id.clone();
        // A deferred birth could resurrect an old session after the fence is released.
        // Presence-changing births must be accepted by the hub now, never spooled.
        let written = if born {
            if let Err(err) = self.client.write_unspooled(&event).await {
                eprintln!("agent-fleet host: agent.up not published: {err:#}");
                false
            } else {
                let accepted = self
                    .client
                    .state()
                    .await
                    .ok()
                    .and_then(|s| s.agents.get(&agent).cloned())
                    .is_some_and(|a| a.session == id && a.pane.as_deref() == Some(pane));
                if accepted
                    && let Err(err) = self
                        .replica
                        .lock()
                        .unwrap()
                        .append(&event.clone().into_event())
                {
                    eprintln!("agent-fleet host: replica append: {err}");
                }
                accepted
            }
        } else {
            self.publish(event).await
        };
        // Never enable delivery for a generation that the hub did not accept.
        if !written {
            return epoch;
        }
        if let Some(expected) = seen_session.as_deref()
            && !self
                .client
                .state()
                .await
                .ok()
                .and_then(|s| s.agents.get(&agent).cloned())
                .is_some_and(|a| a.session == expected && a.pane.as_deref() == Some(pane))
        {
            return epoch;
        }
        let session = seen_session.unwrap_or(id);
        let local = Local {
            agent: agent.clone(),
            state,
            working: held.unwrap_or(0),
            epoch,
            session,
            name: Some(name.to_owned()),
            seen: report,
        };
        if !write.apply(pane, PaneMove::Detected(local)) {
            return epoch;
        }
        if born || owed {
            self.up_written(&agent);
        }
        self.wake.notify_one();
        epoch
    }

    /// Whether a changed session still waits for its `agent.up` to be written.
    fn owes_up(&self, agent: &str) -> bool {
        self.incarnations.lock().unwrap().owed_up.contains(agent)
    }

    fn up_written(&self, agent: &str) {
        self.incarnations.lock().unwrap().owed_up.remove(agent);
    }

    /// An `agent.up` the fold takes: a clock stepped back since the agent's last session (#502)
    /// would mint it older, and refused, so it is numbered just after that session instead.
    fn birth(&self, up: AgentUp) -> Envelope<Known> {
        let agent = up.agent.clone();
        let mut event = self.presence(Known::AgentUp(up));
        let next = self.view().ok().and_then(|v| {
            let last = v.state.agents.last_session(&agent)?;
            older(&event.id, last)
                .then(|| ulid::Ulid::from_string(last).ok()?.increment())
                .flatten()
        });
        if let Some(next) = next {
            eprintln!(
                "agent-fleet host: the clock is behind the last session of {agent}: its agent.up is numbered after it"
            );
            event.id = next.to_string();
        }
        event
    }

    async fn publish_cleared(&self, agent: &str) {
        let cleared = AgentCleared {
            agent: agent.into(),
        };
        self.publish(self.presence(Known::AgentCleared(cleared)))
            .await;
    }

    /// Reconcile an adopted OpenCode session only after checking its metadata.
    pub(crate) async fn adopt(self: &Arc<Self>, pane: &str) {
        match self.cfg.oc.get(pane).await {
            Ok(Some(info))
                if !info.archived
                    && info.fleet.as_ref().is_some_and(|m| {
                        m.instance == self.cfg.oc.instance
                            && m.host == self.cfg.host
                            && m.server == self.cfg.session
                    }) =>
            {
                if let Err(err) = self.inventory().await {
                    eprintln!("agent-fleet host: adopt {pane}: {err:#}");
                }
            }
            Ok(_) => {
                eprintln!("agent-fleet host: adopt {pane}: session is missing, archived or foreign")
            }
            Err(err) => eprintln!("agent-fleet host: adopt {pane}: {err}"),
        }
    }

    #[cfg(test)]
    pub(crate) async fn agent_down(self: &Arc<Self>, pane: &str, reason: &str) {
        self.agent_down_of(pane, None, reason).await;
    }

    /// As `agent_down`; with `epoch`, only while the pane still holds that generation.
    async fn agent_down_of(self: &Arc<Self>, pane: &str, epoch: Option<u64>, reason: &str) {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        if epoch.is_some_and(|e| !write.running(pane).is_some_and(|l| l.epoch == e)) {
            return;
        }
        let ran = write.running(pane);
        let left = reason == "agent left the pane";
        let moved = if left {
            let generation = epoch.or(ran.as_ref().map(|l| l.epoch));
            generation.is_some_and(|epoch| {
                write.apply(
                    pane,
                    PaneMove::Left {
                        epoch,
                        seen: report,
                    },
                )
            })
        } else {
            write.apply(pane, PaneMove::Closed { seen: report })
        };
        if !moved {
            return;
        }
        let Some(l) = ran else { return };
        // Another OpenCode session with the same name cannot inherit this birth.
        // Publish the exact generation; the hub fold ignores a late down for a replacement.
        // Read before `agent.down` is applied: it drops the agent, and its spawn record with it
        // once that is 24 h old. Inventory passes an epoch only on confirmed closure.
        let closed = epoch.is_some() || matches!(reason, "pane closed" | "workspace closed");
        let target = closed.then(|| self.retire_target(&l.agent)).flatten();
        let written = self
            .publish(self.presence(Known::AgentDown(AgentDown {
                session: Some(l.session.clone()),
                agent: l.agent.clone(),
                reason: Some(reason.into()),
            })))
            .await;
        // A written down the fold did not take: a newer incarnation holds the name.
        if !written
            || !self
                .view()
                .is_ok_and(|v| !v.state.agents.contains_key(&l.agent))
        {
            eprintln!(
                "agent-fleet host: {} is up in a newer session: nothing cleaned",
                l.agent
            );
            return;
        }
        // A spooled down is durable but does not authorize any local deletion.
        // Check the exact last birth even if a replacement has already come and gone.
        let Ok(hub) = self.client.state().await else {
            return;
        };
        if hub.agents.contains_key(&l.agent)
            || hub.agents.last_session(&l.agent) != Some(l.session.as_str())
            || crate::cache::respawning(&hub, &l.agent)
        {
            return;
        }
        // Invalidate attempts only after the hub confirms this exact incarnation ended.
        self.ended(&l.agent);
        // A closed agent is gone, so is any use of its scratch dir: remove it now,
        // not in the retire that may follow. That one can end minutes later, when a respawn
        // under the same name already uses the dir; and none follows for a handoff's old
        // agent, a tree already removed or, on a close alone, a repo without a `retire` hook.
        let respawning = self
            .view()
            .is_ok_and(|v| crate::cache::respawning(&v.state, &l.agent));
        if closed
            && !respawning
            && let Some(d) = crate::tmpdir::dir(&l.agent)
        {
            crate::tmpdir::remove_logged(&d);
        }
        if let Some((repo, wt, issue)) = target {
            self.retire_closed(l.agent, repo, wt, issue);
        }
    }

    /// fleet.toml's `retire` for a closed agent's worktree, off the event loop: the script can
    /// take minutes. A refusal (dirty tree, unpushed commits) becomes a blocker naming the
    /// agent, never a forced retire.
    fn retire_target(&self, agent: &str) -> Option<(String, String, Option<u64>)> {
        match self.view() {
            Ok(v) => v
                .state
                .retire_target(agent, &self.cfg.host)
                // Already gone (retired by hand or by a sweep): nothing to retire or report.
                .filter(|(_, wt, _)| Path::new(wt).exists()),
            Err(e) => {
                eprintln!("agent-fleet host: retire for {agent} skipped, no view: {e:#}");
                None
            }
        }
    }
    fn retire_closed(
        self: &Arc<Self>,
        agent: String,
        repo: String,
        wt: String,
        issue: Option<u64>,
    ) {
        let host = self.clone();
        tokio::spawn(async move {
            // A restart that cuts the retire short leaves a half-removed tree. Refused in
            // `Draining`: the pane is not closed again, so the tree waits for the restarted
            // host's dead-tree sweep.
            let Some(_busy) = host.busy_guard(format!("retire of {wt}")) else {
                eprintln!("agent-fleet host: draining: retire of {wt} left for the restarted host");
                return;
            };
            // The tree is claimed before the retire runs it (#536): the `worktree.retiring`
            // claim refuses a spawn's success on the path while the locks and checks take
            // their minutes, and `claim_tree` itself refuses when the log holds a live claim —
            // a replacement or respawn that registered since the pane closed. `after` is zero:
            // a close is fresh proof only that its agent went down, so any live claim stands.
            let t = crate::scan::real(&wt);
            let marked = crate::scan::marked_agent(&t);
            let attempt = Utc::now();
            let live = match host
                .claim_tree(
                    &t,
                    attempt,
                    marked.as_deref(),
                    std::slice::from_ref(&agent),
                    Duration::ZERO,
                )
                .await
            {
                Ok(live) => live,
                Err(why) => {
                    eprintln!("agent-fleet host: retire of {wt} skipped: {why}");
                    return;
                }
            };
            let lease = crate::retire::Lease {
                host: &host,
                tree: &t,
                attempt,
                marker: marked.as_deref(),
                owner: "",
                request: None,
            };
            let done = match crate::spawn::retire_in(&host, &repo, &wt, &agent, Some(&lease)).await
            {
                Ok(()) => !Path::new(&wt).exists(),
                Err(e) => {
                    host.retire_refused(&agent, &repo, issue, &wt, &e).await;
                    false
                }
            };
            host.end_retire(&t, attempt, done).await;
            drop(live);
        });
    }

    /// Say a retire did not happen: stderr, a `BLOCKED` message to the agent's lead, and a
    /// blocker on the spawn's issue naming the agent (a blocker needs a task, so a spawn with no
    /// issue gets the message only).
    pub(crate) async fn retire_refused(
        &self,
        agent: &str,
        repo: &str,
        issue: Option<u64>,
        wt: &str,
        e: &anyhow::Error,
    ) {
        eprintln!("agent-fleet host: retire {wt}: {e:#}");
        self.tell_lead(
            agent,
            repo,
            issue,
            &format!("retire of {wt} not done: {e:#}"),
        )
        .await;
        let Some(issue) = issue else { return };
        let b = Known::BlockerRaised(BlockerRaised {
            what: format!(
                "retire of {wt} not done: {}",
                crate::spawn::tail(&format!("{e:#}"))
            ),
            owner: Some(agent.to_string()),
            unblocks_when: Some("the worktree is retired by hand".into()),
            pid: None,
            started: None,
        });
        let env = Envelope::new(self.actor(), crate::spawn::task_project(repo), b)
            .task(crate::spawn::task_id(repo, issue));
        if !self.publish(env).await {
            eprintln!("agent-fleet host: the blocker for {wt} was not written");
        }
    }

    /// A refused retire, told to the closed agent's lead (its spawn's `lead`, else whoever
    /// spawned it, else the root coordinator): the changes it found and the command that decides
    /// are in `text`, so the lead can act on the message alone.
    async fn tell_lead(&self, agent: &str, repo: &str, issue: Option<u64>, text: &str) {
        let lead = self
            .view()
            .ok()
            .and_then(|v| crate::spawn::find_spawn(&v.state, agent).map(crate::spawn::lead_of));
        let reference = match issue {
            Some(n) => format!("{repo}#{n}"),
            None => repo.to_string(),
        };
        let m = Known::MsgSent(crate::event::MsgSent {
            to: lead.unwrap_or_else(|| crate::event::COORDINATOR.into()),
            kind: "BLOCKED".into(),
            reference,
            text: text.into(),
            closes: Vec::new(),
            group: None,
        });
        if !self
            .publish(Envelope::new(
                self.actor(),
                crate::spawn::task_project(repo),
                m,
            ))
            .await
        {
            eprintln!("agent-fleet host: the lead was not told about {agent}'s retire");
        }
    }

    /// One tell from the host (#424): `to` is an agent id or the coordinator.
    async fn tell_ref(&self, to: String, kind: &str, reference: &str, text: String) -> bool {
        let m = Known::MsgSent(crate::event::MsgSent {
            to,
            kind: kind.into(),
            reference: reference.into(),
            text,
            closes: Vec::new(),
            group: None,
        });
        let sent = self.publish(self.presence(m)).await;
        if !sent {
            eprintln!("agent-fleet host: the {reference} {kind} tell was not sent");
        }
        sent
    }

    async fn tell(&self, to: String, kind: &str, text: String) -> bool {
        self.tell_ref(to, kind, "disk-sweep", text).await
    }

    /// Schedule disk work without inferring ownership from names or directory sightings.
    async fn sweep_once(
        self: &Arc<Self>,
        sw: &mut Sweeps,
        _tops: &BTreeMap<String, BTreeSet<String>>,
        repos: &[String],
        _named: &BTreeMap<String, Option<String>>,
        state: &crate::state::State,
    ) {
        if sw.job.as_ref().is_some_and(|j| j.is_finished())
            && let Some(job) = sw.job.take()
        {
            match job.await {
                Ok(mut done) => {
                    for id in std::mem::take(&mut done.asked) {
                        let body = Known::SweepResult(crate::event::SweepResult {
                            host: self.cfg.host.clone(),
                            report: done.answer.clone(),
                        });
                        // ponytail: a lost answer is not resent; the asker times out and the
                        // report stands in sweep-last.json. Resend if that bites.
                        if !self.publish(self.presence(body).re(&id)).await {
                            eprintln!("agent-fleet host: sweep.result {id}: not published");
                        }
                        sw.sent.insert(id);
                    }
                    sw.apply(done, &self.cfg.data_dir)
                }
                Err(e) => eprintln!("agent-fleet host: disk sweep task: {e}"),
            }
        }
        if sw.clean_job.as_ref().is_some_and(|j| j.is_finished())
            && let Some(job) = sw.clean_job.take()
        {
            match job.await {
                Ok(Some(r)) => sw.schedule.note_clean(r, &self.cfg.data_dir),
                Ok(None) => {}
                Err(e) => eprintln!("agent-fleet host: repo clean task: {e}"),
            }
        }
        let checkouts: Vec<(String, PathBuf)> = match self.cfg.checkouts_now() {
            Ok(c) => c.into_iter().collect(),
            Err(e) => {
                eprintln!("agent-fleet host: disk sweep deferred: connected repos: {e:#}");
                return;
            }
        };
        let dirs: Vec<PathBuf> = checkouts.iter().map(|(_, p)| p.clone()).collect();
        let worktree_roots = match registered_worktree_roots(&dirs) {
            Ok(roots) => roots,
            Err(e) => {
                eprintln!("agent-fleet host: disk sweep deferred: {e:#}");
                return;
            }
        };
        let spawned_trees: HashSet<String> = state
            .spawns
            .values()
            .flat_map(|s| {
                s.result()
                    .and_then(|r| r.worktree.as_deref())
                    .into_iter()
                    .chain(s.request.worktree.as_deref())
            })
            .map(str::to_string)
            .collect();
        if spawned_trees
            .iter()
            .any(|p| !path_without_symlinks(Path::new(p)))
        {
            eprintln!(
                "agent-fleet host: disk sweep deferred: spawn tree path is unreadable or contains a symlink"
            );
            return;
        }
        // Dirty until a save lands, so a failed one is retried on the next scan.
        if sw.dirty {
            match crate::sweep::save(&self.cfg.data_dir, &sw.attr) {
                Ok(()) => sw.dirty = false,
                Err(e) => eprintln!("agent-fleet host: agent-trees.json: {e:#}"),
            }
        }
        if sw.job.is_some() {
            return;
        }
        let live: BTreeSet<String> = sw
            .attr
            .keys()
            .chain(state.agents.keys())
            .chain(state.spawns.values().map(|s| &s.request.agent))
            .filter(|a| crate::cache::in_use(state, a))
            .cloned()
            .collect();
        let live_names: BTreeSet<String> = live
            .iter()
            .filter_map(|a| crate::cache::name_of(a).map(str::to_string))
            .collect();
        // Retired agents with attributed trees, and those a retire answered here (their cargo
        // target needs no attribution).
        let gone: BTreeSet<String> = sw
            .attr
            .keys()
            .chain(
                state
                    .retires
                    .values()
                    .filter(|r| r.request.host == self.cfg.host)
                    .map(|r| &r.request.agent),
            )
            .filter(|a| crate::sweep::retired(state, a))
            .cloned()
            .collect();
        // A broken [sweep] never falls back to the defaults, which are the most eager settings:
        // the target-cache sweep is skipped and the notice says so.
        let target_cfg = match self.cfg.config_dir.as_deref() {
            None => Ok(crate::setup::SweepConfig::default()),
            Some(d) => crate::setup::sweep_config(d).map_err(|e| format!("{e:#}")),
        };
        // Short on disk by the host's floor, or under the target caches' own, larger limit.
        let disk = state.hosts.get(&self.cfg.host).is_some_and(|h| {
            h.pressure(&crate::state::Limits::default())
                .iter()
                .any(|r| r.starts_with("disk free"))
                || target_cfg
                    .as_ref()
                    .is_ok_and(|c| c.short_on_disk(h.disk_free, h.disk_total))
        });
        // Every filesystem the fleet writes to, not only the one the host reports (#515): a
        // full `/` under /tmp and /var/tmp starts a sweep though home has room.
        let fleet_roots: Vec<PathBuf> = directories::BaseDirs::new()
            .map(|b| b.home_dir().to_path_buf())
            .into_iter()
            .chain(crate::cache::root())
            .chain([
                std::env::temp_dir(),
                PathBuf::from("/tmp"),
                PathBuf::from("/var/tmp"),
                self.cfg.data_dir.clone(),
            ])
            .chain(repos.iter().map(PathBuf::from))
            .chain(worktree_roots.iter().cloned())
            .collect();
        let short = crate::sweep::short_filesystems(
            &fleet_roots,
            crate::state::Limits::default().min_disk_free,
            self.fs,
        );
        // Only the host's own figure runs the repos' `[sweep] clean`: a short `/` or `/tmp`
        // is not the checkouts' to free.
        let home_disk = disk;
        // The floor pass runs while a spawn would be refused for disk (#577): under the floor
        // plus one spawn's tree and build.
        let floor_short =
            crate::sweep::short_filesystems(&fleet_roots, crate::sweep::floor_line(), self.fs);
        let disk = disk || !short.is_empty() || !floor_short.is_empty();
        let now = Utc::now().timestamp();
        // The newest retire this host answered: its leftovers are swept soon, not next day.
        let retired = state
            .retires
            .values()
            .filter(|r| r.request.host == self.cfg.host)
            .filter(|r| r.removed())
            .map(|r| r.since.timestamp())
            .max();
        // `agent-fleet sweep` asks: run now, whatever the timers say (#226).
        let asked = crate::sweep::asked_of(state, &self.cfg.host, Utc::now(), &sw.sent);
        // A broken [sweep] keeps the slowest interval, as it keeps no eager default.
        let every = target_cfg
            .as_ref()
            .ok()
            .and_then(|c| c.every().ok())
            .unwrap_or(crate::sweep::DAILY);
        // `due` and `clean_due` save their claims: a claim for a job the drain refuses would
        // make the restarted host wait out the interval.
        if self.is_draining() {
            return;
        }
        let why = sw.schedule.due(
            disk,
            retired,
            !asked.is_empty(),
            every,
            now,
            &self.cfg.data_dir,
        );
        if gone.is_empty() && why.is_none() {
            return;
        }
        // The repos' own `[sweep] clean` joins a due sweep under pressure, at most once an
        // interval (#430); nobody to run it, or a clean still running, spends no claim. It
        // goes on its own task: 15 minutes of it must not hold the reaping below.
        let clean = why.is_some()
            && !checkouts.is_empty()
            && sw.clean_job.is_none()
            && sw.schedule.clean_due(home_disk, now, &self.cfg.data_dir);
        if clean && let Some(w) = why {
            let dirs = checkouts.clone();
            let host = self.clone();
            sw.clean_job = Some(tokio::spawn(async move {
                let Some(_busy) = host.busy_guard("repo cleans") else {
                    eprintln!(
                        "agent-fleet host: draining: repo cleans left for the restarted host"
                    );
                    return None;
                };
                host.run_repo_cleans(dirs, w).await
            }));
        }
        // SAFETY: getuid only reads the process's real user id.
        let scratch = PathBuf::from(format!("/tmp/claude-{}", unsafe { libc::getuid() }));
        let leads: BTreeMap<String, String> = gone
            .iter()
            .map(|a| {
                let lead = crate::spawn::find_spawn(state, a)
                    .map_or_else(|| crate::event::COORDINATOR.into(), crate::spawn::lead_of);
                (a.clone(), lead)
            })
            .collect();
        // Leftover transcripts sit under the roots the fleet's trees grow in (#443): the
        // fleet roots, the scratch root, registered worktree dirs and every parent a recorded
        // spawn created — or was asked to create — its tree in: the backlog dead folders
        // gather under.
        let mut transcript_roots: Vec<PathBuf> = spawned_trees
            .iter()
            .map(String::as_str)
            .chain(
                state
                    .spawns
                    .values()
                    .filter_map(|s| s.request.worktree.as_deref()),
            )
            .filter_map(|t| Path::new(t).parent().map(Path::to_path_buf))
            .collect();
        transcript_roots.extend(worktree_roots.iter().cloned());
        transcript_roots.sort();
        transcript_roots.dedup();
        // And a folder name a live agent's tree still claims is never a leftover: its
        // recorded and attributed trees, in whatever spelling they were made.
        let transcript_claimed: HashSet<String> = state
            .spawns
            .values()
            .filter(|s| live.contains(&s.request.agent))
            .filter_map(|s| {
                s.result()
                    .and_then(|r| r.worktree.as_deref())
                    .or(s.request.worktree.as_deref())
            })
            .map(crate::transcripts::encode)
            .chain(
                sw.attr
                    .iter()
                    .filter(|(a, _)| live.contains(*a))
                    .flat_map(|(_, ts)| ts.iter().map(|t| crate::transcripts::encode(t))),
            )
            .collect();
        let retired_tmp = crate::sweep::retired_tmp_dirs(state, &self.cfg.host);
        let job = SweepJob {
            attr: sw.attr.clone(),
            told: sw.told.clone(),
            gone,
            leads,
            live,
            live_names,
            repos: repos.to_vec(),
            scratch,
            why,
            target_cfg,
            transcript_dirs: crate::transcripts::project_dirs_here(
                checkouts.iter().map(|(_, c)| c),
                self.cfg.config_dir.as_deref(),
            ),
            transcript_roots,
            transcript_claimed,
            short,
            floor_short,
            retired_tmp,
            asked,
            free_before: crate::sweep::free_by_fs(&fleet_roots, self.fs),
            roots: fleet_roots,
            worktree_roots,
            spawn_trees: spawned_trees,
        };
        let host = self.clone();
        sw.job = Some(tokio::spawn(async move {
            let Some(_busy) = host.busy_guard("disk sweep") else {
                eprintln!("agent-fleet host: draining: the sweep is left for the restarted host");
                return SweepDone::default();
            };
            host.run_sweep(job).await
        }));
    }

    /// The removals (see `sweep_once`): reap each retired agent, then sweep orphans when due.
    async fn run_sweep(&self, job: SweepJob) -> SweepDone {
        let cache = crate::cache::root();
        let probe: crate::sweep::Prober = crate::sweep::real_probe;
        let mut done = SweepDone::default();
        for agent in &job.gone {
            // Its attributed extra trees retire under its own tree's guards (#442), its
            // cargo target as before; both land in the one report.
            let mut rep = crate::sweep::Report::default();
            let mut safe_attr = job.attr.clone();
            if let Some(trees) = safe_attr.get_mut(agent) {
                trees.retain(|tree| {
                    let protected = !path_without_symlinks(Path::new(tree))
                        || is_protected_tree(tree, &job.worktree_roots, &job.spawn_trees);
                    if protected {
                        rep.kept.push((
                            tree.clone(),
                            0,
                            "registered or unverified tree; not an extra".into(),
                        ));
                    }
                    !protected
                });
            }
            self.reap_extras(&mut rep, &safe_attr, &job.live, agent)
                .await;
            let trep =
                crate::sweep::reap_retired(agent, &job.live_names, cache.as_deref(), probe).await;
            rep.freed += trep.freed;
            rep.removed.extend(trep.removed);
            rep.kept.extend(trep.kept);
            done.reaped.push((
                agent.clone(),
                rep.kept.iter().map(|(p, ..)| p.clone()).collect(),
            ));
            let fresh: Vec<_> = rep
                .kept
                .iter()
                .filter(|(p, ..)| !job.told.contains(&format!("{agent} {p}")))
                .collect();
            let news = !fresh.is_empty() || !rep.removed.is_empty();
            if !fresh.is_empty() {
                let mut lines = Vec::new();
                for (p, _, w) in &fresh {
                    let dir = PathBuf::from(p);
                    let b = tokio::task::spawn_blocking(move || crate::tmpdir::size(&dir))
                        .await
                        .unwrap_or(0);
                    lines.push(format!(
                        "{agent} left {p} ({:.1} GB): {w}; not removed",
                        b as f64 / 1e9
                    ));
                }
                // Marked told only once sent: a lost tell is tried again next scan.
                if self
                    .tell(job.leads[agent].clone(), "BLOCKED", lines.join("\n"))
                    .await
                {
                    done.told
                        .extend(fresh.iter().map(|(p, ..)| format!("{agent} {p}")));
                }
            }
            if news {
                // ponytail: a lost INFO is not retried; the removal is in the host log.
                // The agent's own lead hears of its sweep, the coordinator only without one (#456).
                self.tell(
                    job.leads[agent].clone(),
                    "INFO",
                    rep.text(&format!("{agent} retired")),
                )
                .await;
            }
        }
        if let Some(why) = job.why {
            let mut trees = Vec::new();
            let mut made = Vec::new();
            for repo in &job.repos {
                if !plain_directory(Path::new(repo)) {
                    continue;
                }
                for t in crate::sweep::linked_trees(repo).await {
                    if !path_without_symlinks(&t) {
                        continue;
                    }
                    trees.push(t.clone());
                    made.push((t, repo.clone()));
                }
            }
            // Temp roots, canonical: a detached checkout there is disposable (#226).
            let temp: Vec<PathBuf> = [
                std::env::temp_dir(),
                PathBuf::from("/tmp"),
                PathBuf::from("/var/tmp"),
            ]
            .into_iter()
            .chain(cache.clone())
            .map(|r| PathBuf::from(scan::real(&r.to_string_lossy())))
            .collect();
            let globs = job
                .target_cfg
                .as_ref()
                .map(|c| c.detached_tree_globs.clone())
                .unwrap_or_default();
            let eligible: Vec<PathBuf> = trees
                .into_iter()
                .filter(|t| {
                    path_without_symlinks(t)
                        && !is_protected_tree(
                            &t.to_string_lossy(),
                            &job.worktree_roots,
                            &job.spawn_trees,
                        )
                })
                .collect();
            let trees = crate::sweep::orphan_candidates(
                &eligible,
                Path::new(&scan::real(&job.scratch.to_string_lossy())),
                &temp,
                &globs,
                None,
                &job.spawn_trees,
            );
            let mut rep = crate::sweep::sweep_orphans_with_host(
                self,
                &trees,
                &job.attr,
                &job.live,
                &job.live_names,
                cache.as_deref(),
                (probe, crate::sweep::real_pr_head),
            )
            .await;
            rep.short = job.short.clone();
            let mut trep = crate::sweep::Report::default();
            match (&job.target_cfg, cache.as_deref()) {
                (Ok(c), Some(cache)) => {
                    // Asked: no free-space limit on the caches (#226); Docker keeps its own.
                    let asked = c.asked();
                    let c = if why == "asked" { &asked } else { c };
                    // Opt-in, and only for a short Docker disk; its kept lines are told
                    // once, like the caches' (#515).
                    if c.docker_prune {
                        let floor = crate::state::Limits::default().min_disk_free;
                        crate::sweep::docker_prune(&mut trep, floor).await;
                    }
                    crate::sweep::sweep_target_caches(cache, c, probe, &mut trep).await;
                    // Reviewers' private targets in their Claude scratchpads (#484).
                    crate::sweep::sweep_scratch_targets(
                        &crate::transcripts::scratch_root(),
                        c,
                        probe,
                        &mut trep,
                    )
                    .await;
                }
                (Err(e), _) => {
                    eprintln!("agent-fleet host: [sweep]: {e}");
                    trep.kept.push((
                        "target caches".into(),
                        0,
                        format!("skipped, [sweep] config: {e}"),
                    ));
                }
                _ => {}
            }
            // Under the floor (#577): every regenerable thing goes, oldest first, no age or
            // grace waited for, until the disk is back above it.
            let floor = !job.floor_short.is_empty();
            if floor {
                let base = crate::tmpdir::base();
                let cands = crate::sweep::floor_candidates(
                    cache.as_deref(),
                    base.as_deref(),
                    &job.retired_tmp,
                    &crate::sweep::build_caches(),
                );
                // A filesystem under twice the line is never short (`short_filesystems`): no
                // sweep could lift it, so nothing on it goes.
                let fs = |p: &Path| {
                    (self.fs)(p).map(|(_, f, t)| {
                        if t < crate::sweep::floor_line().saturating_mul(2) {
                            u64::MAX
                        } else {
                            f
                        }
                    })
                };
                let stop = |pids: Vec<u32>| crate::sweep::stop_leaked(pids);
                // A retired agent's dir goes only if it is still retired now: the job's
                // snapshot may be minutes old, and a respawn of the same id reuses the dir.
                let host = self.cfg.host.clone();
                let still_retired = |p: &Path| {
                    self.view().is_ok_and(|v| {
                        crate::sweep::retired_tmp_dirs(&v.state, &host)
                            .iter()
                            .any(|d| d == p)
                    })
                };
                crate::sweep::relieve(
                    cands,
                    crate::sweep::floor_line(),
                    fs,
                    probe,
                    stop,
                    still_retired,
                    &mut trep,
                )
                .await;
            }
            let mut fresh = Vec::new();
            rep.freed += trep.freed;
            rep.removed.extend(trep.removed);
            rep.kept.extend(trep.kept);
            // Dead agents' own worktrees the fleet made (#438): the same due sweep retires
            // each one proved safe, a `removed`/`kept` line apiece in this report — a kept
            // one once, like the target caches'. A broken `[sweep]` is said by the "target
            // caches" line above.
            if let Ok(c) = &job.target_cfg {
                match c.dead_tree_after() {
                    Ok(after) => {
                        // Each dead agent's trees are its lead's to hear about (#456); the
                        // coordinator's share (no lead) joins the host-wide report.
                        let mut by_lead = BTreeMap::new();
                        self.retire_dead(&mut by_lead, &made, after, floor).await;
                        let (own, leads) = split_dead(by_lead, &job.told);
                        fresh.extend(own.told);
                        rep.freed += own.report.freed;
                        rep.removed.extend(own.report.removed);
                        rep.kept.extend(own.report.kept);
                        done.told
                            .extend(tell_leads(leads, why, |l, t| self.tell(l, "INFO", t)).await);
                    }
                    Err(e) => rep.kept.push((
                        "dead worktrees".into(),
                        0,
                        format!("skipped, [sweep] dead_tree_after: {e:#}"),
                    )),
                }
            }
            // Claude Code transcript leftovers (#443): only when the machine's fleet.toml
            // sets `[retire] transcripts = "delete"`; a bad `[retire]` is said by a kept
            // line, like a broken `[sweep]` above.
            let tdel = self.cfg.config_dir.as_deref().map_or(Ok(false), |d| {
                crate::setup::retire_transcripts_delete(d).map_err(|e| format!("{e:#}"))
            });
            match tdel {
                Ok(true) => {
                    // Under-root is checked on the name's decode too: the fleet roots in
                    // raw and canonical spellings (macOS links /tmp), the scratch root,
                    // and the parents the fleet's recorded trees grew in.
                    let mut roots = agent_tree_roots();
                    roots.push(crate::transcripts::scratch_root());
                    for r in roots.clone() {
                        if let Ok(c) = std::fs::canonicalize(&r)
                            && c != r
                        {
                            roots.push(c);
                        }
                    }
                    roots.extend(job.transcript_roots.iter().cloned());
                    roots.sort();
                    roots.dedup();
                    // The scratch root is a scan dir as well: its per-worktree dirs are
                    // leftovers under the same naming.
                    let mut tdirs = job.transcript_dirs.clone();
                    tdirs.push(job.scratch.clone());
                    let got = crate::transcripts::sweep(&tdirs, &roots, &job.transcript_claimed);
                    rep.freed += got.bytes;
                    rep.transcripts = got;
                }
                Ok(false) => {}
                Err(e) => {
                    rep.kept
                        .push(("transcripts".into(), 0, format!("skipped, [retire]: {e}")))
                }
            }
            // The whole report goes to sweep-last.json (an empty one clearing the last) and to
            // an ask's answer; the tell says each kept line once (#226: a sweep every few hours
            // must not repeat them).
            // Still under the floor with nothing regenerable left (#577): one decision card,
            // never a question per path; once a day per short filesystem.
            if floor {
                let still = crate::sweep::short_filesystems(
                    &job.roots,
                    crate::sweep::floor_line(),
                    self.fs,
                );
                if let Some(card) = crate::sweep::floor_card(&still, &rep.kept) {
                    let roots: Vec<&str> = still
                        .iter()
                        .map(|s| s.rsplit_once(": ").map_or(s.as_str(), |(r, _)| r))
                        .collect();
                    let day = Utc::now().format("%Y-%m-%d");
                    let key = format!("floor card {day} {}", roots.join(" "));
                    if !job.told.contains(&key)
                        && self
                            .tell(crate::event::COORDINATOR.into(), "BLOCKED", card)
                            .await
                    {
                        done.told.push(key);
                    }
                }
            }
            done.report = Some(rep.text(why));
            let (tell, kept_keys) = rep.untold(&job.told);
            fresh.extend(kept_keys);
            if !tell.empty()
                && self
                    .tell(crate::event::COORDINATOR.into(), "INFO", tell.text(why))
                    .await
            {
                done.told.extend(fresh);
            }
        }
        if !job.asked.is_empty() {
            let after = crate::sweep::free_by_fs(&job.roots, self.fs);
            let mut answer = done.report.clone().unwrap_or_default();
            for l in crate::sweep::free_lines(&job.free_before, &after) {
                answer.push('\n');
                answer.push_str(&l);
            }
            done.answer = answer;
            done.asked = job.asked;
        }
        done
    }

    /// The connected repos' own `[sweep] clean` commands (#430), on their own task so a long
    /// one never holds the sweep job. Returns the `disk sweep` report text — the INFO tell —
    /// for `sweep-last.json`; `None` when nothing ran.
    async fn run_repo_cleans(
        &self,
        checkouts: Vec<(String, PathBuf)>,
        why: &'static str,
    ) -> Option<String> {
        let mut rep = crate::sweep::Report::default();
        let mut seen = BTreeSet::new();
        for (repo, dir) in &checkouts {
            // Each repo once: two slugs may name one checkout.
            if !seen.insert(scan::real(&dir.to_string_lossy())) {
                continue;
            }
            match crate::sweep::repo_clean(dir).await {
                Ok(Some(argv)) => crate::sweep::run_repo_clean(repo, dir, &argv, &mut rep).await,
                Ok(None) => {}
                Err(e) => rep.ran.push(format!("{repo}: skipped: {e}")),
            }
        }
        if rep.empty() {
            return None;
        }
        let text = rep.text(why);
        // ponytail: a lost INFO is not retried; the report lands in sweep-last.json anyway.
        self.tell(crate::event::COORDINATOR.into(), "INFO", text.clone())
            .await;
        Some(text)
    }

    /// The shared read a guarded dead-tree retire takes once for all candidates (#438, #442).
    async fn dead_scan<'a>(&self, state: &'a crate::state::State) -> DeadScan<'a> {
        DeadScan {
            state,
            now: Utc::now(),
            procs: tokio::task::spawn_blocking(scan::Procs::read)
                .await
                .unwrap_or_default(),
            prs: HashMap::new(),
        }
    }

    /// One claimed tree's guarded retire (#438, #442): `claim` proves it dead-owned, then
    /// commits must sit on a remote or a merged or closed PR's tip, `open_in` must
    /// find no holders, and the same `assess`/`finish`
    /// a `retire --worktree` runs removes it, `stash` writing the uncommitted work. A kept
    /// tree's reason lands in `rep.kept`; with `claim.stash_kept` its work leaves as patches
    /// first, so a kept tree is never the only copy.
    async fn retire_tree(
        &self,
        rep: &mut crate::sweep::Report,
        cx: &mut DeadScan<'_>,
        tree: &Path,
        t: &str,
        repo: &str,
        claim: &Candidacy,
    ) {
        if let Err(e) = crate::retire::creation_proven(cx.state, &self.cfg.host, t) {
            rep.kept.push((t.into(), 0, format!("{e:#}")));
            return;
        }
        // A kept extra tree's work leaves as patches before its reason lands (#442): every
        // refusal goes through `keep`, so the tree is never the only copy.
        let keep = |rep: &mut crate::sweep::Report, ahead: Option<u64>, why: String| {
            let mut why = why;
            if claim.stash_kept
                && let Some(notes) = self.kept_patches(tree, repo, ahead)
            {
                why = format!("{why}; its work is in {notes}");
            }
            rep.kept.push((t.into(), 0, why));
        };
        let tip = crate::worktree::git(tree, &["rev-parse", "HEAD"]);
        let ahead =
            crate::worktree::git(tree, &["rev-list", "--count", "HEAD", "--not", "--remotes"])
                .and_then(|a| a.trim().parse::<u64>().ok());
        let (tip, ahead) = match (tip, ahead) {
            (Some(t), Some(a)) => (t, a),
            _ => {
                keep(rep, None, "unproven: its HEAD is unreadable".into());
                return;
            }
        };
        let branch = crate::worktree::git(tree, &["symbolic-ref", "-q", "--short", "HEAD"])
            .filter(|b| !b.is_empty());
        let mut list: &[crate::worktree::Pr] = &[];
        if ahead > 0 {
            let Some(slug) =
                crate::spawn::slug_of(Path::new(repo)).filter(|slug| !slug.starts_with("local/"))
            else {
                keep(
                    rep,
                    Some(ahead),
                    "unproven: commits on no remote and no usable origin".into(),
                );
                return;
            };
            match cx
                .prs
                .entry(slug.clone())
                .or_insert_with(|| crate::worktree::prs(&slug).map_err(|e| format!("{e:#}")))
            {
                Ok(l) => list = l,
                Err(e) => {
                    keep(
                        rep,
                        Some(ahead),
                        format!("unproven: its PRs are unreadable: {e}"),
                    );
                    return;
                }
            }
        }
        let probe = match scan::open_in(tree).await {
            Ok(p) => p,
            Err(e) => {
                keep(rep, Some(ahead), format!("unproven: {e}"));
                return;
            }
        };
        // V2 cannot attribute shell PIDs to a session. All holders count.
        let shell_panes = BTreeSet::new();
        // A same-uid unreadable pid keeps the tree only when it started at or
        // after its birth — session daemons older than it cannot have entered.
        // Under the floor (#577) an unreadable process keeps no tree whose
        // commits are safe: the tree is then regenerable.
        let unseen = if claim.floor {
            0
        } else {
            claim.born.map_or(probe.unseen.len(), |b| {
                crate::sweep::unseen_after(&cx.procs, &probe.unseen, b)
            })
        };
        if let Err(why) = crate::sweep::dead_tree(
            &crate::sweep::Dead {
                tree: &claim.tree,
                now: cx.now,
                branch: branch.as_deref(),
                tip: &tip,
                prs: list,
                ahead,
                holders: &probe.holders,
                shell_panes: &shell_panes,
                unseen,
            },
            &cx.procs,
            claim.after,
        ) {
            let mut why = why;
            if claim.stash_kept
                && let Some(notes) = self.kept_patches(tree, repo, Some(ahead))
            {
                why = format!("{why}; its work is in {notes}");
            }
            let dir = tree.to_path_buf();
            let b = tokio::task::spawn_blocking(move || crate::tmpdir::size(&dir))
                .await
                .unwrap_or(0);
            rep.kept.push((t.into(), b, why));
            return;
        }
        // The plan `retire --worktree` builds: a repo with no fleet.toml retires with the
        // defaults (`git worktree remove`, base origin/main); one that does not parse is
        // an error, not silently skipped. `stash` so nothing left uncommitted is lost.
        let cfg = if Path::new(repo).join(".agent-fleet/fleet.toml").exists()
            || self
                .cfg
                .config_dir
                .as_deref()
                .is_some_and(|m| m.join("fleet.toml").exists())
        {
            match crate::spawn::load_in(Path::new(repo), self.cfg.config_dir.as_deref()) {
                Ok((c, _)) => Some(c),
                Err(e) => {
                    keep(rep, Some(ahead), format!("unproven: its fleet.toml: {e:#}"));
                    return;
                }
            }
        } else {
            None
        };
        let agent = claim
            .marked
            .clone()
            .or_else(|| claim.os.first().cloned())
            .unwrap_or_default();
        let base = cfg
            .as_ref()
            .map_or_else(|| "origin/main".to_string(), |c| c.base.clone());
        let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
        let patches = match crate::retire::patches_dir(
            cfg.as_ref().and_then(|c| c.retire_patches.as_deref()),
            home.as_deref(),
            &self.cfg.data_dir,
        ) {
            Ok(p) => p,
            Err(e) => {
                keep(rep, Some(ahead), format!("unproven: {e:#}"));
                return;
            }
        };
        let cache = crate::cache::root()
            .map(|r| crate::cache::owned_by(cx.state, &self.cfg.host, &r, &agent, false))
            .unwrap_or_default();
        // An own tree takes its name-matched sibling trees with it; an attributed extra
        // tree's siblings each retire on their own attribution instead.
        let extra = if claim.siblings {
            crate::retire::extras(
                cx.state,
                &crate::retire::clones(cx.state, &self.cfg.host, Path::new(repo)),
                t,
                &agent,
            )
        } else {
            Vec::new()
        };
        let reviewer = cx
            .state
            .spawns
            .values()
            .filter(|s| {
                !crate::review::borrowed(cx.state, s)
                    && s.result()
                        .and_then(|r| r.worktree.as_deref())
                        .is_some_and(|w| scan::real(w) == t)
            })
            .max_by_key(|s| s.since)
            .or_else(|| {
                claim
                    .marked
                    .as_deref()
                    .and_then(|a| crate::spawn::find_spawn(cx.state, a))
            })
            .is_some_and(crate::review::made);
        let decide_cmd = format!("agent-fleet retire --worktree {t}");
        // The tree's owner's claude leftovers (#443): the profile its spawn record names.
        let transcripts = cfg.as_ref().map_or_else(Vec::new, |c| {
            crate::transcripts::for_agent_here(
                c,
                crate::spawn::find_spawn(cx.state, &agent).map(|s| s.request.profile.as_str()),
                t,
            )
        });
        let plan = crate::retire::Plan {
            checkout: Path::new(repo),
            script: cfg.as_ref().and_then(|c| c.retire_script()),
            base: &base,
            patches: &patches,
            decide_cmd: &decide_cmd,
            cache: &cache,
            extra: &extra,
            reviewer,
            transcripts: &transcripts,
        };
        // Nothing is resolved or closed unless the read itself says the retire goes.
        match crate::retire::assess(&plan, t, Some(crate::retire::Decide::Stash)) {
            crate::retire::Ready::Refused(why) => {
                keep(rep, Some(ahead), why);
                return;
            }
            crate::retire::Ready::Go => {}
            _ => return,
        }
        // The table owns the move: a retire starts only on a dead tree, and ends in one of
        // its two listed exits.
        let start = crate::tree::Event::RetireStart {
            by: self.cfg.host.clone(),
            at: cx.now,
            after: chrono::Duration::from_std(claim.after).unwrap_or(chrono::Duration::MAX),
        };
        let tree = crate::tree::owned(cx.state, &self.cfg.host, t, claim.tree.clone());
        let Some(retiring) = crate::tree::next(&tree, &start) else {
            keep(
                rep,
                Some(ahead),
                "its owner is not dead, or a retire owns it".into(),
            );
            return;
        };
        // Nothing below runs unless this retire owns the tree: the claim is published and the
        // fold of the log says it is this attempt's. The probes above ran on a snapshot; the
        // claim is what stops a spawn from landing during the retire.
        // The attempt is when the claim is made, not when the pass began: a tree reached late in
        // a long pass would otherwise be claimed already old enough to recover (#505 review).
        let attempt = Utc::now();
        let live = match self
            .claim_tree(t, attempt, claim.marked.as_deref(), &claim.os, claim.after)
            .await
        {
            Ok(live) => live,
            Err(why) => {
                keep(rep, Some(ahead), why.into());
                return;
            }
        };
        let recheck =
            || crate::retire::claim_recheck(self, t, attempt, claim.marked.as_deref(), "");
        let lease = crate::retire::Lease {
            host: self,
            tree: t,
            attempt,
            marker: claim.marked.as_deref(),
            owner: "",
            request: None,
        };
        let outcome = crate::retire::guarded_panes(
            &plan,
            t,
            Some(crate::retire::Decide::Stash),
            crate::retire::WAIT,
            &[],
            &recheck,
            &lease,
        )
        .await;
        let ended = match &outcome {
            Ok((
                crate::retire::Outcome::Retired
                | crate::retire::Outcome::Stashed(_)
                | crate::retire::Outcome::Gone,
                _,
            )) => crate::tree::Event::RetireDone { at: Utc::now() },
            Ok((crate::retire::Outcome::Refused(why), _)) => crate::tree::Event::RetireRefused {
                reason: why.to_string(),
            },
            Ok((crate::retire::Outcome::Kept, _)) => crate::tree::Event::RetireRefused {
                reason: "kept".into(),
            },
            Err(e) => crate::tree::Event::RetireRefused {
                reason: format!("{e:#}"),
            },
        };
        // The end goes through the table: `Retiring` lists both ends, so it is never refused.
        let done = matches!(
            crate::tree::end(&retiring, &ended),
            Ok(crate::tree::Tree::Retired { .. })
        );
        self.end_retire(t, attempt, done).await;
        drop(live);
        match outcome {
            Ok((
                o @ (crate::retire::Outcome::Retired | crate::retire::Outcome::Stashed(_)),
                clean,
            )) => {
                let stash = match &o {
                    crate::retire::Outcome::Stashed(f) => {
                        format!("; changes stashed in {}", f.display())
                    }
                    _ => String::new(),
                };
                let freed = clean.freed.unwrap_or(0) + clean.extra_freed + clean.cache_freed;
                rep.freed += freed;
                let tail = clean.text();
                rep.removed.push(format!(
                    "{t} ({:.1} GB){stash}{}",
                    freed as f64 / 1e9,
                    if tail.is_empty() {
                        tail
                    } else {
                        format!(" ({tail})")
                    }
                ));
                eprintln!(
                    "agent-fleet host: dead worktree {t} retired ({:.1} GB){stash}",
                    freed as f64 / 1e9
                );
            }
            Ok((crate::retire::Outcome::Refused(why), _)) => {
                keep(rep, Some(ahead), why);
            }
            Ok((crate::retire::Outcome::Kept | crate::retire::Outcome::Gone, _)) => {}
            Err(e) => keep(rep, Some(ahead), format!("{e:#}")),
        }
    }

    /// Takes tree `t` for retire attempt `attempt` (#505): publishes the claim, checks the fold
    /// of the log gives it to this attempt, resolves the stale spawn claims on it, and checks
    /// nothing came alive meanwhile. `Ok` holds the tree live here until dropped; `Err` says
    /// why not, after ending the claim if one was written.
    pub(crate) async fn claim_tree(
        &self,
        t: &str,
        attempt: DateTime<Utc>,
        marked: Option<&str>,
        os: &[String],
        after: Duration,
    ) -> Result<LiveRetire<'_>, &'static str> {
        self.claim_tree_for_request(t, attempt, marked, os, after, None)
            .await
    }

    pub(crate) async fn claim_tree_for_request(
        &self,
        t: &str,
        attempt: DateTime<Utc>,
        marked: Option<&str>,
        os: &[String],
        after: Duration,
        request: Option<&str>,
    ) -> Result<LiveRetire<'_>, &'static str> {
        let key = crate::state::worktree_key(&self.cfg.host, t);
        let live = LiveRetire::new(&self.retiring_live, key.clone(), attempt);
        // A destructive lease must never be acknowledged only by the local spool.
        let event = self.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: self.cfg.host.clone(),
            path: t.to_string(),
            by: self.cfg.host.clone(),
            at: attempt,
            agent: marked.map(str::to_string),
        }));
        let event = if let Some(id) = request {
            event.re(id)
        } else {
            event
        };
        if self.client.write_exclusive(&event).await.is_err() {
            // A lost response can still have committed this exact attempt on the hub.
            if self.client.state().await.is_ok_and(|s| {
                s.retiring.get(&key).is_some_and(|r| {
                    r.by == self.cfg.host && r.at == attempt && r.agent.as_deref() == marked
                })
            }) {
                self.end_retire(t, attempt, false).await;
            }
            return Err("hub did not accept the retire claim");
        }
        let event = event.into_event();
        let appended = { self.replica.lock().unwrap().append(&event).is_ok() };
        if !appended {
            self.end_retire(t, attempt, false).await;
            return Err("retire claim could not be recorded locally");
        }
        let mine = |s: &State| {
            s.retiring.get(&key).is_some_and(|r| {
                r.by == self.cfg.host && r.at == attempt && r.agent.as_deref() == marked
            }) && request.is_none_or(|id| {
                s.path_retires.get(id).is_some_and(|r|
                matches!(r.phase, crate::state::PathRetirePhase::Running { at } if at == attempt))
            })
        };
        let view = |what: &str| {
            self.view()
                .inspect_err(|e| eprintln!("agent-fleet host: retire of {t}: {what}: {e:#}"))
        };
        if !self.client.state().await.is_ok_and(|s| {
            mine(&s) && crate::retire::creation_proven(&s, &self.cfg.host, t).is_ok()
        }) || !view("its claim is unread").is_ok_and(|v| mine(&v.state))
        {
            self.end_retire(t, attempt, false).await;
            return Err("its retire claim was not taken");
        }
        // MAX is the explicit manual-retire mode. Its sole exempt occupant is the
        // agent the operator requested; all other occupants and in-flight spawns veto.
        if after == Duration::MAX {
            let owner = os.first().map(String::as_str).unwrap_or("");
            let valid = self.client.state().await.is_ok_and(|s| {
                mine(&s)
                    && crate::retire::creation_proven(&s, &self.cfg.host, t).is_ok()
                    && crate::retire::new_occupant(&s, &self.cfg.host, t, owner).is_none()
            });
            if !valid {
                self.end_retire(t, attempt, false).await;
                return Err("manual retire ownership or occupancy is unproven");
            }
            return Ok(live);
        }
        // A stale spawn record of an agent that is gone stops claiming the path: written now,
        // from the log as it is after the claim. A spawn still in flight keeps the tree.
        let stale = view("its stale claims are unread").map_or_else(
            |_| Vec::new(),
            |v| {
                stale_claims(
                    &v.state,
                    &self.cfg.host,
                    t,
                    marked,
                    after,
                    attempt,
                    Some(attempt),
                )
            },
        );
        for (id, agent) in stale {
            self.publish(
                self.presence(Known::SpawnResult(SpawnResult {
                    agent,
                    ok: false,
                    pane: None,
                    worktree: None,
                    error: Some("the agent is gone; its stale claim is resolved".into()),
                    detail: None,
                }))
                .re(&id),
            )
            .await;
        }
        let clear = view("its claims are unread").is_ok_and(|v| {
            mine(&v.state)
                && claims_on(&v.state, &self.cfg.host, t, marked).is_empty()
                && !came_alive(&v.state, &self.cfg.host, t, os, marked, attempt)
        });
        if !clear {
            self.end_retire(t, attempt, false).await;
            return Err("a spawn claims it, or its owner is not dead");
        }
        Ok(live)
    }

    /// Writes the end of this process's retire of `t` (attempt `at`), trying a few times: a
    /// write that fails is not left unnoticed. When all fail, the retire is no longer live here
    /// and `recover_retires` ends it on a later pass.
    pub(crate) async fn end_retire(&self, t: &str, at: DateTime<Utc>, done: bool) {
        for _ in 0..3 {
            let event = self.presence(Known::WorktreeRetireEnded(WorktreeRetireEnded {
                host: self.cfg.host.clone(),
                path: t.to_string(),
                done,
                at,
            }));
            if self.client.write_exclusive(&event).await.is_ok() {
                let event = event.into_event();
                if let Err(err) = self.replica.lock().unwrap().append(&event) {
                    eprintln!("agent-fleet host: retire end replica append: {err}");
                }
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        eprintln!(
            "agent-fleet host: the end of the retire of {t} was not written; a later pass ends it"
        );
    }

    /// The scan's recovery pass: ends the retires nothing runs (#505 review, B).
    async fn recover_pass(&self) {
        if let Ok(v) = self.view() {
            self.recover_retires(&v.state, Utc::now()).await;
        }
    }

    /// The view a scan reads: taken after its recovery pass, so the scan never reads a retire
    /// nothing runs.
    async fn scan_view(&self) -> Result<Arc<View>> {
        self.recover_pass().await;
        self.view()
    }

    /// Ends every retire this host started that nothing runs (`orphaned_retires`).
    async fn recover_retires(&self, state: &State, now: DateTime<Utc>) {
        let live = self
            .retiring_live
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for (path, at) in orphaned_retires(state, &self.cfg.host, &live, now) {
            self.end_retire(&path, at, false).await;
        }
    }

    /// What a kept extra tree still leaves behind (#442): its unpushed commits as a `git am`
    /// patch and its uncommitted work as a `git apply` one, under the stash root — the tree
    /// is never the only copy of either. The same two fixed filenames are rewritten each scan,
    /// so a long-kept tree never piles patches up. `None` when nothing wrote.
    fn kept_patches(&self, tree: &Path, repo: &str, ahead: Option<u64>) -> Option<String> {
        let ahead = ahead.or_else(|| {
            crate::worktree::git(tree, &["rev-list", "--count", "HEAD", "--not", "--remotes"])
                .and_then(|a| a.trim().parse::<u64>().ok())
        })?;
        let cfg = (Path::new(repo).join(".agent-fleet/fleet.toml").exists()
            || self
                .cfg
                .config_dir
                .as_deref()
                .is_some_and(|m| m.join("fleet.toml").exists()))
        .then(|| crate::spawn::load_in(Path::new(repo), self.cfg.config_dir.as_deref()))
        .and_then(|r| r.ok().map(|(c, _)| c));
        let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
        let patches = crate::retire::patches_dir(
            cfg.as_ref().and_then(|c| c.retire_patches.as_deref()),
            home.as_deref(),
            &self.cfg.data_dir,
        )
        .ok()?;
        let b = crate::retire::branch_of(tree);
        let name = if b.is_empty() {
            tree.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        } else {
            b.clone()
        };
        let mut wrote = Vec::new();
        if ahead > 0
            && let Ok(f) = crate::retire::stash_commits(tree, ahead, &patches, &name)
        {
            wrote.push(format!("{ahead} commit(s) in {}", f.display()));
        }
        let base = cfg.as_ref().map_or("origin/main", |c| c.base.as_str());
        if let Ok(found) = crate::retire::changes(tree, base, &b, false)
            && !found.is_empty()
            && let Ok(f) = crate::retire::save_patch(tree, &patches, &name, &found)
        {
            let fixed = patches.join(format!("{}-uncommitted.patch", name.replace('/', "-")));
            if std::fs::rename(&f, &fixed).is_ok() {
                wrote.push(format!("changes in {}", fixed.display()));
            } else {
                wrote.push(format!("changes in {}", f.display()));
            }
        }
        (!wrote.is_empty()).then(|| wrote.join(" and "))
    }

    /// A due sweep's retire of dead agents' own worktrees (#438), one `removed`/`kept` line
    /// per candidate in `made` (linked worktree → its repo). A tree goes only when the fleet
    /// made it — a spawn record or the marker names an owner — every owner is provably down
    /// past `after`, its commits are safe (`sweep::dead_tree`), and `open_in` finds only
    /// idle pane shells inside; those panes are then closed, uncommitted changes stashed as
    /// a patch under the data dir, and the tree removed. A stale spawn record of a gone
    /// agent still claiming the tree is resolved failed first, so it stops naming the path.
    async fn retire_dead(
        &self,
        reps: &mut BTreeMap<String, crate::sweep::Report>,
        made: &[(PathBuf, String)],
        after: Duration,
        floor: bool,
    ) {
        let state = match self.view() {
            Ok(v) => v.state.clone(),
            Err(e) => {
                eprintln!("agent-fleet host: dead worktrees skipped, no view: {e:#}");
                return;
            }
        };
        // The agents a spawn record ties to each tree on this host: `true` marks an answered
        // spawn's tree (the fleet made it); an in-flight request still claims the path and
        // its agent's death must be proved too.
        let mut owned: BTreeMap<String, (bool, Vec<String>)> = BTreeMap::new();
        for s in state.spawns.values() {
            if s.request.host != self.cfg.host || s.request.in_place {
                continue;
            }
            for (w, made_it) in [
                (s.request.worktree.as_deref(), false),
                (
                    s.result()
                        .filter(|r| r.ok)
                        .and_then(|r| r.worktree.as_deref()),
                    // `retire_target`'s rule: only a spawn that pinned no path made the tree.
                    s.request.worktree.is_none(),
                ),
            ]
            .into_iter()
            .filter_map(|(w, m)| w.map(|w| (w, m)))
            {
                let e = owned.entry(scan::real(w)).or_default();
                e.0 |= made_it;
                if !e.1.contains(&s.request.agent) {
                    e.1.push(s.request.agent.clone());
                }
            }
        }
        let mut cx = self.dead_scan(&state).await;
        let now = cx.now;
        let mut seen = HashSet::new();
        for (tree, repo) in made {
            let t = scan::real(&tree.to_string_lossy());
            if !seen.insert(t.clone()) || !tree.exists() {
                continue;
            }
            let marked = scan::marked_agent(&t);
            let (spawned, mut os) = owned.get(&t).cloned().unwrap_or_default();
            if let Some(a) = &marked
                && !os.contains(a)
            {
                os.push(a.clone());
            }
            if (!spawned && marked.is_none() && !scan::fleet_marked(&t, Some(repo)))
                || os.is_empty()
            {
                continue; // not the fleet's, or nobody it can prove dead
            }
            // A lead's tree is never the sweep's: leads retire only with --replace-lead.
            if os.iter().any(|o| {
                matches!(
                    state.roles.get(o).map(|r| r.level),
                    Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
                )
            }) {
                continue;
            }
            // An owner still up — or whose death nothing proves — keeps its tree silently:
            // no git, no lsof, no du on a live tree.
            let state_of = crate::tree::tree_of(&state, &os, now);
            if !matches!(state_of, crate::tree::Tree::Dead { .. }) {
                continue;
            }
            // The earliest moment the tree provably existed — the oldest claiming
            // spawn's landing (its request while in flight), or the spawn marker's
            // mtime when no spawn claims it.
            let born = state
                .spawns
                .values()
                .filter(|s| {
                    os.contains(&s.request.agent)
                        && (s
                            .request
                            .worktree
                            .as_deref()
                            .is_some_and(|w| scan::real(w) == t)
                            || s.result()
                                .and_then(|r| r.worktree.as_deref())
                                .is_some_and(|w| scan::real(w) == t))
                })
                .map(|s| s.answered().unwrap_or(s.since))
                .min()
                .or_else(|| {
                    scan::worktree_gitdir(&t)
                        .and_then(|g| std::fs::metadata(g.join(scan::SPAWN_MARK)).ok())
                        .and_then(|m| m.modified().ok())
                        .map(chrono::DateTime::<chrono::Utc>::from)
                });
            // The floor's 10 minutes and its unseen-process pass hold only for a tree whose own
            // filesystem is still short (#577): one with room keeps `dead_tree_after`.
            let floor = floor && crate::sweep::short_here(self.fs, tree);
            let claim = Candidacy {
                os,
                marked,
                tree: state_of,
                after: if floor {
                    crate::sweep::FLOOR_DOWN
                } else {
                    after
                },
                born,
                siblings: true,
                stash_kept: false,
                floor,
            };
            // Its lines are its owner's lead's (#456): the first owner a spawn record names.
            let lead = claim
                .os
                .iter()
                .find_map(|o| crate::spawn::find_spawn(&state, o).map(crate::spawn::lead_of))
                .unwrap_or_else(|| crate::event::COORDINATOR.into());
            let rep = reps.entry(lead).or_default();
            self.retire_tree(rep, &mut cx, tree, &t, repo, &claim).await;
        }
    }

    /// The extra worktrees `agent-trees.json` attributes to a retiring agent (#442): each one
    /// provably fleet-made — the marker names it, or it sits under the scratch roots an
    /// agent's own `git worktree add` lands in — retires under its own tree's guards
    /// (`retire_tree`): any process holding the tree blocks removal, its commits must sit on a remote
    /// or a merged or closed PR's tip, uncommitted work is stashed. What still cannot go keeps
    /// its work in patches and is reported, never silently dropped.
    async fn reap_extras(
        &self,
        rep: &mut crate::sweep::Report,
        attr: &crate::sweep::Attribution,
        live: &BTreeSet<String>,
        agent: &str,
    ) {
        let Some(trees) = attr.get(agent).filter(|t| !t.is_empty()) else {
            return;
        };
        let state = match self.view() {
            Ok(v) => v.state.clone(),
            Err(e) => {
                eprintln!("agent-fleet host: extra worktrees skipped, no view: {e:#}");
                return;
            }
        };
        // A lead's trees are never the sweep's, extras included: leads retire only with
        // --replace-lead, and that retire then takes them.
        if matches!(
            state.roles.get(agent).map(|r| r.level),
            Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
        ) {
            return;
        }
        let mut cx = self.dead_scan(&state).await;
        // A spawn's own tree is its own retire's, never an extra's.
        let spawned: HashSet<String> = state
            .spawns
            .values()
            .filter_map(|s| s.result()?.worktree.as_deref().map(scan::real))
            .collect();
        let mut roots: Vec<PathBuf> = vec![PathBuf::from(format!(
            "/tmp/claude-{}",
            // SAFETY: getuid only reads the process's real user id.
            unsafe { libc::getuid() }
        ))];
        roots.extend(agent_tree_roots());
        // The trees below are canonicalized; the roots must be too — on macOS `/tmp` is a
        // symlink and a bare `starts_with` would never match.
        for r in &mut roots {
            *r = std::fs::canonicalize(&r).unwrap_or_else(|_| r.clone());
        }
        for p in trees {
            let tree = std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(p));
            let t = tree.to_string_lossy().into_owned();
            if !tree.exists() {
                continue;
            }
            let marked = scan::marked_agent(&t);
            // Another agent's marked tree is its own retire's to take.
            if marked.as_deref().is_some_and(|a| a != agent) {
                continue;
            }
            if attr
                .iter()
                .any(|(a, s)| a != agent && live.contains(a) && s.contains(p))
            {
                rep.kept.push((t, 0, "a live agent uses it too".into()));
                continue;
            }
            if spawned.contains(&t) {
                continue;
            }
            // Only a proven fleet-made extra goes: the marker names this agent — it was
            // written only under `made_while_up`'s proof — or an unmarked record passes the
            // same check here: inside the scratch roots it could only have come from, and
            // made while the agent was up. Anything else stays.
            let under_roots = roots.iter().any(|r| tree.starts_with(r));
            let fleet_made = marked.as_deref() == Some(agent)
                || (under_roots && crate::sweep::made_while_up(&state, agent, &t, cx.now));
            if !fleet_made {
                let why = if under_roots {
                    "unproven: unmarked and not made while it was up"
                } else {
                    "unproven: outside the scratch roots and unmarked"
                };
                rep.kept.push((t, 0, why.into()));
                continue;
            }
            let born = crate::sweep::made_at(&t).map(chrono::DateTime::<chrono::Utc>::from);
            let repo = crate::retire::main_of(&tree).unwrap_or_else(|| tree.clone());
            let repo = repo.to_string_lossy().into_owned();
            // The retire itself is the down proof: `gone` already filtered the agent as
            // gone for good, so the tree's own guards alone decide.
            let state_of = match crate::tree::tree_of(&state, &[agent.to_string()], cx.now) {
                t @ crate::tree::Tree::Dead { .. } => t,
                // Nothing proves a down: the retire record is the proof, dead as of now.
                _ => crate::tree::Tree::Dead { since: cx.now },
            };
            let claim = Candidacy {
                os: vec![agent.to_string()],
                marked,
                tree: state_of,
                after: Duration::ZERO,
                born,
                siblings: false,
                stash_kept: true,
                floor: false,
            };
            self.retire_tree(rep, &mut cx, &tree, &t, &repo, &claim)
                .await;
        }
    }

    pub(crate) fn invalidate_environments(&self) {
        let mut ready = self.environments.lock().unwrap();
        self.connection.fetch_add(1, Ordering::AcqRel);
        ready.clear();
    }

    /// A successful spawn no longer has a Running phase. Its attempt is retained
    /// in spawn_started, including after the hub state crosses the wire.
    pub(crate) fn confirmed_spawn<'a>(
        &self,
        state: &'a State,
        session: &crate::opencode::SessionInfo,
        birth: &crate::state::Agent,
    ) -> Result<&'a SpawnRequested> {
        let meta = session.fleet.as_ref().context("missing Fleet metadata")?;
        let (spawn, original) = match &meta.rotated_from {
            None => (
                meta.spawn.clone().context("missing spawn")?,
                session.id.clone(),
            ),
            Some(_) => crate::rotate::original_spawn(
                self.cfg
                    .config_dir
                    .as_deref()
                    .context("missing rotation directory")?,
                session,
                &birth.life,
            )?,
        };
        let record = state.spawns.get(&spawn).context("unknown spawn")?;
        let r = &record.request;
        let answer = record.result().context("unconfirmed spawn")?;
        let run = state
            .spawn_started
            .get(&spawn)
            .context("missing spawn attempt")?;
        if !answer.ok
            || r.agent != meta.agent
            || r.host != meta.host
            || r.name != meta.name
            || r.session != meta.server
            || answer.agent != r.agent
            || meta.run.as_deref() != Some(&run.run)
            || crate::spawn::session_id(&spawn) != original
            || answer.pane.as_deref() != Some(&original)
            || answer.worktree.as_deref().map(Path::new) != Some(session.directory.as_path())
            || std::fs::canonicalize(&session.directory)? != session.directory
        {
            bail!("spawn identity or worktree changed");
        }
        Ok(r)
    }

    /// Rune persists the session, but its process owns the environment. Rebuild
    /// it from the local profile, never from server-provided variables or paths.
    pub(crate) async fn ensure_environment(
        &self,
        session: &crate::opencode::SessionInfo,
        generation: &str,
    ) -> Result<()> {
        let meta = session.fleet.as_ref().context("missing Fleet metadata")?;
        if session.archived
            || meta.host != self.cfg.host
            || meta.server != self.cfg.session
            || meta.instance != self.cfg.oc.instance
            || meta.agent != self.agent_id(&meta.name)
            || generation.is_empty()
        {
            bail!("session identity mismatch");
        }
        if let Some((previous, bound)) = self.environments.lock().unwrap().get(&session.id)
            && previous == generation
        {
            let expected = bound.fleet.as_ref().context("unbound session")?;
            if bound.directory != session.directory
                || bound.permissions != session.permissions
                || bound.agent != session.agent
                || expected.agent != meta.agent
                || expected.spawn != meta.spawn
                || expected.run != meta.run
                || expected.rotated_from != meta.rotated_from
            {
                bail!("session identity changed after recovery");
            }
            return Ok(());
        }
        // Manual attachments retain their existing environment unchanged.
        if meta.spawn.is_none() && meta.run.is_none() && meta.rotated_from.is_none() {
            return Ok(());
        }
        let connection = self.connection.load(Ordering::Acquire);
        let state = self.client.state().await?;
        let birth = state
            .agents
            .get(&meta.agent)
            .context("agent no longer present")?;
        if birth.session != generation
            || birth.host != self.cfg.host
            || birth.pane.as_deref() != Some(&session.id)
        {
            bail!("generation changed");
        }
        let r = self.confirmed_spawn(&state, session, birth)?;
        let checkout = self
            .cfg
            .checkouts_now()?
            .remove(&r.repo)
            .ok_or_else(|| crate::spawn::no_checkout(&r.repo))?;
        let (_, profile) =
            crate::spawn::host_profile(&checkout, self.cfg.config_dir.as_deref(), r)?;
        let rules = crate::spawn::v2_permissions(
            profile.browser,
            profile
                .permissions
                .as_ref()
                .map(serde_json::to_value)
                .transpose()?,
        )?;
        if profile.kind != "opencode"
            || !profile.unset_env.is_empty()
            || session.agent.as_deref() != Some(profile.agent.as_deref().unwrap_or("build"))
            || rules != session.permissions
        {
            bail!("agent or permission profile changed");
        }
        let env = crate::spawn::session_environment(
            self,
            r,
            &session.id,
            &session.directory,
            profile.env,
        )?;
        let live = self
            .cfg
            .oc
            .get(&session.id)
            .await?
            .context("session disappeared")?;
        if live.archived
            || live.fleet != session.fleet
            || live.directory != session.directory
            || live.permissions != rules
            || live.agent != session.agent
        {
            bail!("session changed during environment recovery");
        }
        if self.connection.load(Ordering::Acquire) != connection
            || !self
                .client
                .state()
                .await?
                .agents
                .get(&meta.agent)
                .is_some_and(|a| {
                    a.session == generation
                        && a.pane.as_deref() == Some(&session.id)
                        && a.life == birth.life
                })
        {
            bail!("generation changed during recovery");
        }
        self.cfg.oc.set_env(&session.id, env).await?;
        let mut ready = self.environments.lock().unwrap();
        if self.connection.load(Ordering::Acquire) != connection {
            bail!("OpenCode reconnected during environment recovery");
        }
        ready.insert(session.id.clone(), (generation.to_owned(), live));
        Ok(())
    }

    /// Reconcile only sessions owned by this host. An incomplete list, a failed
    /// lookup or a failed status read never proves that an agent disappeared.
    async fn inventory(self: &Arc<Self>) -> Result<Vec<(String, u64)>> {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let asked = Instant::now();
        let hub = self
            .client
            .state()
            .await
            .ok()
            .or_else(|| self.view().ok().map(|v| v.state.clone()));
        let sessions = self.cfg.oc.list().await?;
        let listed: HashSet<String> = sessions.iter().map(|s| s.id.clone()).collect();
        self.environments
            .lock()
            .unwrap()
            .retain(|id, _| listed.contains(id));
        let mut rows = Vec::new();
        for session in sessions {
            let Some(meta) = session.fleet.as_ref() else {
                continue;
            };
            if meta.host != self.cfg.host
                || meta.server != self.cfg.session
                || meta.agent != self.agent_id(&meta.name)
                || session.archived
            {
                continue;
            }
            let registered = hub
                .as_ref()
                .and_then(|h| h.agents.get(&meta.agent))
                .is_some_and(|agent| agent.pane.as_deref() == Some(session.id.as_str()));
            if registered
                && let Some(birth) = hub.as_ref().and_then(|s| s.agents.get(&meta.agent))
                && let Err(err) = self.ensure_environment(&session, &birth.session).await
            {
                eprintln!(
                    "agent-fleet host: cannot restore environment for {}: {err}",
                    session.id
                );
                continue;
            }
            if !registered {
                // Creation alone is not presence. Bind the first generation to the
                // recorded spawn and its actual brief before publishing agent.up.
                let Some(spawn) = meta.spawn.as_deref() else {
                    continue;
                };
                let valid_spawn = hub
                    .as_ref()
                    .and_then(|h| h.spawns.get(spawn))
                    .is_some_and(|s| s.request.agent == meta.agent && s.request.host == meta.host);
                if !valid_spawn {
                    continue;
                }
                let brief = crate::spawn::brief_id(spawn);
                if self.cfg.oc.turn_proven(&session.id, &brief).await != Ok(true) {
                    continue;
                }
            }
            let state = match self.cfg.oc.status(&session.id).await {
                Ok(crate::opencode::Status::Idle) => "idle",
                Ok(crate::opencode::Status::Working) => "working",
                Ok(crate::opencode::Status::Blocked(_)) => "blocked",
                Err(err) => {
                    eprintln!("agent-fleet host: status {} unknown: {err}", session.id);
                    continue;
                }
            };
            let info = json!({"name":meta.name,"agent":session.agent,
                "agent_status":state,"agent_session":{"value":session.id}});
            rows.push((session.id, info));
        }
        let mut known: Vec<_> = self
            .panes
            .read()
            .agents()
            .map(|(id, l)| (id.clone(), l.epoch, l.agent.clone()))
            .collect();
        // A session may have been closed while this host was offline. Only a
        // hub-confirmed birth in our namespace can supply the missing generation.
        let mut recovery = HashMap::new();
        if let Some(snapshot) = hub.as_ref() {
            let prefix = self.agent_id("");
            for (agent, birth) in snapshot.agents.iter() {
                let Some(id) = birth.pane.as_deref() else {
                    continue;
                };
                if birth.host != self.cfg.host
                    || !agent.starts_with(&prefix)
                    || !id.starts_with("ses_")
                    || birth.session.is_empty()
                    || listed.contains(id)
                    || known.iter().any(|(known, _, _)| known == id)
                {
                    continue;
                }
                let epoch = self.next_epoch.fetch_add(1, Ordering::Relaxed);
                recovery.insert(
                    id.to_owned(),
                    Local {
                        agent: agent.clone(),
                        epoch,
                        session: birth.session.clone(),
                        state: birth.state,
                        working: 0,
                        seen: report,
                        name: agent.strip_prefix(&prefix).map(str::to_owned),
                    },
                );
                known.push((id.to_owned(), epoch, agent.clone()));
            }
        }
        let mut ended = Vec::new();
        for (id, epoch, agent) in known {
            if listed.contains(&id) {
                continue;
            }
            // A successful explicit 404 or an archived session is proof; an error,
            // a filtered or foreign session is not.
            match self.cfg.oc.get(&id).await {
                Ok(None) => ended.push((id, epoch)),
                Ok(Some(info))
                    if info.archived
                        && info.fleet.as_ref().is_some_and(|m| {
                            m.instance == self.cfg.oc.instance
                                && m.server == self.cfg.session
                                && m.host == self.cfg.host
                                && m.agent == agent
                                && self.agent_id(&m.name) == agent
                        })
                        && self.cfg.oc.status(&id).await.is_ok_and(|s| s.stopped()) =>
                {
                    ended.push((id, epoch))
                }
                Ok(Some(_)) | Err(_) => {}
            }
        }
        let mut watch = Vec::new();
        {
            let mut write = self.panes.write().await;
            for (id, info) in rows {
                let epoch = self
                    .agent_listed_ordered(&id, &info, hub.as_ref(), asked, report, &mut write)
                    .await;
                watch.push((id, epoch));
            }
        }
        for (id, epoch) in ended {
            if let Some(local) = recovery.remove(&id) {
                let mut write = self.panes.write().await;
                if write.running(&id).is_some()
                    || !self.client.state().await.is_ok_and(|s| {
                        s.agents.get(&local.agent).is_some_and(|birth| {
                            birth.session == local.session && birth.pane.as_deref() == Some(&id)
                        })
                    })
                    || !write.apply(&id, PaneMove::Detected(local))
                {
                    continue;
                }
            }
            self.agent_down_of(&id, Some(epoch), "OpenCode session archived or deleted")
                .await;
        }
        Ok(watch)
    }

    /// Read through the captured watermark before advancing the per-session cursor.
    /// `/api/event` only wakes this reconciliation; it is not a durable source.
    async fn reconcile_oc_log(
        &self,
        pane: &str,
        epoch: u64,
        cursors: &crate::opencode::CursorStore,
    ) -> Result<()> {
        let after = cursors.get(&self.cfg.oc.server, pane)?;
        let mut stream = self.cfg.oc.log(pane, after, false).await?;
        let mut last = after;
        let mut compactions = Vec::new();
        let mut synced = false;
        let watermark_key = format!("opencode.watermark/{}/{pane}", self.cfg.oc.server);
        while let Some(event) = stream.next().await {
            let event = event?;
            if event["type"] == "log.synced" {
                if event["aggregateID"].as_str() != Some(pane) {
                    bail!("session log synchronization identity mismatch");
                }
                // Rune may advance the aggregate sequence without persisting
                // event payloads. A watermark is not a replay cursor: keep the
                // last actually observed event and reconcile live state below.
                if let Some(seq) = event["seq"].as_u64() {
                    if last.is_some_and(|prev| seq < prev) {
                        bail!("session log watermark regressed");
                    }
                    if last != after && last != Some(seq) {
                        bail!("session log watermark disagrees with received events");
                    }
                    let replica = self.replica.lock().unwrap();
                    let previous = replica
                        .meta(&watermark_key)?
                        .map(|value| value.parse::<u64>())
                        .transpose()?;
                    if previous.is_some_and(|value| seq < value) {
                        bail!("session log watermark regressed");
                    }
                    if previous != Some(seq) {
                        replica.set_meta(&watermark_key, &seq.to_string())?;
                    }
                }
                synced = true;
                break;
            }
            if event
                .pointer("/durable/aggregateID")
                .and_then(Value::as_str)
                != Some(pane)
                || event.pointer("/data/sessionID").and_then(Value::as_str) != Some(pane)
            {
                bail!("session log identity mismatch");
            }
            let seq = event
                .pointer("/durable/seq")
                .and_then(Value::as_u64)
                .context("session log event without sequence")?;
            if last.is_some_and(|prev| seq <= prev) {
                bail!("session log sequence is not increasing");
            }
            if let Some(kind) = match event["type"].as_str() {
                Some("session.compaction.ended") => Some("compacted"),
                Some("session.compaction.failed") => Some("compaction_failed"),
                _ => None,
            } {
                let source = event["id"]
                    .as_str()
                    .context("compaction without event ID")?;
                let created = event["created"]
                    .as_f64()
                    .context("compaction without timestamp")?;
                compactions.push((source.to_owned(), kind, created as i64));
            }
            last = Some(seq);
        }
        if !synced {
            bail!("session log ended before synchronization");
        }
        // Recheck all three independently after reconnect; empty inbox is not delivery.
        let _ = self.cfg.oc.inbox(pane).await?;
        let state = match self.cfg.oc.status(pane).await? {
            crate::opencode::Status::Idle => AgentState::Idle,
            crate::opencode::Status::Working => AgentState::Working,
            crate::opencode::Status::Blocked(_) => AgentState::Blocked,
        };
        if !self.current(pane, epoch) {
            return Ok(());
        }
        if !self.observe(pane, epoch, state).await {
            bail!("session status was not durably recorded");
        }
        let local = self.panes.read().running(pane).cloned();
        let Some(local) = local.filter(|l| l.epoch == epoch) else {
            return Ok(());
        };
        let recorded = self
            .view()?
            .state
            .agents
            .get(&local.agent)
            .is_some_and(|agent| {
                agent.pane.as_deref() == Some(pane)
                    && agent.session == local.session
                    && agent.state == state
            });
        if !recorded {
            bail!("session status is not in the replica");
        }
        // On reconnect a completion can be missing from the live plugin. Never
        // re-apply an earlier generation's events or replay transient start signals.
        for (source, kind, created) in compactions {
            let view = self.view()?;
            let Some(birth) = view.state.agents.get(&local.agent) else {
                return Ok(());
            };
            if birth.session != local.session || !self.current(pane, epoch) {
                return Ok(());
            }
            let Some(ts) = chrono::DateTime::from_timestamp_millis(created) else {
                bail!("invalid compaction timestamp");
            };
            if ts < birth.since {
                continue;
            }
            let payload = json!({"signal":kind, "source_id":source}).to_string();
            let mut signal = crate::signal::session_event(
                &view.state,
                pane,
                &self.cfg.host,
                &self.cfg.session,
                &local.agent,
                &self.cfg.session,
                &payload,
            )?
            .context("ambiguous compaction owner")?;
            signal.ts = ts;
            self.client.write_unspooled(&signal).await?;
        }
        if let Some(last) = last {
            cursors.advance(&self.cfg.oc.server, pane, last)?;
        }
        Ok(())
    }

    /// Publishes a state change, then records it: a waiter that sees the record can rely on the
    /// event being in the log.
    async fn observe(&self, pane: &str, epoch: u64, state: AgentState) -> bool {
        self.observe_from(pane, epoch, None, state).await
    }

    /// `observe`; a screen verdict names the `was` it was reached from and is dropped when the
    /// pane has moved on while the screen was read.
    async fn observe_from(
        &self,
        pane: &str,
        epoch: u64,
        was: Option<AgentState>,
        state: AgentState,
    ) -> bool {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        let Some(l) = write.running(pane) else {
            return false;
        };
        if l.epoch != epoch || was.is_some_and(|w| w != l.state) {
            return false;
        }
        if l.state == state {
            return true;
        }
        let logged = self
            .publish(self.presence(Known::AgentState(AgentStateChanged {
                session: Some(l.session.clone()),
                agent: l.agent.clone(),
                state,
            })))
            .await;
        if !logged {
            return false;
        }
        write.apply(
            pane,
            PaneMove::Status {
                epoch,
                state,
                logged,
                seen: report,
            },
        );
        drop(write);
        self.wake.notify_one();
        true
    }

    /// Reconnect independently of replica sync and mail delivery.
    async fn presence_loop(self: Arc<Self>) {
        let mut wait = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            if let Err(err) = self.presence_once().await {
                self.invalidate_environments();
                bump(&self.n.opencode_errors);
                eprintln!("agent-fleet host: presence: {err:#}; again in {wait:?}");
            }
            if started.elapsed() > Duration::from_secs(60) {
                wait = Duration::from_secs(1);
            }
            tokio::time::sleep(wait).await;
            wait = backoff(wait);
        }
    }

    async fn presence_once(self: &Arc<Self>) -> Result<()> {
        self.cfg.oc.ping().await?;
        let cursors = crate::opencode::CursorStore::open(&self.cfg.data_dir)?;
        // Subscribe before inventory so a change during the snapshot wakes a second pass.
        let mut events = self.cfg.oc.events().await?;
        self.invalidate_environments();
        loop {
            for (pane, epoch) in self.inventory().await? {
                if let Err(err) = self.reconcile_oc_log(&pane, epoch, &cursors).await {
                    eprintln!("agent-fleet host: session {pane} reconciliation: {err:#}");
                }
            }
            // Token deltas from all server sessions share this stream. They must
            // neither trigger a fleet-wide scan nor postpone the periodic snapshot.
            let next_change = async {
                while let Some(event) = events.next().await {
                    let event = event?;
                    // Discovery needs a snapshot; changes to unrelated sessions do not.
                    if matches!(event, crate::opencode::OcEvent::Created(_))
                        || crate::opencode::event_session(&event)
                            .is_some_and(|id| self.panes.read().running(id).is_some())
                    {
                        return Ok(());
                    }
                }
                bail!("OpenCode event stream ended")
            };
            tokio::select! {
                result = next_change => result?,
                _ = self.presence_wake.notified() => {},
                _ = tokio::time::sleep(Duration::from_secs(30)) => {},
            }
        }
    }

    async fn health_loop(self: Arc<Self>) {
        // First report once the inventory has had a moment, then every minute.
        let start = tokio::time::Instant::now() + Duration::from_secs(5);
        let every = Duration::from_secs(crate::stats::HEALTH_EVERY_S as u64);
        let mut tick = tokio::time::interval_at(start, every);
        let mut disk: Option<(u64, u64, DateTime<Utc>)> = None;
        let breakdown = Arc::new(Mutex::new(None::<(DateTime<Utc>, Vec<DiskEntry>)>));
        let breakdown_running = Arc::new(AtomicBool::new(false));
        let sizes = Arc::new(Mutex::new(Sizes::new()));
        let mut breakdown_sampled: Option<Instant> = None;
        loop {
            tick.tick().await;
            // Use a registered checkout's filesystem, falling back to the host data volume.
            // Re-read the registry: checkouts can be connected while the host is running.
            let worktree_volume = self
                .cfg
                .checkouts_now()
                .ok()
                .and_then(|c| c.into_values().find(|p| plain_directory(p)))
                .or_else(|| {
                    self.cfg
                        .repos
                        .iter()
                        .map(PathBuf::from)
                        .find(|p| plain_directory(p))
                })
                .unwrap_or_else(|| self.cfg.data_dir.clone());
            match rustix::fs::statvfs(&worktree_volume) {
                Ok(s) => {
                    disk = Some((s.f_bavail * s.f_frsize, s.f_blocks * s.f_frsize, Utc::now()));
                }
                Err(err) => eprintln!("agent-fleet host: statvfs: {err}"),
            }
            if breakdown_sampled.is_none_or(|t| t.elapsed() >= DUST_EVERY)
                && !breakdown_running.swap(true, Ordering::Relaxed)
            {
                breakdown_sampled = Some(Instant::now());
                let cache = breakdown.clone();
                let running = breakdown_running.clone();
                let volume = worktree_volume.clone();
                let checkouts = self
                    .cfg
                    .checkouts_now()
                    .map(|c| c.into_values().collect())
                    .unwrap_or_default();
                let ios = self.cfg.ios();
                let sizes = sizes.clone();
                let host = self.clone();
                tokio::spawn(async move {
                    let cache_agents = host
                        .view()
                        .map(|v| crate::cache::spawn_names(&v.state, &host.cfg.host))
                        .unwrap_or_default();
                    let mut known = std::mem::take(&mut *sizes.lock().unwrap());
                    let entries =
                        dust_breakdown(volume, checkouts, ios, &cache_agents, &mut known).await;
                    *sizes.lock().unwrap() = known;
                    if !entries.is_empty() {
                        *cache.lock().unwrap() = Some((Utc::now(), entries));
                    }
                    running.store(false, Ordering::Relaxed);
                });
            }
            let Some((disk_free, disk_total, sampled_at)) = disk else {
                continue;
            };
            let cached = breakdown.lock().unwrap().clone();
            let agents = self.panes.read().agents().count() as u32;
            let behind_since = self.behind_since();
            let checkouts = self.cfg.checkouts_now().unwrap_or_default();
            let repos = checkouts.keys().cloned().collect();
            let claude_untrusted = directories::BaseDirs::new().map(|b| {
                crate::spawn::claude_untrusted(
                    &checkouts,
                    self.cfg.config_dir.as_deref(),
                    b.home_dir(),
                    |v| std::env::var_os(v),
                )
            });
            self.publish(self.presence(Known::HostHealth(Box::new(HostHealth {
                host: self.cfg.host.clone(),
                disk_free,
                disk_total,
                agents,
                machine: Some(crate::stats::machine_usage()),
                disk: Some(DiskReport {
                    sampled_at,
                    breakdown_at: cached.as_ref().map(|(ts, _)| *ts),
                    breakdown: cached.map(|(_, entries)| entries).unwrap_or_default(),
                }),
                repos,
                claude_untrusted,
                stats: Some(self.stats()),
                commit: crate::update::COMMIT.map(str::to_string),
                behind_since,
            }))))
            .await;
        }
    }

    /// Every `SCAN_EVERY`: each agent's process tree cost, and every worktree of the repositories
    /// agents work in, sent when it changed.
    async fn scan_loop(self: Arc<Self>) {
        // agent → (cpu ms so far, when sampled); CPU % needs two samples.
        let mut prev: HashMap<String, (u64, Instant)> = HashMap::new();
        let mut hogwatch = crate::hog::Watch::default();
        let mut clones = CloneScan::default();
        let mut sweeps = Sweeps::load(&self.cfg.data_dir);
        let mut quotas = Quotas::default();
        let mut rotate_cfg_warned = false;
        let start = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut tick = tokio::time::interval_at(start, SCAN_EVERY);
        let mut qt = tokio::time::interval_at(start, QUOTA_EVERY);
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if let Err(err) = self.scan_once(&mut prev, &mut hogwatch, &mut clones, &mut sweeps).await {
                        bump(&self.n.opencode_errors);
                        eprintln!("agent-fleet host: scan: {err:#}");
                    }
                }
                _ = qt.tick() => {
                    self.quota_once(&mut quotas).await;
                    self.rotate_once(&mut rotate_cfg_warned).await;
                }
            }
        }
    }

    /// Publish one program's quota when it changed (or always, for a probe whose `read_at` is
    /// itself the freshness signal), and track sources missing once per host run.
    async fn publish_quota(
        &self,
        q: &mut Quotas,
        kind: &str,
        quota: Option<AgentQuota>,
        always: bool,
    ) {
        match quota {
            Some(quota) => {
                q.missing.remove(kind);
                let new = always
                    || q.published
                        .get(kind)
                        .is_none_or(|was| crate::quota::changed(was, &quota));
                if new
                    && self
                        .publish(self.presence(Known::AgentQuota(quota.clone())))
                        .await
                {
                    q.published.insert(kind.to_string(), quota);
                }
            }
            None => {
                if q.missing.insert(kind.to_string()) {
                    eprintln!("agent-fleet host: no {kind} quota source on this machine");
                }
            }
        }
    }

    /// A `Failed` file whose attempt the fleet record still holds as `Rotating` lost its
    /// `rotate.failed` (refused, lost, or a crash before the report). Until it folds, `doctor`
    /// never shows the failure, so the host says it again; a repeat folds to nothing. The
    /// record's `Rotating` names the agent, so a role move never misattributes it.
    async fn republish_unheard_failure(&self, local: &crate::rotate::Rotation) {
        let crate::rotate::Rotation::Failed {
            attempt,
            session,
            reason,
            at_shell,
            ..
        } = local
        else {
            return;
        };
        let Ok(view) = self.view() else {
            return;
        };
        let Some(agent) = view.state.rotations.iter().find_map(|(agent, r)| {
            matches!(r, crate::state::Rotation::Rotating { session: s, attempt: a, .. }
                if s == session && a <= attempt)
            .then(|| agent.clone())
        }) else {
            return;
        };
        let fact = self.presence(Known::RotateFailed(crate::event::RotateFailed {
            agent: agent.clone(),
            reason: reason.clone(),
            session: Some(session.clone()),
            attempt: Some(*attempt),
            at_shell: Some(*at_shell),
        }));
        if !self.publish(fact).await {
            eprintln!("agent-fleet host: publish the unheard rotate.failed again failed");
            return;
        }
        // Its tells may have been lost with it: a duplicate tell is better than none.
        let text = format!(
            "coordinator rotation of {agent} attempt {attempt} failed: {reason}; the failure was not on the fleet record until now"
        );
        for to in crate::rotate::failure_recipients(&view.state, *at_shell) {
            if !self
                .tell_ref(to, "BLOCKED", "coordinator-rotate", text.clone())
                .await
            {
                eprintln!("agent-fleet host: the unheard rotation failure was not told");
            }
        }
    }

    /// Every `QUOTA_EVERY`: nudge the root coordinator on this host to rotate when it is due
    /// (`rotate::due_v2`): its OpenCode context reached the machine fleet.toml's
    /// `[coordinator] rotate_at_tokens`, or it was compacted 3 times this incarnation and its turn
    /// is over (#458). Never while a rotation is in flight.
    async fn rotate_once(&self, cfg_warned: &mut bool) {
        let Some(dir) = self.cfg.config_dir.as_deref() else {
            return;
        };
        // The durable request survives both the originating session and host restarts.
        match crate::rotate::read_job(dir) {
            Ok(Some(job))
                if !job.completed
                    && job.host == self.cfg.host
                    && job.server == self.cfg.session =>
            {
                let run = async {
                    let checkout = self
                        .cfg
                        .checkouts_now()?
                        .remove(&job.spawn.repo)
                        .ok_or_else(|| crate::spawn::no_checkout(&job.spawn.repo))?;
                    let (_, profile) =
                        crate::spawn::host_profile(&checkout, Some(dir), &job.spawn)?;
                    if !profile.unset_env.is_empty() {
                        anyhow::bail!("profile requires unsupported unset_env");
                    }
                    let profile_model = profile
                        .model
                        .as_deref()
                        .map(|value| -> Result<crate::opencode::ModelRef> {
                            let (model, variant) = value
                                .split_once('#')
                                .map_or((value, None), |(m, v)| (m, Some(v.to_owned())));
                            let (provider, id) = model
                                .split_once('/')
                                .context("model must be provider/model[#variant]")?;
                            if provider.is_empty()
                                || id.is_empty()
                                || variant.as_deref() == Some("")
                            {
                                anyhow::bail!("model must be provider/model[#variant]");
                            }
                            Ok(crate::opencode::ModelRef {
                                provider: provider.into(),
                                id: id.into(),
                                variant,
                            })
                        })
                        .transpose()?;
                    let mut environment = profile.env;
                    if let Some(home) =
                        directories::BaseDirs::new().map(|d| d.home_dir().to_path_buf())
                    {
                        for value in environment.values_mut() {
                            if value == "~" {
                                *value = home.to_string_lossy().into_owned();
                            } else if let Some(rest) = value.strip_prefix("~/") {
                                *value = home.join(rest).to_string_lossy().into_owned();
                            }
                        }
                    }
                    let result = crate::rotate::rotate_v2(crate::rotate::V2RotationRequest {
                        oc: &self.cfg.oc,
                        client: &self.client,
                        actor: self.actor(),
                        project: &job.project,
                        session_project: &crate::spawn::task_project(&job.spawn.repo),
                        data_dir: &self.cfg.data_dir,
                        config_dir: dir,
                        attempt: job.attempt,
                        agent: &job.agent,
                        old_session: &job.old_session,
                        old_generation: &job.old_generation,
                        environment,
                        profile_model,
                        brief: &job.brief,
                        timeout: Duration::ZERO,
                    })
                    .await?;
                    crate::rotate::complete_job(dir, &job).await?;
                    eprintln!(
                        "agent-fleet host: coordinator rotated to {}",
                        result.session
                    );
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    eprintln!("agent-fleet host: rotation pending: {err:#}");
                }
                return;
            }
            Ok(_) => {}
            Err(err) => {
                eprintln!("agent-fleet host: read rotation request: {err:#}");
                return;
            }
        }
        let threshold = match crate::setup::coordinator_rotate_at_tokens(dir) {
            Ok(t) => t,
            Err(err) => {
                if !*cfg_warned {
                    eprintln!("agent-fleet host: [coordinator] rotate_at_tokens: {err:#}");
                    *cfg_warned = true;
                }
                None
            }
        };
        let local = match crate::rotate::read_rotation(dir).await {
            Ok(local) => local,
            Err(err) => {
                eprintln!("agent-fleet host: read the coordinator rotation: {err:#}");
                return;
            }
        };
        self.republish_unheard_failure(&local).await;
        if matches!(&local, crate::rotate::Rotation::Rotating { .. }) {
            // A new presence generation alone does not prove that the replacement
            // accepted its brief; leave recovery to the verified handoff path.
            return;
        }
        let stale_incarnation = match &local {
            crate::rotate::Rotation::Nudged { session, .. }
            | crate::rotate::Rotation::Failed { session, .. }
            | crate::rotate::Rotation::Done {
                session,
                new_session: None,
                ..
            } => Some(session.clone()),
            _ => None,
        };
        if let Some(rotated) = stale_incarnation
            && let Ok(view) = self.view()
            && let Some(current) = self.local_coordinator_session(&view)
            && current != *rotated
        {
            let event = crate::rotate::RotationEvent::NewIncarnation { session: current };
            match crate::rotate::update_rotation(dir, &event).await {
                Ok(_) => {}
                Err(err) => {
                    eprintln!("agent-fleet host: reset the stale coordinator rotation: {err:#}");
                    return;
                }
            }
        }
        let Ok(view) = self.view() else { return };
        let Some(coord) = view.state.coordinator() else {
            return;
        };
        let Some(agent) = view.state.agents.get(coord) else {
            return;
        };
        if agent.host != self.cfg.host {
            return;
        }
        let Some(session_id) = agent.pane.as_deref() else {
            return;
        };
        let Some(generation) = view.state.session_of(coord) else {
            return;
        };
        let (coord, session_id) = (coord.to_owned(), session_id.to_owned());
        let info = match self.cfg.oc.get(&session_id).await {
            Ok(Some(info)) => info,
            _ => return,
        };
        if info.archived
            || !info.fleet.as_ref().is_some_and(|fleet| {
                fleet.instance == self.cfg.oc.instance
                    && fleet.server == self.cfg.oc.server
                    && fleet.host == self.cfg.host
                    && fleet.agent == coord
            })
        {
            return;
        }
        let usage = match crate::rotate::v2_usage(&self.cfg.oc, &session_id).await {
            Ok(usage) => usage,
            Err(err) => {
                eprintln!("agent-fleet host: coordinator context unavailable: {err:#}");
                return;
            }
        };
        let idle = match self.cfg.oc.status(&session_id).await {
            Ok(status) => matches!(status, crate::opencode::Status::Idle),
            Err(err) => {
                eprintln!("agent-fleet host: coordinator status unavailable: {err:#}");
                return;
            }
        };
        let Ok(view) = self.view() else { return };
        if view.state.coordinator() != Some(coord.as_str())
            || view.state.session_of(&coord).as_deref() != Some(generation.as_str())
            || view
                .state
                .agents
                .get(&coord)
                .and_then(|a| a.pane.as_deref())
                != Some(session_id.as_str())
        {
            return;
        }
        let Ok(local) = crate::rotate::read_rotation(dir).await else {
            return;
        };
        let Some(due) = crate::rotate::due_v2(
            &view.state,
            &self.cfg.host,
            &local,
            threshold,
            Utc::now(),
            &usage,
            idle,
        ) else {
            return;
        };
        if let Some(session) = view.state.session_of(&due.agent) {
            // The file is the gate against a duplicate nudge, so it moves first. A crash after
            // it delays the nudge until RENUDGE; the inverse order can ring the next session.
            let event = crate::rotate::RotationEvent::Nudge {
                session: session.clone(),
                at: Utc::now(),
                why: due.why.clone(),
            };
            if let Err(err) = crate::rotate::update_rotation(dir, &event).await {
                eprintln!("agent-fleet host: record the rotation nudge: {err:#}");
                return;
            }
            let fact = self.presence(Known::RotateNudged(crate::event::RotateNudged {
                agent: due.agent.clone(),
                session,
                why: due.why.clone(),
            }));
            if !self.publish(fact).await {
                eprintln!("agent-fleet host: write rotate.nudged failed");
            }
            if self
                .publish(self.presence(Known::MsgSent(crate::rotate::nudge_tell(&due))))
                .await
            {
                eprintln!(
                    "agent-fleet host: coordinator nudged to rotate: {}",
                    due.why
                );
            }
        }
    }

    /// The claude accounts this host's profiles can start beyond the stock one: quota key and
    /// locally expanded config dir. The key uses the profile's raw configured value, matching
    /// what the routing CLI can compute without knowing this host's home directory.
    /// The flag is false when a checkout's profiles could not be read, so which files are claimed is
    /// unknown.
    fn claude_account_sources(&self) -> (Vec<(String, PathBuf)>, bool) {
        let Some(home) = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf()) else {
            return (Vec::new(), false);
        };
        let mut out = BTreeMap::new();
        let mut complete = true;
        let Ok(checkouts) = self.cfg.checkouts_now() else {
            return (Vec::new(), false);
        };
        for checkout in checkouts.values() {
            let cfg = match crate::spawn::load_in(checkout, self.cfg.config_dir.as_deref()) {
                Ok((cfg, _)) => cfg,
                Err(e) => {
                    eprintln!("quota: claude accounts unknown, reading the stock file only: {e:#}");
                    complete = false;
                    continue;
                }
            };
            for profile in cfg.profiles.values() {
                if profile.kind != "claude" || crate::spawn::quota_kind(profile) == "claude" {
                    continue;
                }
                let raw = &profile.env["CLAUDE_CONFIG_DIR"];
                out.insert(
                    crate::spawn::quota_kind(profile),
                    PathBuf::from(crate::spawn::expand_tilde(raw, &home)),
                );
            }
        }
        (out.into_iter().collect(), complete)
    }

    /// Every `QUOTA_EVERY`: each agent program's usage quota on this machine, sent when
    /// anything but `read_at` changed — and once at start. A source that is not there is
    /// skipped; each is logged as missing at most once per host start.
    async fn quota_once(&self, q: &mut Quotas) {
        // The devin CLI refreshes its own cache when a Devin starts; nudge it otherwise.
        if q.devin_status
            .is_none_or(|t| t.elapsed() >= DEVIN_STATUS_EVERY)
            && on_path("devin")
        {
            q.devin_status = Some(Instant::now());
            tokio::spawn(async {
                let mut c = tokio::process::Command::new("devin");
                c.args(["auth", "status"]);
                let _ = crate::kill::limited(c, Duration::from_secs(30)).await;
            });
        }
        let host = &self.cfg.host;
        for (kind, read) in [
            (
                "codex",
                crate::quota::codex_sessions().map(|d| crate::quota::codex(host, &d)),
            ),
            (
                "devin",
                crate::quota::devin_cache().map(|d| crate::quota::devin(host, &d)),
            ),
        ] {
            self.publish_quota(q, kind, read.flatten(), false).await;
        }
        let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
        let (sources, complete) = self.claude_account_sources();
        let accounts: Vec<(String, PathBuf)> = sources
            .into_iter()
            .filter_map(|(kind, dir)| {
                Some((kind, crate::quota::claude_file_for(&dir, home.as_deref()?)?))
            })
            .collect();
        let claimed: Vec<PathBuf> = accounts.iter().map(|(_, f)| f.clone()).collect();
        let stock = crate::client::Paths::base().ok().and_then(|d| {
            crate::quota::newest_unclaimed_claude(&d, complete.then_some(&claimed[..]))
        });
        let mut claude = vec![(
            "claude".to_string(),
            stock.map(|f| crate::quota::claude(host, &f)),
        )];
        for (kind, file) in accounts {
            let read = crate::quota::claude_account(host, &kind, &file);
            claude.push((kind, Some(read)));
        }
        for (kind, read) in claude {
            self.publish_quota(q, &kind, read.flatten(), false).await;
        }
        if q.agy_probe.is_none()
            && q.agy_probe_started
                .is_none_or(|t| t.elapsed() >= AGY_PROBE_EVERY)
            && on_path("agy")
        {
            q.agy_probe_started = Some(Instant::now());
            q.agy_probe = Some(tokio::spawn(agy_probe(host.clone())));
        }
        if q.agy_probe.as_ref().is_some_and(|p| p.is_finished()) {
            let read = match q.agy_probe.take() {
                Some(p) => p.await.ok().flatten(),
                None => None,
            };
            // Unlike the file/cache readers, this probe's `read_at` is the only freshness fact
            // the fleet has. Publish it even when the buckets are unchanged; a suppressed
            // heartbeat would look exactly like a dead probe ten minutes later.
            self.publish_quota(q, "agy", read, true).await;
        }
    }

    /// Scan only what V2 can actually attribute. A failed or unavailable PID
    /// association must not clear unmanaged/orphan records or authorize cleanup.
    async fn scan_once(
        self: &Arc<Self>,
        prev: &mut HashMap<String, (u64, Instant)>,
        hogwatch: &mut crate::hog::Watch,
        clones: &mut CloneScan,
        sweeps: &mut Sweeps,
    ) -> Result<()> {
        let sessions = self.cfg.oc.list().await?;
        let panes: HashMap<String, Local> = self
            .panes
            .read()
            .agents()
            .map(|(id, local)| (id.clone(), local.clone()))
            .collect();
        let mut repos: BTreeSet<String> = self.cfg.repos.iter().cloned().collect();
        match self.cfg.checkouts_now() {
            Ok(checkouts) => repos.extend(
                checkouts
                    .into_values()
                    .map(|p| p.to_string_lossy().into_owned()),
            ),
            Err(err) => eprintln!("agent-fleet host: connected repos: {err:#}"),
        }
        let mut session_dirs = BTreeSet::new();
        let mut seen_sessions = HashSet::new();
        let mut sessions_consistent = true;
        for session in sessions {
            let Some(meta) = session.fleet.as_ref() else {
                continue;
            };
            if session.archived
                || meta.instance != self.cfg.oc.instance
                || meta.host != self.cfg.host
                || meta.server != self.cfg.session
            {
                continue;
            }
            let Some(local) = panes.get(&session.id) else {
                sessions_consistent = false;
                continue;
            };
            if meta.agent != local.agent || !self.current(&session.id, local.epoch) {
                sessions_consistent = false;
                continue;
            }
            seen_sessions.insert(session.id.clone());
            let cwd = session.directory.to_string_lossy().into_owned();
            if let Some(repo) = scan::repo_of(&cwd).await {
                repos.insert(repo);
            }
            if let Some(top) = crate::sweep::toplevel(&cwd).await {
                session_dirs.insert(top);
            }
            self.publish(self.presence(Known::AgentUsage(AgentUsage {
                agent: local.agent.clone(),
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some(cwd),
                session: Some(local.session.clone()),
            })))
            .await;
        }
        // A V2 session has no shell PID; never reuse an old CPU sample for it.
        prev.clear();
        let before = tokio::task::spawn_blocking(scan::Procs::read).await?;
        let start = Instant::now();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let read_at = Utc::now();
        let procs = scan::table_wait()
            .await
            .context("process table unavailable")?;
        if !scan::clear_safe(&procs) {
            bail!("incomplete process scan");
        }
        let gap = start.elapsed().as_millis() as u64;
        self.scan_view().await?;
        // A stale local replica is not evidence that a session or spawn is gone.
        let confirmed = self.client.state().await?;
        let state = &confirmed;
        sessions_consistent &= panes.iter().all(|(id, local)| {
            seen_sessions.contains(id)
                && state
                    .agents
                    .get(&local.agent)
                    .is_some_and(|a| a.pane.as_deref() == Some(id))
        });
        let prefix = self.agent_id("");
        sessions_consistent &= state
            .agents
            .iter()
            .filter(|(id, a)| a.host == self.cfg.host && id.starts_with(&prefix))
            .all(|(_, a)| a.pane.as_ref().is_some_and(|id| seen_sessions.contains(id)));
        repos.extend(
            state
                .worktrees
                .values()
                .filter(|w| w.state.host == self.cfg.host)
                .map(|w| w.state.repo.clone()),
        );
        repos.extend(clones.get(state, &agent_tree_roots()).await.iter().cloned());
        let repo_list: Vec<String> = repos.iter().cloned().collect();
        let mut all = Vec::new();
        for repo in &repos {
            // Only an answered git inventory supplies state. Its individual entries can fail
            // inspection, so absence from that inventory alone is not proof a tree is gone.
            let Some(found) = scan::worktrees(&self.cfg.host, repo, None).await else {
                continue;
            };
            for w in &found {
                let key = crate::state::worktree_key(&w.host, &w.path);
                if state.worktrees.get(&key).map(|k| &k.state) != Some(w) {
                    self.publish(self.presence(Known::WorktreeState(w.clone())))
                        .await;
                }
                all.push(worktree_ground(w));
            }
            for w in state
                .worktrees
                .values()
                .filter(|w| w.state.host == self.cfg.host && w.state.repo == *repo)
            {
                if !found.iter().any(|f| f.path == w.state.path)
                    && matches!(Path::new(&w.state.path).try_exists(), Ok(false))
                {
                    self.publish(self.presence(Known::WorktreeGone(WorktreeGone {
                        host: self.cfg.host.clone(),
                        path: w.state.path.clone(),
                    })))
                    .await;
                }
            }
        }
        // Cwd grouping is diagnostic only. Do not emit orphaned/killable groups or clear
        // old records: V2 does not tell us which processes belong to its sessions.
        let groups = scan::by_worktree(&procs, &HashSet::new(), &all, |d| {
            Path::new(d).try_exists().ok()
        });
        for (path, group) in groups.iter().filter(|(_, g)| !g.orphaned) {
            let (rss_kb, _) = procs.sum(&group.pids);
            let names: BTreeSet<&str> = group
                .pids
                .iter()
                .filter_map(|p| procs.0.get(p).map(|p| p.name.as_str()))
                .collect();
            self.publish(self.presence(Known::WorktreeProcs(WorktreeProcs {
                host: self.cfg.host.clone(),
                path: path.clone(),
                procs: group.pids.len() as u32,
                rss_kb,
                cpu_pct: procs.cpu_pct(&before, &group.pids, gap),
                names: names.into_iter().take(8).map(str::to_string).collect(),
                pids: group.pids.iter().take(20).copied().collect(),
                orphaned: false,
                read_at: Some(read_at),
            })))
            .await;
        }
        for k in state.kepts().filter(|k| k.host == self.cfg.host) {
            if procs.0.get(&k.pid).is_none_or(|p| p.zombie) && !scan::after_read(k.started, read_at)
            {
                self.publish(self.presence(Known::ProcessUnkept(ProcessUnkept {
                    host: self.cfg.host.clone(),
                    pid: k.pid,
                    started: k.started,
                })))
                .await;
            }
        }
        for (id, pid) in gone_blockers(state, &self.cfg.host, &procs) {
            self.publish(
                self.presence(Known::BlockerResolved(BlockerResolved {
                    note: Some(format!("pid {pid} is gone")),
                }))
                .re(id),
            )
            .await;
        }
        let lock_holders: Vec<u32> = self
            .cfg
            .locks
            .iter()
            .filter_map(|(_, dir)| scan::read_lock(dir).holder)
            .map(|h| h.pid)
            .collect();
        let mut owned = crate::hog::owned_pids(&procs, &HashSet::new(), &lock_holders);
        // Exclude processes in confirmed active session directories. Other ownership remains
        // unknown, so a hog is only an observation, never an automatic stop.
        owned.extend(
            procs
                .0
                .iter()
                .filter(|(_, p)| {
                    p.cwd
                        .as_ref()
                        .is_some_and(|cwd| session_dirs.iter().any(|top| scan::inside(cwd, top)))
                })
                .map(|(&pid, _)| pid),
        );
        let hot = crate::hog::hot_groups(&procs, &before, gap, &owned);
        for hog in hogwatch.scan(&hot, Utc::now()) {
            let fresh = !state
                .hogs
                .contains_key(&format!("{}:{}", self.cfg.host, hog.pgid));
            self.publish(self.presence(Known::ProcessHog(ProcessHog {
                host: self.cfg.host.clone(),
                pgid: hog.pgid,
                procs: hog.pids.len() as u32,
                pids: crate::hog::report_pids(&hog.pids),
                cpu_pct: Some(hog.cpu_pct),
                chain: hog.chain,
                started: hog.started,
                since: Some(hog.since),
                stopped: None,
                stopped_at: None,
            })))
            .await;
            if fresh {
                self.tell(crate::event::COORDINATOR.into(), "INFO",
                    format!("High CPU process group {}; ownership is unconfirmed; no processes stopped.", hog.pgid)).await;
            }
        }
        // A session directory or a matching branch name does not prove creation/ownership.
        // Keep existing attribution, but do not infer or mark additional trees.
        if sessions_consistent {
            self.sweep_once(
                sweeps,
                &BTreeMap::new(),
                &repo_list,
                &BTreeMap::new(),
                state,
            )
            .await;
        } else {
            eprintln!("agent-fleet host: disk sweep deferred: session inventory is not reconciled");
        }
        Ok(())
    }

    /// Keeps the replica current: pull from the cursor, then follow the SSE feed. Reconnects forever.
    /// Every `LOCKS_EVERY`: each watched lock's holder and queue, sent as they change. A change
    /// that could not be written is sent again on the next read.
    async fn lock_loop(self: Arc<Self>) {
        let mut seen: HashMap<String, scan::Lock> = HashMap::new();
        let mut tick = tokio::time::interval(LOCKS_EVERY);
        loop {
            tick.tick().await;
            for (name, dir) in &self.cfg.locks {
                let now = scan::read_lock(dir);
                let mut ok = true;
                let mut grants = Vec::new();
                for c in scan::lock_changes(seen.get(name), &now) {
                    let hold = |h: &scan::Hold| ResourceHold {
                        host: self.cfg.host.clone(),
                        resource: name.clone(),
                        pid: h.pid,
                        cwd: h.cwd.clone().or_else(|| scan::cwd_of(h.pid)),
                        scope: h.scope.clone(),
                        since: h.since,
                    };
                    let released = |pid| {
                        Known::ResourceReleased(ResourceReleased {
                            host: self.cfg.host.clone(),
                            resource: name.clone(),
                            pid,
                        })
                    };
                    let body = match c {
                        scan::LockChange::ReleasedAll => released(None),
                        scan::LockChange::Released(pid) => released(Some(pid)),
                        scan::LockChange::Taken(h) => Known::ResourceTaken(hold(h)),
                        scan::LockChange::Waiting(h) => Known::ResourceWaiting(hold(h)),
                    };
                    let taken = match &c {
                        scan::LockChange::Taken(h) => Some(hold(h)),
                        _ => None,
                    };
                    ok &= self.publish(self.presence(body)).await;
                    grants.extend(taken);
                }
                // Silent on the first read after start (a lock already held is not a grant), and
                // until the whole batch is written: a retried batch would notify twice.
                if ok && seen.contains_key(name) {
                    for t in &grants {
                        self.notify_grant(name, t).await;
                    }
                }
                if ok {
                    seen.insert(name.clone(), now);
                }
            }
        }
    }

    /// `[[locks]] notify` in fleet.toml: INFO to the holders and waiters of the listed resources
    /// and the agents of its `repo:` entries, one `msg.sent` each, sharing one group id.
    async fn notify_grant(&self, name: &str, hold: &ResourceHold) {
        let Some(dir) = self.cfg.config_dir.as_deref() else {
            return;
        };
        let notify = match crate::setup::lock_notify(dir) {
            Ok(mut n) => n.remove(name).unwrap_or_default(),
            Err(err) => {
                eprintln!("agent-fleet host: [[locks]] notify: {err:#}");
                return;
            }
        };
        if notify.is_empty() {
            return;
        }
        let view = match self.view() {
            Ok(v) => v,
            Err(err) => {
                eprintln!("agent-fleet host: [[locks]] notify {name}: replica: {err:#}");
                return;
            }
        };
        let checkouts = match crate::setup::registered(dir) {
            Ok(c) => c,
            Err(err) => {
                eprintln!("agent-fleet host: [[locks]] notify {name}: {err:#}");
                return;
            }
        };
        let h = crate::state::Hold::from(hold);
        let Some((to, text)) = crate::broadcast::lock_notice(
            &view.state,
            &self.cfg.host,
            name,
            &h,
            &notify,
            &checkouts,
        ) else {
            return;
        };
        let via = format!("lock {name}");
        let group = ulid::Ulid::new().to_string();
        let by = self.actor().id;
        for m in crate::broadcast::letters(&to, &via, &by, "INFO", name, &text, &group) {
            self.publish(self.presence(Known::MsgSent(m))).await;
        }
    }

    async fn sync_loop(self: Arc<Self>) {
        let mut wait = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            if let Err(err) = self.sync_once().await {
                eprintln!("agent-fleet host: sync: {err:#}; again in {wait:?}");
            }
            if started.elapsed() > Duration::from_secs(60) {
                wait = Duration::from_secs(1);
            }
            tokio::time::sleep(wait).await;
            wait = backoff(wait);
        }
    }

    async fn sync_once(&self) -> Result<()> {
        let f = self.client.flush_spool().await?;
        if f.rejected > 0 {
            eprintln!(
                "agent-fleet host: {} spooled events were refused by the hub; see spool.rejected.jsonl",
                f.rejected
            );
        }
        let mut cursor = self
            .replica
            .lock()
            .unwrap()
            .meta("cursor")?
            .filter(|c| !c.is_empty());
        loop {
            let page = match self.client.events_after(cursor.as_deref()).await {
                Ok(page) => page,
                // The hub no longer has our cursor (its log was replaced): start over. Appends
                // are idempotent, so re-reading everything is safe.
                Err(err)
                    if err
                        .downcast_ref::<Refused>()
                        .is_some_and(|r| r.status == StatusCode::GONE) =>
                {
                    eprintln!(
                        "agent-fleet host: the hub does not know cursor {cursor:?}; re-reading its whole log"
                    );
                    self.replica.lock().unwrap().set_meta("cursor", "")?;
                    cursor = None;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let Some(last) = page.last() else { break };
            cursor = Some(last.id.clone());
            self.ingest(&page, cursor.as_deref())?;
        }
        self.wake.notify_one();
        self.client
            .follow(cursor.as_deref(), |e| {
                let id = e.id.clone();
                self.ingest(&[e], Some(&id))?;
                self.wake.notify_one();
                Ok(())
            })
            .await?;
        bail!("hub closed the event stream")
    }

    fn ingest(&self, events: &[Event], cursor: Option<&str>) -> Result<()> {
        let replica = self.replica.lock().unwrap();
        for e in events {
            // Already here: an own write the hub echoes back, so it has it.
            if !replica.append(e)? {
                replica.advance(&e.id, Standing::Accepted)?;
            }
        }
        if let Some(c) = cursor {
            replica.set_meta("cursor", c)?;
        }
        Ok(())
    }

    /// Record `msg.delivered` only after observing a turn attributable to the exact
    /// synthetic input. Queue acceptance and a working session alone are not proof.
    async fn delivery_loop(self: Arc<Self>) {
        // Where each tell's ring is (`tell::Delivery`), and the counters beside it.
        let mut rings = match load_unseen(&self.cfg.data_dir) {
            Ok(rings) => rings,
            Err(err) => {
                eprintln!("agent-fleet host: mail suspended: {UNSEEN}: {err}");
                return;
            }
        };
        let mut saved = Vec::new();
        let mut digest_cfg_warned = false;
        // Do not remove the old mailbox on startup: it may still belong to an
        // older host during migration. V2 delivery uses only synthetic input.
        loop {
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(10)) => {}
            }
            let view = match self.view() {
                Ok(view) => view,
                Err(err) => {
                    eprintln!("agent-fleet host: replica: {err}");
                    continue;
                }
            };
            let now = chrono::Utc::now();

            // Expired, or its recipient gone: handed to the coordinator, never rung. The dead
            // letter's id comes from the tell's, so a retry or a second writer is the same event.
            let dead = view.state.dead_letters(&self.cfg.host, now);
            for (id, letter) in &dead {
                let mut e = self.presence(Known::MsgSent(letter.clone())).re(id);
                e.id = dead_letter_id(std::slice::from_ref(id));
                if self.publish(e).await {
                    eprintln!(
                        "agent-fleet host: {id} handed to the coordinator: {}",
                        letter.text
                    );
                }
            }
            // Status reports that waited out a reconnect: one digest per pass, never one each.
            if let Some((ids, digest)) = view.state.report_digest(&self.cfg.host, now) {
                let mut e = self.presence(Known::MsgSent(digest));
                e.id = dead_letter_id(&ids);
                if self.publish(e).await {
                    eprintln!(
                        "agent-fleet host: {} stale reports handed to the coordinator in one digest",
                        ids.len()
                    );
                }
            }
            // Unread 10 min by an idle, blocked or hung agent: its sender is told once, in one
            // letter per recipient; the tells stay queued.
            for (id, letter) in view.state.escalations(&self.cfg.host, now) {
                let mut ids = vec![id.clone()];
                ids.extend(letter.closes.iter().cloned());
                let n = ids.len();
                ids.push(crate::state::UNREAD.into());
                let mut e = self.presence(Known::MsgSent(letter)).re(&id);
                e.id = dead_letter_id(&ids);
                if self.publish(e).await {
                    eprintln!(
                        "agent-fleet host: {n} tell(s) from {id} on unread by an idle, blocked or hung agent; its sender told"
                    );
                }
            }
            let dead: HashSet<&String> = dead.iter().map(|(id, _)| id).collect();
            let (pending, unread) = (view.state.msgs(), view.state.unread());
            let live = |id: &String| view.state.mail.get(id).is_some_and(Mail::queued);
            rings.retain(|id, _| live(id));
            self.save_unseen(&rings, &mut saved);
            // Relayed tells to the coordinator are one digest per window, never one ring each.
            // A pass that just dead-lettered one waits for the fold rather than closing it into
            // a digest too, and a digest already written but not yet folded is never duplicated.
            let digest_sec = match self
                .cfg
                .config_dir
                .as_deref()
                .map(crate::setup::tell_digest_sec)
            {
                None => crate::setup::DEFAULT_TELL_DIGEST_SEC,
                Some(Ok(sec)) => sec,
                Some(Err(err)) => {
                    if !digest_cfg_warned {
                        eprintln!("agent-fleet host: [tells] digest_sec: {err:#}; using default");
                        digest_cfg_warned = true;
                    }
                    crate::setup::DEFAULT_TELL_DIGEST_SEC
                }
            };
            let mut digest_plan = view.state.tell_digest(
                &self.cfg.host,
                now,
                chrono::Duration::seconds(digest_sec as i64),
            );
            if digest_plan.held.iter().any(|id| dead.contains(id))
                || digest_plan
                    .held
                    .iter()
                    .any(|id| rings.get(id).is_some_and(|r| r.state == Delivery::Handed))
            {
                digest_plan.digest = None;
            }
            if let Some((ids, digest)) = digest_plan.digest.clone() {
                let mut e = self.presence(Known::MsgSent(digest));
                e.id = dead_letter_id(&ids);
                if self.publish(e).await {
                    for id in &ids {
                        let ring = rings.entry(id.clone()).or_default();
                        ring.apply(id, Move::Hand);
                    }
                    eprintln!(
                        "agent-fleet host: {} relayed tells batched for the coordinator in one digest",
                        ids.len()
                    );
                    self.wake.notify_one();
                }
            }
            // Delivered and not read (`msg.read`) once its backoff is up: rung again, like a first
            // ring, except that its old ring on the screen proves nothing. An expired one rests.
            let due = unread
                .iter()
                .filter(|(_, u)| {
                    u.rings < MAX_RINGS
                        // 0: its present recipient has had none.
                        && (u.rings == 0 || now - u.delivered >= retransmit_after(u.rings))
                        && !u.msg.expired(now)
                        // Stopped on its account, it cannot read: typing again only fails
                        // again (#460). Its tells ring once it works.
                        && view
                            .state
                            .recipient(&u.msg.to)
                            .is_none_or(|to| !view.state.stopped_on_account(to))
                })
                .map(|(id, u)| (id, u.msg, (u.rings > 0).then_some(u.rings)));
            for (id, msg, cycle) in pending.iter().map(|(id, m)| (id, *m, None)).chain(due) {
                let again = cycle.is_some();
                if dead.contains(id) || digest_plan.held.contains(id) || msg.expired(now) {
                    continue;
                }
                // Resolved per pass: a message to `coordinator` follows the role to its holder now.
                let Some(to) = view.state.recipient(&msg.to) else {
                    continue;
                };
                // A pane outside the fleet tree is rung for its tell once, never again
                // on the fleet's own initiative.
                if again && view.state.outside_tree(to) {
                    continue;
                }
                // A status report that waited out a reconnect went in this pass's digest.
                if msg.stale(now).is_some() && pending.contains_key(id) {
                    continue;
                }
                let target = {
                    let panes = self.panes.read();
                    panes
                        .agents()
                        .find(|(_, l)| l.agent == to)
                        .map(|(p, l)| (p.clone(), l.epoch, l.session.clone()))
                };
                let Some((pane, epoch, generation)) = target else {
                    continue;
                };
                let mut key = self.key_of(to);
                key.generation = Some(generation.clone());
                // A wildcard/unknown generation must never authorize an input or a delivery.
                if key.session.is_empty() || key.session != pane || generation.is_empty() {
                    continue;
                }
                // A new hub generation can reuse the same OpenCode session. Its
                // different message ID must not bypass an unresolved older input.
                let prior = rings.get(id).and_then(|ring| match &ring.state {
                    Delivery::Unseen {
                        key: old,
                        cycle: old_cycle,
                    } if old.to == key.to
                        && (old.session.is_empty() || old.session == pane)
                        && *old_cycle == cycle
                        && !old.same(&key) =>
                    {
                        Some(if old.session.is_empty() {
                            None
                        } else {
                            old.generation.clone()
                        })
                    }
                    _ => None,
                });
                if let Some(prior_generation) = prior {
                    let Some(prior_generation) = prior_generation else {
                        // Legacy intents do not identify the input to reconcile.
                        continue;
                    };
                    let prior_id = format!(
                        "fleet-ring-{id}-{}-{pane}-{prior_generation}",
                        cycle.unwrap_or(0)
                    );
                    if self.cfg.oc.find_message(&pane, &prior_id).await
                        != Ok(Some(crate::opencode::MsgState::Delivered))
                        || self.cfg.oc.turn_proven(&pane, &prior_id).await != Ok(true)
                    {
                        continue;
                    }
                }
                {
                    let ring = rings.entry(id.clone()).or_default();
                    ring.apply(
                        id,
                        Move::Aim {
                            key: key.clone(),
                            cycle,
                        },
                    );
                    match &ring.state {
                        Delivery::Handed => continue,
                        Delivery::Delivered { written, .. } => {
                            if written.is_none_or(|t| t.elapsed() >= RETRY_AFTER) {
                                self.write_ring(ring, id, &format!("{} to {}", how(cycle), msg.to))
                                    .await;
                            }
                            continue;
                        }
                        _ => {}
                    }
                    // An event can prove delivery long before a safe retry. Throttle
                    // reads separately; a wake-up must not make enqueue repeat early.
                    if ring
                        .checked
                        .is_some_and(|t| t.elapsed() < Duration::from_millis(500))
                    {
                        continue;
                    }
                    ring.checked = Some(Instant::now());
                    ring.attempts = cycle.unwrap_or(0).saturating_add(1);
                }
                let input_id =
                    format!("fleet-ring-{id}-{}-{pane}-{generation}", cycle.unwrap_or(0));
                let current = || {
                    self.current(&pane, epoch)
                        && self.still(&key)
                        && self
                            .panes
                            .read()
                            .running(&pane)
                            .is_some_and(|l| l.agent == to && l.session == generation)
                        && self.view().is_ok_and(|v| {
                            let same_cycle = match cycle {
                                None => v.state.msgs().contains_key(id),
                                Some(n) => v.state.unread().get(id).is_some_and(|u| u.rings == n),
                            };
                            same_cycle
                                && v.state.agents.get(to).is_some_and(|agent| {
                                    agent.session == generation
                                        && agent.pane.as_deref() == Some(pane.as_str())
                                })
                                && v.state.recipient(&msg.to) == Some(to)
                                && v.state.mail.get(id).is_some_and(Mail::queued)
                        })
                };
                if !current() {
                    continue;
                }
                let state = match self.cfg.oc.find_message(&pane, &input_id).await {
                    Ok(state) => state,
                    Err(err) => {
                        eprintln!("agent-fleet host: {id}: input reconciliation: {err}");
                        continue;
                    }
                };
                match state {
                    Some(crate::opencode::MsgState::Cancelled) => continue,
                    Some(crate::opencode::MsgState::Queued) => continue,
                    Some(crate::opencode::MsgState::Delivered) => {}
                    None => {
                        // Rune can accept a cancelled ID again. Unseen is a
                        // durable submission fence, even if the log has no events.
                        if matches!(rings[id].state, Delivery::Unseen { .. })
                            || rings[id].tried.is_some_and(|t| t.elapsed() < RETRY_AFTER)
                        {
                            continue;
                        }
                        // A recorded limit remains authoritative until the episode is cleared,
                        // not merely until its estimated reset time. Re-read just before a new
                        // submission; reconciling an existing input must remain possible.
                        let limited = || {
                            self.view().map_or(true, |v| {
                                v.state.episodes.get(to).is_some_and(|stop| {
                                    (stop.session.is_empty() || stop.session == generation)
                                        && (matches!(
                                            stop.cause,
                                            crate::state::EpisodeCause::Quota { .. }
                                                | crate::state::EpisodeCause::RateLimit { .. }
                                        ) || stop.program.as_ref().is_some_and(|p| {
                                            matches!(
                                                p.cause,
                                                crate::state::EpisodeCause::Quota { .. }
                                                    | crate::state::EpisodeCause::RateLimit { .. }
                                            )
                                        }))
                                })
                            })
                        };
                        if limited() {
                            continue;
                        }
                        let delivery = match self.cfg.oc.status(&pane).await {
                            Ok(crate::opencode::Status::Idle) => crate::opencode::Delivery::Steer,
                            Ok(crate::opencode::Status::Working) => {
                                crate::opencode::Delivery::Queue
                            }
                            Ok(crate::opencode::Status::Blocked(_)) | Err(_) => continue,
                        };
                        // Metadata can be replaced between two inventories. Do not send
                        // even a single doorbell to an archived or reassigned session.
                        let Ok(Some(info)) = self.cfg.oc.get(&pane).await else {
                            continue;
                        };
                        let owned = info.fleet.as_ref().is_some_and(|m| m.agent == to)
                            && self.ensure_environment(&info, &generation).await.is_ok();
                        if !owned || !current() || limited() {
                            continue;
                        }
                        let Some(_busy) = self.busy_guard(format!("doorbell {id}")) else {
                            continue;
                        };
                        let text =
                            doorbell(&msg.from, &msg.to, &msg.kind, &msg.reference, &msg.text, id);
                        let ring = rings.get_mut(id).expect("aimed ring");
                        if !ring.apply(
                            id,
                            Move::Unsee {
                                key: key.clone(),
                                cycle,
                            },
                        ) {
                            continue;
                        }
                        ring.tried = Some(Instant::now());
                        if !self.save_unseen(&rings, &mut saved) {
                            rings.remove(id);
                            continue;
                        }
                        bump(&self.n.rings);
                        if let Err(err) = self
                            .cfg
                            .oc
                            .synthetic(&pane, &input_id, &text, "Fleet mail", delivery)
                            .await
                        {
                            if matches!(err, crate::opencode::OcError::NotTaken(_)) {
                                let ring = rings.get_mut(id).expect("submitted ring");
                                let previous = ring.state.clone();
                                ring.apply(id, Move::Rejected);
                                ring.tried = Some(Instant::now());
                                if !self.save_unseen(&rings, &mut saved) {
                                    // A rejection must be durable before permitting a retry.
                                    rings.get_mut(id).expect("submitted ring").state = previous;
                                }
                            }
                            // Unknown outcomes retain the fence across restart.
                            eprintln!("agent-fleet host: {id}: enqueue unconfirmed: {err}");
                            continue;
                        }
                    }
                }
                if !current() {
                    continue;
                }
                let proven = match self.cfg.oc.turn_proven(&pane, &input_id).await {
                    Ok(proven) => proven,
                    Err(err) => {
                        eprintln!("agent-fleet host: {id}: turn proof unavailable: {err}");
                        false
                    }
                };
                if !proven || !current() {
                    continue;
                }
                if let Some(ring) = rings.get_mut(id) {
                    let delivered = MsgDelivered {
                        to: to.to_string(),
                        observed: AgentState::Working,
                        rung: Some(Utc::now()),
                        attempts: Some(ring.attempts),
                        ack: true,
                        session: Some(generation),
                    };
                    self.deliver(
                        ring,
                        id,
                        key,
                        cycle,
                        delivered,
                        &format!("{} to {}", how(cycle), msg.to),
                    )
                    .await;
                }
            }
            self.save_unseen(&rings, &mut saved);
        }
    }

    /// `agent`'s program left: every attempt made on it is an older one now.
    fn ended(&self, agent: &str) {
        let mut inc = self.incarnations.lock().unwrap();
        *inc.life.entry(agent.to_string()).or_default() += 1;
        // Ignore observations made before this generation ended.
        inc.asked.insert(agent.to_string(), Instant::now());
    }

    /// The attempt key of `to` as it is now.
    fn key_of(&self, to: &str) -> Key {
        let inc = self.incarnations.lock().unwrap();
        let life = inc.life.get(to).copied().unwrap_or(0);
        Key {
            to: to.to_string(),
            session: inc
                .session
                .get(&(to.to_string(), life))
                .cloned()
                .unwrap_or_default(),
            life,
            generation: None,
        }
    }

    /// A change in the OpenCode session ID starts a new delivery generation.
    /// The first one said names the attempts made before it, on disk at once: the loop may be
    /// waiting on another ring, and the host may stop before it passes again.
    ///
    /// `asked`: when inventory began. `false`: a later answer, or a later end of the program,
    /// was already heard.
    fn heard_session(&self, agent: &str, session: &str, asked: Instant) -> bool {
        let mut inc = self.incarnations.lock().unwrap();
        if inc.asked.get(agent).is_some_and(|t| *t > asked) {
            return false;
        }
        inc.asked.insert(agent.to_string(), asked);
        let mut life = inc.life.get(agent).copied().unwrap_or(0);
        match inc.session.get(&(agent.to_string(), life)) {
            Some(s) if s == session => return true,
            Some(_) => {
                inc.owed_up.insert(agent.to_string());
                life += 1;
                inc.life.insert(agent.to_string(), life);
            }
            None => {
                let file = self.cfg.data_dir.join(UNSEEN);
                let named = std::fs::read(&file).ok().and_then(|t| {
                    let mut saved: BTreeMap<String, Saved> = serde_json::from_slice(&t).ok()?;
                    let mut any = false;
                    for entry in saved.values_mut() {
                        let key = entry.key_mut();
                        if key.to == agent && key.session.is_empty() {
                            key.session = session.into();
                            any = true;
                        }
                    }
                    any.then_some(saved)
                });
                if let Some(saved) = named
                    && let Err(e) = write_unseen(&self.cfg.data_dir, &saved)
                {
                    eprintln!("agent-fleet host: {UNSEEN}: {e}");
                }
            }
        }
        inc.session
            .insert((agent.to_string(), life), session.into());
        true
    }

    /// Persists submission fences, owed reports and retry delays when they differ from `saved`.
    /// `false`: the current state was not durably saved.
    fn save_unseen(&self, rings: &HashMap<String, Ring>, saved: &mut Vec<u8>) -> bool {
        // Held over the write: `heard_session` writes the same file.
        let inc = self.incarnations.lock().unwrap();
        let unseen: BTreeMap<String, Saved> = rings
            .iter()
            .filter_map(|(id, r)| match &r.state {
                Delivery::Unseen { key, cycle }
                | Delivery::Retry { key, cycle }
                | Delivery::Delivered { key, cycle, .. } => {
                    let report = match &r.state {
                        Delivery::Delivered { ring, .. } => Some(ring.clone()),
                        _ => None,
                    };
                    let mut key = key.clone();
                    if key.session.is_empty()
                        && let Some(s) = inc.session.get(&(key.to.clone(), key.life))
                    {
                        key.session = s.clone();
                    }
                    let entry = if matches!(r.state, Delivery::Retry { .. }) {
                        Saved::Retry((key, *cycle, report, true))
                    } else {
                        Saved::Legacy((key, *cycle, report))
                    };
                    Some((id.clone(), entry))
                }
                _ => None,
            })
            .collect();
        let bytes = serde_json::to_vec(&unseen).unwrap_or_default();
        if bytes == *saved {
            return true;
        }
        match write_unseen(&self.cfg.data_dir, &unseen) {
            Ok(()) => {
                *saved = bytes;
                true
            }
            Err(e) => {
                eprintln!("agent-fleet host: {UNSEEN}: {e}");
                false
            }
        }
    }

    /// Whether the recipient an attempt was made on is still the one there.
    fn still(&self, key: &Key) -> bool {
        self.key_of(&key.to).same(key)
    }

    /// The ring of `id` reached its recipient: owe the `msg.delivered` and write it.
    async fn deliver(
        &self,
        ring: &mut Ring,
        id: &str,
        key: Key,
        cycle: Option<u32>,
        delivered: MsgDelivered,
        how: &str,
    ) {
        let delivered = Move::Deliver {
            key,
            cycle,
            ring: delivered,
        };
        if ring.apply(id, delivered) {
            self.write_ring(ring, id, how).await;
        }
    }

    /// Writes the `msg.delivered` a `Delivery::Delivered` owes.
    async fn write_ring(&self, ring: &mut Ring, id: &str, how: &str) {
        let Delivery::Delivered { ring: owed, .. } = &ring.state else {
            return;
        };
        let owed = owed.clone();
        // The log still has the session before the change: a stamp from it would mislead.
        if self.owes_up(&owed.to) {
            return;
        }
        let Some((key, _)) = (match &ring.state {
            Delivery::Delivered { key, cycle, .. } => Some((key, cycle)),
            _ => None,
        }) else {
            return;
        };
        let valid = self.view().is_ok_and(|v| {
            let Some(mail) = v.state.mail.get(id) else {
                return false;
            };
            let Some(agent) = v.state.agents.get(&owed.to) else {
                return false;
            };
            mail.queued()
                && v.state.recipient(&mail.msg.to) == Some(owed.to.as_str())
                && agent.pane.as_deref() == Some(key.session.as_str())
                && owed.session.as_deref() == Some(agent.session.as_str())
        });
        if !valid {
            return;
        }
        // Checked after that read: a replacement is counted before its `agent.up` is written,
        // so the session read is never one of a program this attempt was not made on.
        if let Delivery::Delivered { key, .. } = &ring.state
            && !self.still(key)
        {
            return;
        }
        let owed = Known::MsgDelivered(owed);
        if self.publish(self.presence(owed).re(id)).await {
            ring.apply(id, Move::Written(Instant::now()));
            eprintln!("agent-fleet host: {how}: {id}");
        } else {
            eprintln!(
                "agent-fleet host: {id}: {how} but msg.delivered was not written; will retry"
            );
        }
    }
}

/// One tell's ring on this host: the state, written by `apply` alone, and its counters.
#[derive(Default)]
struct Ring {
    state: Delivery,
    /// Ring attempts so far, for `msg.delivered.attempts`.
    attempts: u32,
    /// The last inbox/history probe for this generation and cycle.
    checked: Option<Instant>,
    /// The last enqueue attempt: one per `RETRY_AFTER`.
    tried: Option<Instant>,
}

impl Ring {
    /// Moves, or changes nothing: a move `tell::next_delivery` does not list is refused.
    fn apply(&mut self, id: &str, event: Move) -> bool {
        let next = next_delivery(&self.state, &event);
        if let Some(state) = next {
            if matches!(state, Delivery::Pending) {
                self.checked = None;
                self.tried = None;
            }
            self.state = state;
            return true;
        }
        // `Aim` at the attempt under way is a no-op by design.
        if !matches!(event, Move::Aim { .. }) {
            eprintln!(
                "agent-fleet host: {id}: refused {event:?} in {:?}",
                self.state
            );
        }
        false
    }
}

fn how(cycle: Option<u32>) -> &'static str {
    if cycle.is_some() {
        "retransmitted"
    } else {
        "delivered"
    }
}

/// Durable submission fences, owed delivery reports and definite-rejection retry delays.
/// Old three-element entries remain submission fences, never inferred rejections.
const UNSEEN: &str = "unseen-rings.json";

fn load_unseen(dir: &Path) -> Result<HashMap<String, Ring>> {
    let text = match std::fs::read_to_string(dir.join(UNSEEN)) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(e.into()),
    };
    let saved: HashMap<String, Saved> = serde_json::from_str(&text)?;
    saved
        .into_iter()
        .map(|(id, saved)| {
            let (mut key, cycle, report, retry) = match saved {
                Saved::Legacy((key, cycle, report)) => (key, cycle, report, false),
                Saved::Retry((key, cycle, report, true)) if report.is_none() => {
                    (key, cycle, report, true)
                }
                Saved::Retry(_) => return Err(anyhow::anyhow!("invalid retry intent")),
            };
            // Life is process-local. The observed V2 session ID survives restart.
            key.life = 0;
            let ring = Ring {
                state: match report {
                    Some(ring) => Delivery::Delivered {
                        key,
                        cycle,
                        ring,
                        written: None,
                    },
                    None if retry => Delivery::Retry { key, cycle },
                    None => Delivery::Unseen { key, cycle },
                },
                // Restart conservatively waits a full interval without trusting wall time.
                tried: retry.then(Instant::now),
                ..Ring::default()
            };
            Ok((id, ring))
        })
        .collect::<Result<HashMap<_, _>>>()
}

/// An attempt on disk: its key, the fold's ring count it answers, and the report owed.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum Saved {
    Legacy((Key, Option<u32>, Option<MsgDelivered>)),
    Retry((Key, Option<u32>, Option<MsgDelivered>, bool)),
}

impl Saved {
    fn key_mut(&mut self) -> &mut Key {
        match self {
            Self::Legacy((key, ..)) | Self::Retry((key, ..)) => key,
        }
    }
}

fn write_unseen(dir: &Path, unseen: &BTreeMap<String, Saved>) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = dir.join(format!(".{UNSEEN}.tmp"));
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(unseen)?)?;
    file.sync_all()?;
    std::fs::rename(&tmp, dir.join(UNSEEN))?;
    std::fs::File::open(dir)?.sync_all()
}

/// What the host knows of which program each agent is, for `tell::Key`.
#[derive(Default)]
struct Incarnations {
    /// How many times the agent left its pane or changed session while this host ran.
    life: HashMap<String, u64>,
    /// (agent, life) → the observed OpenCode session ID.
    session: HashMap<(String, u64), String>,
    /// agent → when the newest answer heard about its session was asked for.
    asked: HashMap<String, Instant>,
    /// Agents whose changed session still waits for its `agent.up`.
    owed_up: HashSet<String>,
}

/// The id of the dead letter (or digest) handing over the tells `ids`: a ULID made from the whole
/// set, the earliest id's time and a stable hash (FNV-1a, the same on every host) of the sorted
/// ids. The same set handed over twice is the same event, which the hub keeps once; a larger set is
/// a new one.
pub(crate) fn dead_letter_id(ids: &[String]) -> String {
    let mut sorted: Vec<&str> = ids.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let fnv = |seed: u64| {
        sorted.iter().fold(seed, |h, id| {
            id.bytes()
                .chain(*b"\n")
                .fold(h, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3))
        })
    };
    let random = (u128::from(fnv(0xcbf2_9ce4_8422_2325)) << 64
        | u128::from(fnv(0x6c62_272e_07bb_0142)))
        & ((1u128 << 80) - 1);
    let ms = sorted
        .first()
        .and_then(|id| ulid::Ulid::from_string(id).ok())
        .map_or(0, |u| u.timestamp_ms());
    ulid::Ulid::from_parts(ms, random).to_string()
}

/// Deliveries after which an unread tell is rung no more (about 2 h 15 min of retransmits): an
/// agent that never runs `agent-fleet read` is not typed into all day. It stays unread on the board.
pub(crate) const MAX_RINGS: u32 = 6;

/// How long a delivered tell waits for its `msg.read` after its `rings`-th delivery before it is
/// rung again: 5 min, doubling, at most an hour.
pub(crate) fn retransmit_after(rings: u32) -> chrono::Duration {
    let first = chrono::Duration::minutes(5);
    (first * 2i32.saturating_pow(rings.saturating_sub(1))).min(chrono::Duration::hours(1))
}

/// Open blockers raised on `host` whose pid is gone or now another process, as `(id, pid)`. An
/// empty table (a platform that reads none) proves nothing.
fn gone_blockers(s: &State, host: &str, procs: &scan::Procs) -> Vec<(String, u32)> {
    if procs.0.is_empty() {
        return Vec::new();
    }
    s.blockers
        .iter()
        .filter_map(|(id, b)| {
            let pid = b.pid?;
            // `agent:<host>/<session>/<name>` or `host:<host>`.
            let raiser = b.by.split_once(':')?.1.split('/').next()?;
            let gone = procs.0.get(&pid).is_none_or(
                |p| matches!((b.started, p.started), (Some(was), Some(now)) if was != now),
            );
            (raiser == host && gone).then(|| (id.clone(), pid))
        })
        .collect()
}

pub(crate) fn short(id: &str) -> &str {
    id.rsplit('/').next().unwrap_or(id)
}

/// The text typed into the agent. The `[agent-fleet …]` prefix marks it as machine-sent, never a human turn.
pub fn doorbell(from: &str, to: &str, kind: &str, reference: &str, text: &str, id: &str) -> String {
    format!(
        "[agent-fleet {}→{}] {kind} {reference}: {text} (event {id}; ack: agent-fleet read)",
        short(from),
        short(to)
    )
}

/// Only one process may consume this replica and its durable delivery intents.
/// The hub separately arbitrates spawn.started between independent data directories.
fn own_host_dir(dir: &Path) -> Result<crate::client::Held> {
    use rustix::fs::{FlockOperation, flock};
    std::fs::create_dir_all(dir)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("host.lock"))?;
    flock(&file, FlockOperation::NonBlockingLockExclusive)
        .context("cannot acquire Fleet host lock; check for another host in this data directory")?;
    Ok(crate::client::Held(file))
}

/// A 404 from a different endpoint must never release a live agent's work.
/// Rune has no persistent server UUID. A port change needs a matching inventory
/// for all live generations (a PID or a generic /api/info response is not proof).
fn bind_endpoint(
    replica: &Store,
    oc: &crate::opencode::Oc,
    host: &str,
    state: &State,
    sessions: &[crate::opencode::SessionInfo],
) -> Result<()> {
    let key = format!("opencode.endpoint/{host}/{}", oc.server);
    let identity = serde_json::to_string(&(&oc.instance, oc.endpoint()))?;
    if replica.meta(&key)?.as_deref() == Some(&identity) {
        return Ok(());
    }
    let prefix = format!("agent:{host}/{}/", oc.server);
    for (agent, birth) in state.agents.iter() {
        let Some(name) = agent.strip_prefix(&prefix) else {
            continue;
        };
        let Some(id) = birth.pane.as_deref().filter(|id| id.starts_with("ses_")) else {
            continue;
        };
        if !sessions.iter().any(|s| {
            s.id == id
                && s.fleet.as_ref().is_some_and(|m| {
                    m.host == host
                        && m.server == oc.server
                        && m.instance == oc.instance
                        && m.name == name
                        && m.agent == *agent
                })
        }) {
            bail!(
                "unverified OpenCode endpoint for live agent {agent}: restore the previous server or reconcile its generation first"
            );
        }
    }
    replica.set_meta(&key, &identity)?;
    Ok(())
}

/// A stopped loop ends the process so a supervisor can restart the whole host.
pub async fn run(cfg: Config, client: Client) -> Result<()> {
    let _owner = own_host_dir(&cfg.data_dir)?;
    if cfg.session.is_empty()
        || cfg.session.contains('/')
        || cfg.session.chars().any(char::is_whitespace)
    {
        bail!("invalid OpenCode server label");
    }
    // Do not claim any spawn, run setup hooks or start cleanup with a wrong endpoint.
    cfg.oc
        .ping()
        .await
        .context("OpenCode V2 preflight: /api/info")?;
    let sessions = cfg
        .oc
        .list_all_including_archived()
        .await
        .context("OpenCode V2 preflight: session inventory")?;
    let replica = Store::open(&cfg.replica)?;
    bind_endpoint(
        &replica,
        &cfg.oc,
        &cfg.host,
        &client.state().await?,
        &sessions,
    )?;
    // Keep only the file reference in the local replica, never the password or a hub event.
    let auth = std::env::var_os("AGENT_FLEET_OPENCODE_PASSWORD_FILE")
        .map(std::path::absolute)
        .transpose()?
        .map(|path| (&cfg.oc.instance, cfg.oc.endpoint(), path));
    replica.set_meta(
        &format!("opencode.auth/{}/{}", cfg.host, cfg.session),
        &serde_json::to_string(&auth)?,
    )?;
    load_unseen(&cfg.data_dir).context("validate durable Fleet mail intents")?;
    // Every hook this host spawns (ready, retire, the merge gate) inherits this PATH, so one place
    // covers them all (#353). Runs before any task is spawned below.
    let path = path_with_system_dirs(&std::env::var_os("PATH").unwrap_or_default());
    // SAFETY: called once at the top of the host run, before the sync, scan and spawn tasks start,
    // so no other thread reads or writes the environment concurrently.
    unsafe { std::env::set_var("PATH", path) };
    eprintln!(
        "agent-fleet host: host={} server={} replica={} ({} events)",
        cfg.host,
        cfg.session,
        cfg.replica.display(),
        replica.len()?
    );
    let host = Arc::new(Host::new(cfg, client, replica));
    tokio::select! {
        r = tokio::spawn(host.clone().sync_loop()) => bail!("replica sync stopped: {r:?}"),
        r = tokio::spawn(host.clone().health_loop()) => bail!("health reports stopped: {r:?}"),
        r = tokio::spawn(host.clone().delivery_loop()) => bail!("doorbell delivery stopped: {r:?}"),
        r = tokio::spawn(host.clone().presence_loop()) => bail!("presence stopped: {r:?}"),
        r = tokio::spawn(host.clone().scan_loop()) => bail!("scans stopped: {r:?}"),
        r = tokio::spawn(host.clone().lock_loop()) => bail!("lock reads stopped: {r:?}"),
        r = tokio::spawn(crate::watch::watch_loop(host.clone())) => bail!("the watch tick stopped: {r:?}"),
        r = tokio::spawn(crate::spawn::spawn_loop(host.clone())) => bail!("spawning stopped: {r:?}"),
        r = tokio::spawn(crate::update::update_loop(host.clone())) => bail!("self-update stopped: {r:?}"),
    }
}

/// The system dirs a host's hooks need (`lsof` lives in `/usr/sbin`), appended to `PATH` once.
const SYSTEM_DIRS: [&str; 5] = ["/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin"];

/// `path` with each missing system dir appended, in `SYSTEM_DIRS` order. Existing entries keep
/// their order and are never dropped.
pub fn path_with_system_dirs(path: &std::ffi::OsStr) -> std::ffi::OsString {
    let mut dirs: Vec<PathBuf> = if path.is_empty() {
        vec![]
    } else {
        std::env::split_paths(path).collect()
    };
    for dir in SYSTEM_DIRS {
        if !dirs.iter().any(|d| d == Path::new(dir)) {
            dirs.push(dir.into());
        }
    }
    std::env::join_paths(dirs).unwrap_or_else(|_| path.to_owned())
}

/// What the disk sweep remembers between scans (#424).
struct Sweeps {
    attr: crate::sweep::Attribution,
    schedule: crate::sweep::Schedule,
    /// Kept trees already told to a lead, so a dirty one is not told every scan.
    told: HashSet<String>,
    /// `attr` changed and is not saved yet.
    dirty: bool,
    /// The running removal task, at most one.
    job: Option<tokio::task::JoinHandle<SweepDone>>,
    /// The running repo-clean task, at most one and never inside `job` (#430).
    clean_job: Option<tokio::task::JoinHandle<Option<String>>>,
    /// `sweep.requested` ids this process answered, ahead of the hub's state (#226).
    sent: HashSet<String>,
}

/// One recipient's share of the dead-tree sweep: its lines, and the keys that mark its kept
/// ones told once sent.
#[derive(Debug, Default)]
struct DeadShare {
    report: crate::sweep::Report,
    told: Vec<String>,
}

/// The dead-tree report per lead (#456), less what `told` already holds: the coordinator's share
/// (trees with no lead) joins the host-wide report, each other lead's non-empty share is its own
/// `INFO`.
fn split_dead(
    by_lead: BTreeMap<String, crate::sweep::Report>,
    told: &HashSet<String>,
) -> (DeadShare, Vec<(String, DeadShare)>) {
    let key = |p: &str, w: &str| format!("dead-tree {p} {w}");
    let mut own = DeadShare::default();
    let mut leads = Vec::new();
    for (lead, mut report) in by_lead {
        report.kept.retain(|(p, _, w)| !told.contains(&key(p, w)));
        let keys = report.kept.iter().map(|(p, _, w)| key(p, w)).collect();
        if lead == crate::event::COORDINATOR {
            own = DeadShare { report, told: keys };
        } else if !report.empty() {
            leads.push((lead, DeadShare { report, told: keys }));
        }
    }
    (own, leads)
}

/// Each lead's dead-tree share as its own `INFO` through `send(lead, text)`; the told keys of
/// the shares that went out, so a lead whose tell failed hears its kept trees next time.
async fn tell_leads<F, Fut>(leads: Vec<(String, DeadShare)>, why: &str, mut send: F) -> Vec<String>
where
    F: FnMut(String, String) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let mut told = Vec::new();
    for (lead, d) in leads {
        if send(lead, d.report.text(why)).await {
            told.extend(d.told);
        }
    }
    told
}

/// What `run_sweep` is given: a snapshot, so the task never touches the scan's state.
struct SweepJob {
    attr: crate::sweep::Attribution,
    told: HashSet<String>,
    gone: BTreeSet<String>,
    leads: BTreeMap<String, String>,
    live: BTreeSet<String>,
    live_names: BTreeSet<String>,
    repos: Vec<String>,
    scratch: PathBuf,
    why: Option<&'static str>,
    target_cfg: Result<crate::setup::SweepConfig, String>,
    /// The claude `projects` dirs the transcript sweep scans (#443): the default's plus each
    /// claude profile's resolved config dir across the served checkouts.
    transcript_dirs: Vec<PathBuf>,
    /// Roots beyond the fleet roots where fleet worktrees grew (#443).
    transcript_roots: Vec<PathBuf>,
    /// Folder names a live agent's tree still claims — never leftovers (#443).
    transcript_claimed: HashSet<String>,
    /// The fleet's filesystems under the floor when the sweep was claimed (#515).
    short: Vec<String>,
    /// The fleet's filesystems under `sweep::floor_line` (#577): the floor pass runs.
    floor_short: Vec<String>,
    /// The scratch dirs of this host's retired agents: the floor pass takes them (#577).
    retired_tmp: Vec<PathBuf>,
    /// Registered checkout .worktree directories: never orphans or extra trees.
    worktree_roots: Vec<PathBuf>,
    /// Every spawn's tree, requested or made, canonical: never an orphan (#226).
    spawn_trees: HashSet<String>,
    /// The `sweep.requested` ids this sweep answers (#226), and the fleet's filesystems' free
    /// space before it, by root, to say what it freed on each.
    asked: Vec<String>,
    roots: Vec<PathBuf>,
    free_before: Vec<(PathBuf, u64, u64)>,
}

/// What a sweep task found, applied by the next scan.
#[derive(Default)]
struct SweepDone {
    /// Per reaped agent, the trees still kept.
    reaped: Vec<(String, BTreeSet<String>)>,
    /// `<agent> <path>` keys of BLOCKED tells that were sent.
    told: Vec<String>,
    /// The orphan and target-cache sweep's report, kept in `sweep-last.json`.
    report: Option<String>,
    /// The asks it answers and their answer: the report and the free space per filesystem.
    asked: Vec<String>,
    answer: String,
}

impl Sweeps {
    fn load(dir: &Path) -> Self {
        Self {
            attr: crate::sweep::load(dir),
            schedule: crate::sweep::Schedule::load(dir),
            told: HashSet::new(),
            dirty: false,
            job: None,
            clean_job: None,
            sent: HashSet::new(),
        }
    }

    /// Drop what a reap took from the attribution and remember what was told.
    fn apply(&mut self, done: SweepDone, dir: &Path) {
        self.told.extend(done.told);
        if let Some(r) = done.report {
            self.schedule.note(r, dir);
        }
        for (agent, kept) in done.reaped {
            if let Some(trees) = self.attr.get_mut(&agent) {
                trees.retain(|t| Path::new(t).exists() && kept.contains(t));
                if trees.is_empty() {
                    self.attr.remove(&agent);
                }
                self.dirty = true;
            }
        }
    }
}

/// Registered roots and every requested or created spawn tree are never extras or orphans.
fn is_protected_tree(tree: &str, roots: &[PathBuf], spawned: &HashSet<String>) -> bool {
    let tree = Path::new(tree);
    roots.iter().any(|root| tree.starts_with(root))
        || spawned.iter().any(|root| tree.starts_with(root))
}

/// The second-clone scan's cached result. The walk of /tmp, the temp dir and the cache root
/// is a steady syscall cost on a busy machine (#365), so it runs on the first scan and every
/// tenth after; between walks the cached clones stand in, and the repos they name are still
/// scanned every tick.
#[derive(Default)]
struct CloneScan {
    scans: u64,
    repos: BTreeSet<String>,
}

impl CloneScan {
    async fn get(&mut self, state: &crate::state::State, roots: &[PathBuf]) -> &BTreeSet<String> {
        if self.scans.is_multiple_of(10) {
            self.repos = agent_clones(state, roots).await;
        }
        self.scans += 1;
        &self.repos
    }
}

/// The clones (main checkouts) of the linked worktrees under `roots` whose directory name is an
/// agent's (`cache::tree_owner`): a second clone a gate ran in, which no config names.
async fn agent_clones(state: &crate::state::State, roots: &[PathBuf]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for root in roots {
        for path in scan::linked_worktrees_under(root) {
            let named = Path::new(&path)
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|d| crate::cache::tree_owner(state, d).is_some());
            if named && let Some(repo) = scan::repo_of(&path).await {
                out.insert(repo);
            }
        }
    }
    out
}

/// Where a gate run over ssh leaves an agent's extra tree: /tmp, the temp dir, the cache root.
fn agent_tree_roots() -> Vec<PathBuf> {
    let mut out = vec![PathBuf::from("/tmp"), std::env::temp_dir()];
    out.extend(crate::cache::root());
    out.dedup();
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn only_one_host_can_consume_a_replica_until_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let first = own_host_dir(dir.path()).unwrap();
        assert!(own_host_dir(dir.path()).is_err());
        let _second = own_host_dir(other.path()).unwrap();
        drop(first);
        let _restarted = own_host_dir(dir.path()).unwrap();
    }

    /// Host with one registered V2 session; writes use the spool until a hub is attached.
    async fn host_on_oc(dir: &Path) -> (Arc<Host>, crate::opencode_fake::FakeOc, u64) {
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_a", "a", "h", "s", "test");
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: fake.oc.clone(),
            replica: dir.join("replica.db"),
            data_dir: dir.to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let client = Client::new("http://127.0.0.1:1", "t".into(), dir.join("spool.jsonl"));
        let host = Arc::new(Host::new(
            cfg,
            client,
            Store::open(&dir.join("replica.db")).unwrap(),
        ));
        let event = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_a".into()),
        }));
        let generation = event.id.clone();
        assert!(host.publish(event).await);
        let epoch = 1;
        assert!(host.panes.write().await.apply(
            "ses_a",
            PaneMove::Detected(Local {
                agent: "agent:h/s/a".into(),
                state: AgentState::Idle,
                working: 0,
                epoch,
                session: generation,
                name: Some("a".into()),
                seen: 0,
            })
        ));
        assert!(host.heard_session("agent:h/s/a", "ses_a", Instant::now()));
        (host, fake, epoch)
    }

    #[tokio::test]
    async fn v2_inventory_never_treats_unknown_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.fail_list(true);
        assert!(host.inventory().await.is_err());
        assert!(host.panes.read().running("ses_a").is_some());
        fake.fail_list(false);
        fake.fail_status(true);
        host.inventory().await.unwrap();
        assert!(host.panes.read().running("ses_a").is_some());
        fake.fail_status(false);
        fake.hide_session("ses_a");
        fake.fail_get(true);
        host.inventory().await.unwrap();
        assert!(host.panes.read().running("ses_a").is_some());
        fake.fail_get(false);
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        assert!(
            host.panes.read().running("ses_a").is_none(),
            "explicit not-found is a down proof"
        );
    }

    #[tokio::test]
    async fn port_change_cannot_turn_a_foreign_404_into_agent_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let other = crate::opencode_fake::FakeOc::start("test", "s").await;
        let state = host.client.state().await.unwrap();
        let inventory = fake.oc.list().await.unwrap();
        let replica = host.replica.lock().unwrap();
        assert!(bind_endpoint(&replica, &fake.oc, "h", &state, &[]).is_err());
        bind_endpoint(&replica, &fake.oc, "h", &state, &inventory).unwrap();
        assert!(bind_endpoint(&replica, &other.oc, "h", &state, &[]).is_err());
        bind_endpoint(&replica, &fake.oc, "h", &state, &[]).unwrap();
        bind_endpoint(&replica, &other.oc, "h", &state, &inventory).unwrap();
    }

    #[tokio::test]
    async fn host_restart_reconciles_a_session_deleted_while_offline() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.session_of("agent:h/s/a").unwrap();
        let host = Arc::try_unwrap(host).ok().unwrap();
        let restarted = Arc::new(Host::new(
            host.cfg,
            host.client,
            host.replica.into_inner().unwrap(),
        ));
        fake.delete_session("ses_a");
        fake.fail_get(true);
        restarted.inventory().await.unwrap();
        assert!(
            restarted
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
        fake.fail_get(false);
        restarted.inventory().await.unwrap();
        let hub = restarted.client.state().await.unwrap();
        assert!(!hub.agents.contains_key("agent:h/s/a"));
        assert_eq!(
            hub.agents.last_session("agent:h/s/a"),
            Some(generation.as_str())
        );
    }

    #[tokio::test]
    async fn archived_session_must_be_ours_and_stopped_before_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_a", "b", "h", "s", "test");
        fake.mark_archived("ses_a");
        host.inventory().await.unwrap();
        assert!(host.panes.read().running("ses_a").is_some());
        fake.insert_session("ses_a", "a", "h", "s", "test");
        fake.mark_archived("ses_a");
        fake.set_active("ses_a", true);
        host.inventory().await.unwrap();
        assert!(host.panes.read().running("ses_a").is_some());
        fake.set_active("ses_a", false);
        host.inventory().await.unwrap();
        assert!(host.panes.read().running("ses_a").is_none());
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
    }

    #[tokio::test]
    async fn missed_and_replayed_compaction_share_one_hub_event() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc_hub(dir.path()).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
        fake.push_event("ses_a", 0, "session.compaction.failed");
        fake.push_event("ses_a", 1, "session.compaction.ended");
        for _ in 0..2 {
            let empty = tempfile::tempdir().unwrap();
            let cursors = crate::opencode::CursorStore::open(empty.path()).unwrap();
            host.reconcile_oc_log("ses_a", epoch, &cursors)
                .await
                .unwrap();
            assert_eq!(cursors.get("s", "ses_a").unwrap(), Some(1));
        }
        let hub = host.client.state().await.unwrap();
        let signal = crate::signal::session_event(
            &hub,
            "ses_a",
            "h",
            "s",
            "agent:h/s/a",
            "p",
            r#"{"signal":"compacted","source_id":"evt_1"}"#,
        )
        .unwrap()
        .unwrap();
        host.client.write_unspooled(&signal).await.unwrap();
        assert_eq!(
            host.client.state().await.unwrap().compactions["agent:h/s/a"].count,
            1
        );
    }

    #[tokio::test]
    async fn v2_cursor_advances_only_after_complete_reconciliation_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        let cursors = crate::opencode::CursorStore::open(dir.path()).unwrap();
        fake.push_event("ses_a", 1, "session.execution.started");
        fake.omit_synced(true);
        assert!(
            host.reconcile_oc_log("ses_a", epoch, &cursors)
                .await
                .is_err()
        );
        assert_eq!(cursors.get("s", "ses_a").unwrap(), None);
        fake.omit_synced(false);
        fake.fail_status(true);
        assert!(
            host.reconcile_oc_log("ses_a", epoch, &cursors)
                .await
                .is_err()
        );
        assert_eq!(cursors.get("s", "ses_a").unwrap(), None);
        fake.fail_status(false);
        fake.set_active("ses_a", true);
        host.reconcile_oc_log("ses_a", epoch, &cursors)
            .await
            .unwrap();
        assert_eq!(
            crate::opencode::CursorStore::open(dir.path())
                .unwrap()
                .get("s", "ses_a")
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            host.panes.read().running("ses_a").unwrap().state,
            AgentState::Working
        );
    }

    #[tokio::test]
    async fn v2_sequence_without_payload_reconciles_without_claiming_replay() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        let cursors = crate::opencode::CursorStore::open(dir.path()).unwrap();
        fake.watermark(2);
        fake.set_active("ses_a", true);
        host.reconcile_oc_log("ses_a", epoch, &cursors)
            .await
            .unwrap();
        assert_eq!(cursors.get("s", "ses_a").unwrap(), None);
        assert_eq!(
            host.panes.read().running("ses_a").unwrap().state,
            AgentState::Working
        );
        fake.watermark(1);
        let reopened = crate::opencode::CursorStore::open(dir.path()).unwrap();
        assert!(
            host.reconcile_oc_log("ses_a", epoch, &reopened)
                .await
                .is_err()
        );
        assert_eq!(reopened.get("s", "ses_a").unwrap(), None);
        fake.watermark(2);
        cursors.advance("s", "ses_a", 3).unwrap();
        assert!(
            host.reconcile_oc_log("ses_a", epoch, &cursors)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn v2_cancel_without_durable_log_is_not_resubmitted_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("ASK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        assert!(
            until(|| {
                host.wake.notify_one();
                fake.enqueues() == 1
            })
            .await
        );
        task.abort();
        let _ = task.await;
        fake.forget_input(fake.inbox("ses_a")[0]["id"].as_str().unwrap());
        fake.watermark(2);
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..15 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn v2_lost_response_reuses_input_and_delivery_needs_the_corresponding_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.fail_after_enqueue(true);
        let sent = tell("ASK").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| fake.enqueues() == 1).await,
            "the input was accepted despite a lost response"
        );
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert_eq!(delivered_count(&host), 0, "enqueue does not prove delivery");
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_string();
        fake.fail_after_enqueue(false);
        assert!(fake.deliver(&id, false));
        for _ in 0..140 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            delivered_count(&host),
            0,
            "input in history alone is not a turn"
        );
        assert_eq!(
            fake.enqueues(),
            1,
            "the ambiguous request did not create a duplicate"
        );
        fake.respond("ses_a");
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "the response after this input proves the turn");
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn replacing_session_metadata_before_a_ring_prevents_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.insert_session("ses_a", "other", "h", "s", "test");
        host.replica
            .lock()
            .unwrap()
            .append(&tell("ASK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(fake.enqueues(), 0);
        fake.insert_session("ses_a", "a", "h", "s", "test");
        assert!(
            until(|| {
                host.wake.notify_one();
                fake.enqueues() == 1
            })
            .await
        );
        task.abort();
    }

    #[tokio::test]
    async fn v2_a_turn_from_an_old_generation_is_not_delivered_to_its_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let sent = tell("ASK").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_string();
        let replacement = Local {
            agent: "agent:h/s/a".into(),
            state: AgentState::Idle,
            working: 0,
            epoch: 2,
            session: "new-generation".into(),
            name: Some("a".into()),
            seen: 2,
        };
        assert!(
            host.panes
                .write()
                .await
                .apply("ses_a", PaneMove::Detected(replacement))
        );
        assert!(fake.deliver(&id, true));
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            delivered_count(&host),
            0,
            "old generation cannot acknowledge for its replacement"
        );
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    /// A spawn of an agent that never came up, claiming `/w/a`, then `after` events of the host.
    fn stale_state(after: Vec<Known>) -> (State, DateTime<Utc>) {
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/a"
        }))
        .unwrap();
        let mut evs = vec![Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::SpawnRequested(Box::new(req)),
        )];
        evs.extend(after.into_iter().map(|b| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                b,
            )
        }));
        let evs: Vec<Event> = evs.into_iter().map(Envelope::into_event).collect();
        (State::fold(&evs), Utc::now() + chrono::Duration::hours(3))
    }

    fn retiring() -> Known {
        Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: "/w/a".into(),
            by: "h".into(),
            at: t_retire(),
            agent: None,
        })
    }

    fn t_retire() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-14T00:00:00Z")
            .unwrap()
            .into()
    }

    fn retire_ended(done: bool) -> Known {
        Known::WorktreeRetireEnded(WorktreeRetireEnded {
            host: "h".into(),
            path: "/w/a".into(),
            done,
            at: t_retire(),
        })
    }

    #[test]
    fn a_stale_claim_is_resolved_only_while_no_retire_owns_the_tree() {
        let after = Duration::from_secs(3600);
        let ids = |after_events: Vec<Known>| {
            let (s, now) = stale_state(after_events);
            stale_claims(&s, "h", "/w/a", None, after, now, None).len()
        };
        assert_eq!(ids(vec![]), 1, "control: a stale claim is resolved");
        assert_eq!(ids(vec![retiring()]), 0, "a retire owns the tree");
        assert_eq!(ids(vec![retiring(), retire_ended(true)]), 1, "after done");
        assert_eq!(
            ids(vec![retiring(), retire_ended(false)]),
            1,
            "after refused"
        );
    }

    #[test]
    fn the_retire_that_owns_the_tree_resolves_stale_claims_after_its_claim() {
        let after = Duration::from_secs(3600);
        let (s, now) = stale_state(vec![retiring()]);
        let n = |mine| stale_claims(&s, "h", "/w/a", None, after, now, mine).len();
        assert_eq!(n(None), 0, "a stranger writes nothing under a retire");
        assert_eq!(n(Some(t_retire() + chrono::Duration::minutes(1))), 0);
        assert_eq!(n(Some(t_retire())), 1, "the owning attempt does");
        let (s, now) = stale_state(vec![]);
        assert_eq!(claims_on(&s, "h", "/w/a", None).len(), 1);
        assert_eq!(claims_on(&s, "other", "/w/a", None).len(), 0);
        let _ = now;
    }

    /// #505 review E: a live retire's entry goes with its guard, on a return or a panic, and
    /// never takes another attempt's entry for the same tree.
    #[test]
    fn a_live_retire_leaves_with_its_guard_and_only_its_own_entry() {
        let set: Mutex<HashSet<(String, DateTime<Utc>)>> = Mutex::default();
        let (a, b) = (t_retire(), t_retire() + chrono::Duration::minutes(1));
        let first = LiveRetire::new(&set, "h:/w/a".into(), a);
        let second = LiveRetire::new(&set, "h:/w/a".into(), b);
        drop(second);
        assert_eq!(
            *set.lock().unwrap(),
            HashSet::from([("h:/w/a".to_string(), a)]),
            "the second attempt took only its own entry"
        );
        drop(first);
        assert!(set.lock().unwrap().is_empty());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _live = LiveRetire::new(&set, "h:/w/a".into(), a);
            panic!("in guarded_panes");
        }));
        assert!(panicked.is_err());
        assert!(
            set.lock().unwrap().is_empty(),
            "a panic does not leave it live"
        );
    }

    #[test]
    fn a_retire_nothing_runs_is_ended_by_its_host_once_old_enough() {
        let (s, _) = stale_state(vec![retiring()]);
        let key = crate::state::worktree_key("h", "/w/a");
        let live: HashSet<(String, DateTime<Utc>)> = HashSet::new();
        let at = t_retire();
        let found = |host: &str, live: &HashSet<(String, DateTime<Utc>)>, now| {
            orphaned_retires(&s, host, live, now)
        };
        assert_eq!(
            found("h", &live, at + chrono::Duration::minutes(30)),
            [("/w/a".to_string(), at)],
            "after a restart nothing is live"
        );
        assert!(found("h", &live, at + chrono::Duration::minutes(1)).is_empty());
        assert!(
            found(
                "h",
                &HashSet::from([(key.clone(), at)]),
                at + chrono::Duration::minutes(30)
            )
            .is_empty(),
            "a retire this process runs is left alone"
        );
        assert_eq!(
            found(
                "h",
                &HashSet::from([(key, at + chrono::Duration::minutes(1))]),
                at + chrono::Duration::minutes(30)
            )
            .len(),
            1,
            "another attempt of the same tree being live does not shield this one"
        );
        assert!(found("other", &live, at + chrono::Duration::minutes(30)).is_empty());
        let (s, _) = stale_state(vec![retiring(), retire_ended(false)]);
        assert!(
            orphaned_retires(&s, "h", &live, at + chrono::Duration::minutes(30)).is_empty(),
            "an ended retire needs nothing"
        );
    }

    /// A spawn of `agent:h/s/a` in `/w/a` that answered (`ok`), then `after` events of the host.
    fn answered_state(ok: bool, after: Vec<Known>) -> State {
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
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/a"
        }))
        .unwrap();
        let request = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::SpawnRequested(Box::new(req)),
        );
        let result = host(Known::SpawnResult(SpawnResult {
            detail: None,
            agent: "agent:h/s/a".into(),
            ok,
            pane: ok.then(|| "p".into()),
            worktree: ok.then(|| "/w/a".into()),
            error: (!ok).then(|| "x".into()),
        }))
        .re(&request.id);
        let mut evs = vec![request, result];
        evs.extend(after.into_iter().map(host));
        let evs: Vec<Event> = evs.into_iter().map(Envelope::into_event).collect();
        State::fold(&evs)
    }

    #[test]
    fn a_spawn_whose_agent_went_down_no_longer_holds_its_tree() {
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
        let now = Utc::now() + chrono::Duration::minutes(5);
        let a = "agent:h/s/a";
        let booting = answered_state(true, vec![]);
        assert!(live_claim(&booting, a, now), "booting holds its tree");
        let went = answered_state(true, vec![up, down]);
        let owners = [a.to_string()];
        assert!(matches!(
            crate::tree::tree_of(&went, &owners, now),
            crate::tree::Tree::Dead { .. }
        ));
        assert!(
            !live_claim(&went, a, now),
            "a down agent no longer claims what retirement calls dead"
        );
        let failed = answered_state(false, vec![]);
        assert!(!live_claim(&failed, a, now), "a failed spawn holds nothing");
    }

    /// A spawn of `agent:h/s/a` asked into `worktree` (none: a fresh tree), not answered.
    fn asked_state(worktree: Option<&str>) -> State {
        let mut req = json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        });
        if let Some(w) = worktree {
            req["worktree"] = w.into();
        }
        let req: SpawnRequested = serde_json::from_value(req).unwrap();
        let request = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::SpawnRequested(Box::new(req)),
        );
        State::fold(&[request.into_event()])
    }

    #[test]
    fn live_claim_tracks_pending_and_booting_spawns() {
        let agent = "agent:h/s/a";
        let fresh = Utc::now() + chrono::Duration::minutes(5);
        let stale = Utc::now() + crate::tree::DEAD_AFTER + chrono::Duration::minutes(5);
        let booting = answered_state(true, vec![]);
        assert!(live_claim(&booting, agent, fresh));
        assert!(!live_claim(&booting, agent, stale));
        assert!(!live_claim(&answered_state(false, vec![]), agent, fresh));
        for worktree in [Some("/w/a"), None] {
            let requested = asked_state(worktree);
            assert!(live_claim(&requested, agent, fresh));
            assert!(!live_claim(&requested, agent, stale));
        }
    }

    #[test]
    fn a_failed_spawns_tree_can_be_retired_only_after_the_wait() {
        let state = answered_state(false, vec![]);
        let answered = state.spawns.values().next().unwrap().answered().unwrap();
        let owners = ["agent:h/s/a".to_string()];
        let tree = crate::tree::owned(
            &state,
            "h",
            "/w/a",
            crate::tree::tree_of(&state, &owners, answered + chrono::Duration::minutes(10)),
        );
        assert_eq!(tree, crate::tree::Tree::Dead { since: answered });
        assert!(!crate::tree::may_retire(
            &tree,
            answered + chrono::Duration::minutes(10),
            crate::tree::DEAD_AFTER
        ));
        assert!(crate::tree::may_retire(
            &tree,
            answered + chrono::Duration::hours(2),
            crate::tree::DEAD_AFTER
        ));
    }

    #[test]
    fn a_tree_with_a_retire_claim_cannot_be_retired_again() {
        let state = answered_state(false, vec![retiring()]);
        let answered = state.spawns.values().next().unwrap().answered().unwrap();
        let now = answered + chrono::Duration::hours(2);
        let owners = ["agent:h/s/a".to_string()];
        let derived = crate::tree::tree_of(&state, &owners, now);
        assert!(crate::tree::may_retire(
            &derived,
            now,
            crate::tree::DEAD_AFTER
        ));
        let owned = crate::tree::owned(&state, "h", "/w/a", derived);
        assert!(matches!(owned, crate::tree::Tree::Retiring { .. }));
        assert!(!crate::tree::may_retire(
            &owned,
            now,
            crate::tree::DEAD_AFTER
        ));
    }

    #[test]
    fn path_gains_missing_system_dirs_at_the_end() {
        let got = path_with_system_dirs(std::ffi::OsStr::new("/opt/x/bin:/usr/bin"));
        assert_eq!(
            got,
            std::ffi::OsStr::new("/opt/x/bin:/usr/bin:/usr/local/bin:/bin:/usr/sbin:/sbin")
        );
    }

    #[test]
    fn path_keeps_its_order_and_adds_each_dir_once() {
        let once = path_with_system_dirs(std::ffi::OsStr::new("/sbin:/a:/usr/sbin"));
        let twice = path_with_system_dirs(&once);
        assert_eq!(once, twice, "a second pass adds nothing");
        let s = once.to_string_lossy().to_string();
        assert!(s.starts_with("/sbin:/a:/usr/sbin:"), "{s}");
        assert_eq!(
            s.matches("/sbin").count(),
            2,
            "/sbin once, /usr/sbin once: {s}"
        );
    }

    #[test]
    fn unset_path_gets_the_system_dirs() {
        let got = path_with_system_dirs(std::ffi::OsStr::new(""));
        assert_eq!(
            got,
            std::ffi::OsStr::new("/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin")
        );
    }

    #[test]
    fn the_breakdown_opens_only_worktrees_and_declared_caches() {
        // #248: walking home made macOS ask for TCC folders (#235) and network volumes (#240).
        // Only registered worktrees and the declared caches are handed to dust.
        let dir = tempfile::tempdir().unwrap();
        let real_home = dir.path().canonicalize().unwrap();
        let home = real_home.as_path();
        let mk = |p: &str| std::fs::create_dir_all(home.join(p)).unwrap();
        for d in [
            "Desktop",
            "Documents",
            "Downloads",
            "Pictures",
            "Movies",
            "Music",
            "Library/Mail",
            "Library/Containers",
            "OrbStack",
            "code",
            ".cache",
            ".npm",
            "Library/Developer/Xcode/DerivedData",
            "code/app/.worktree/feature/nested",
            "code/bare/.worktree/other",
            "unregistered/.worktree/hidden",
            "Library/Application Support/Google/Chrome-headless",
            "Library/Application Support/AddressBook",
            "code/app/.claude/worktrees/sub",
            "code/bare",
            "code/linked/.claude",
        ] {
            mk(d);
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(home.join("Music"), home.join("code/app/.worktree/tunes"))
                .unwrap();
            std::os::unix::fs::symlink(home.join("Documents"), home.join(".maestro")).unwrap();
            std::os::unix::fs::symlink(
                home.join("code/app/.worktree"),
                home.join("code/linked/.worktree"),
            )
            .unwrap();
        }
        // ~/.npm sits on a mount home is not on: never scanned, like ~/OrbStack.
        let mounts: HashSet<PathBuf> = [home.join("OrbStack"), home.join(".npm")].into();
        // The checkouts the host serves: Claude Code's subagent worktrees inside each are
        // measured; a checkout without them, or with them behind a symlink, adds nothing.
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            home.join("code/app/.claude/worktrees"),
            home.join("code/linked/.claude/worktrees"),
        )
        .unwrap();
        let checkouts = ["app", "bare", "linked", "gone"].map(|c| home.join("code").join(c));

        // The `ios` preset off (the default): only the generic caches are measured.
        let (_, caches) = disk_roots(home, &checkouts, &mounts, false);
        assert_eq!(caches, vec![home.join(".cache")]);
        let (trees, caches) = disk_roots(home, &checkouts, &mounts, true);
        assert_eq!(
            trees,
            vec![
                home.join("code/app/.claude/worktrees"),
                home.join("code/app/.worktree"),
                home.join("code/bare/.worktree"),
            ]
        );
        let protected = registered_worktree_roots(&checkouts[..2]).unwrap();
        let app_tree = home.join("code/app/.worktree/feature/nested");
        let requested = home.join("code/bare/requested");
        let spawned = HashSet::from([requested.to_string_lossy().into_owned()]);
        assert!(is_protected_tree(
            &app_tree.to_string_lossy(),
            &protected,
            &spawned
        ));
        assert!(is_protected_tree(
            &requested.join("src").to_string_lossy(),
            &protected,
            &spawned
        ));
        assert!(!is_protected_tree(
            &home.join("unregistered/.worktree/hidden").to_string_lossy(),
            &protected,
            &spawned
        ));
        #[cfg(unix)]
        {
            assert!(!path_without_symlinks(
                &home.join("code/app/.worktree/tunes")
            ));
            assert!(
                registered_worktree_roots(&checkouts[2..3]).is_err(),
                "a symlinked root must defer sweep"
            );
        }
        assert!(
            registered_worktree_roots(&checkouts[3..]).is_err(),
            "a missing checkout must defer sweep"
        );
        assert_eq!(
            caches,
            vec![
                home.join(".cache"),
                home.join("Library/Application Support/Google/Chrome-headless"),
                home.join("Library/Developer/Xcode/DerivedData")
            ]
        );
        // The generic list names no iOS cache; the preset adds exactly today's five.
        assert_eq!(
            CACHE_ROOTS,
            [
                ".cache",
                ".npm",
                ".bun/install/cache",
                ".cargo/registry",
                "Library/Caches/agent-fleet"
            ]
        );
        assert_eq!(IOS_CACHE_ROOTS.len(), 5);
        // The declared lists themselves name no TCC folder.
        for c in CACHE_ROOTS.iter().chain(&IOS_CACHE_ROOTS) {
            assert!(
                [
                    "Desktop",
                    "Documents",
                    "Downloads",
                    "Pictures",
                    "Movies",
                    "Music"
                ]
                .iter()
                .all(|d| !Path::new(c).starts_with(d)),
                "{c}"
            );
            assert!(
                !c.starts_with("Library/")
                    || c.starts_with("Library/Caches/")
                    || c.starts_with("Library/Developer/")
                    || c.starts_with("Library/Application Support/Google/"),
                "{c}"
            );
        }
        // A worktrees dir on a mount home is not on is not scanned at all.
        let off: HashSet<PathBuf> = [home.join("code")].into();
        assert!(disk_roots(home, &checkouts, &off, true).0.is_empty());
        // A mount that holds home itself (the root fs, a data volume) is not foreign.
        let up: HashSet<PathBuf> = [home.parent().unwrap().to_path_buf()].into();
        assert_eq!(disk_roots(home, &checkouts, &up, true).0.len(), 3);
        // No home at all: nothing.
        let gone = home.join("gone");
        assert_eq!(
            disk_roots(&gone, &[], &HashSet::new(), true),
            (vec![], vec![])
        );
        // dust never crosses into a mount nested deeper in a root, and takes no path filter.
        let args = dust_args(&trees, 12, 0);
        assert!(args.contains(&"-x".into()));
        assert!(!args.contains(&"-X".into()));

        assert_eq!(
            parse_mounts(
                "auto_home /System/Volumes/Data/home autofs rw 0 0\nOrbStack:/OrbStack /home/k/Orb\\040Stack nfs rw 0 0\n/dev/sda1 / ext4 rw 0 0\n"
            ),
            HashSet::from([
                PathBuf::from("/System/Volumes/Data/home"),
                PathBuf::from("/home/k/Orb Stack")
            ])
        );
    }

    /// This machine's real breakdown and its time (#248: under 10 s on the Mac). Ignored: it
    /// reads the live worktrees and caches. `CHECKOUTS=a:b cargo test real_breakdown -- --ignored
    /// --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn real_breakdown_meets_its_budget() {
        let checkouts: Vec<PathBuf> = std::env::var_os("CHECKOUTS")
            .map(|v| std::env::split_paths(&v).collect())
            .unwrap_or_default();
        // Three breakdowns sharing one memory, as three of the host's 30-minute runs would.
        let mut sizes = Sizes::new();
        for run in 1..=3 {
            let t = Instant::now();
            let entries = dust_breakdown(
                std::env::temp_dir(),
                checkouts.clone(),
                true,
                &BTreeMap::new(),
                &mut sizes,
            )
            .await;
            let took = t.elapsed();
            if run == 3 {
                for e in &entries {
                    println!("{:>9} {:>6.1} GB  {}", e.root, e.bytes as f64 / 1e9, e.path);
                }
            }
            println!("run {run}: {} entries in {took:.1?}", entries.len());
            assert!(took < DUST_TIMEOUT + Duration::from_secs(1), "{took:?}");
        }
    }

    #[test]
    fn a_breakdown_measures_the_never_measured_first_and_a_hopeless_root_last() {
        let [a, b, c, d] = ["/a", "/b", "/c", "/d"].map(PathBuf::from);
        let t = Instant::now();
        let at = |s| RootSize {
            at: Some(t + Duration::from_secs(s)),
            ..RootSize::default()
        };
        // /a measured last, /b before it; /c timed out on leftover time and was never measured;
        // /d timed out with the whole budget to itself, so it goes behind everything.
        let gave_up = RootSize {
            gave_up: true,
            ..RootSize::default()
        };
        let sizes: Sizes = [
            (a.clone(), at(2)),
            (b.clone(), at(1)),
            (c.clone(), RootSize::default()),
            (d.clone(), gave_up),
        ]
        .into();
        let roots = [&d, &a, &b, &c].map(|p| (p.clone(), "cache")).to_vec();
        let order: Vec<PathBuf> = scan_order(roots, &sizes).into_iter().map(|r| r.0).collect();
        assert_eq!(order, vec![c, b, a, d]);
    }

    #[test]
    fn cache_dust_is_split_into_agent_owned_dirs_and_the_unowned_remainder() {
        let agents = BTreeMap::from([("dv-1".to_string(), Some("agent:h/s/dv-1".to_string()))]);
        let json = r#"{"size":"100B","name":"/h/.cache","children":[
            {"size":"40B","name":"/h/.cache/dv-1-shots","children":[]},
            {"size":"30B","name":"/h/.cache/other","children":[]},
            {"size":"10B","name":"/h/.cache/dv-10","children":[]}
        ]}"#;
        let got = split_cache_dust(Path::new("/h/.cache"), json, &agents);
        let owned = got
            .iter()
            .find(|e| e.path == "/h/.cache/dv-1-shots")
            .expect("attributed dir");
        assert_eq!(owned.bytes, 40);
        assert_eq!(owned.agent.as_deref(), Some("agent:h/s/dv-1"));
        let rest = got
            .iter()
            .find(|e| e.path == "/h/.cache")
            .expect("unowned remainder");
        assert_eq!(rest.bytes, 60, "the owned child leaves the total");
        assert_eq!(rest.agent, None);
        assert!(!got.iter().any(|e| e.path == "/h/.cache/dv-10"));
    }

    #[test]
    fn swap_and_other_complete_the_breakdown() {
        let e = |root: &str, path: &str, bytes| DiskEntry {
            root: root.into(),
            path: path.into(),
            bytes,
            agent: None,
        };
        let measured = vec![e("worktrees", "/w/a", 100), e("cache", "/c", 50)];
        assert_eq!(
            with_swap_and_other(measured.clone(), 30, 1000),
            vec![
                e("worktrees", "/w/a", 100),
                e("cache", "/c", 50),
                e("swap", "swap", 30),
                e("other", "other", 820),
            ]
        );
        // No swap is no line; what was measured past `used` (APFS clones) leaves no "other".
        assert_eq!(with_swap_and_other(measured.clone(), 0, 120), measured,);
    }

    #[test]
    fn doorbell_is_prefixed() {
        let d = doorbell(
            "agent:h/s/lead",
            "agent:h/s/impl",
            "REVIEW",
            "task:p/7",
            "please look",
            "01ABC",
        );
        assert_eq!(
            d,
            "[agent-fleet lead→impl] REVIEW task:p/7: please look (event 01ABC; ack: agent-fleet read)"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_agy_probe_keeps_output_when_the_login_wait_is_killed() {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("agy");
        let printed = dir.path().join("printed");
        // It prints, says so through `printed`, then waits for a code that never comes. The
        // probe is stopped only once it has printed: no wall-clock budget to lose under load
        // (#289, #323).
        crate::write_script(
            &program,
            &format!(
                "#!/bin/sh\nprintf '%s' '{{\"status\":\"ERROR\",\"response\":\"\",\"error\":\"authentication failed or timed out\"}}'\n: > '{}'\nexec sleep 30\n",
                printed.display()
            ),
        );
        let stop = async {
            while !printed.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let q = agy_probe_cmd(&program, "h".into(), stop).await.unwrap();
        assert!(
            q.exhausted && q.windows.is_empty(),
            "the partial output still proves the host is logged out"
        );
    }

    #[tokio::test]
    async fn a_killed_probe_takes_its_process_group_with_it() {
        // #342: a helper the probed program started, holding its stdout open, dies with it.
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("agy");
        let helper = dir.path().join("helper");
        let printed = dir.path().join("printed");
        crate::write_script(
            &program,
            &format!(
                "#!/bin/sh\nsleep 30 &\necho $! > '{}'\nprintf '%s' '{{\"status\":\"ERROR\",\"response\":\"\",\"error\":\"authentication failed or timed out\"}}'\n: > '{}'\nexec sleep 30\n",
                helper.display(),
                printed.display()
            ),
        );
        let stop = async {
            while !printed.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        assert!(agy_probe_cmd(&program, "h".into(), stop).await.is_some());
        let pid: i32 = std::fs::read_to_string(&helper)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SIGKILL is sent before the probe returns; init reaps the helper soon after. The
        // ceiling only bounds a failure: the helper's own sleep is 30 s.
        let gone = |pid: i32| {
            // SAFETY: signal 0 only checks that the pid exists.
            let alive = unsafe { libc::kill(pid, 0) } == 0;
            let zombie = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .is_ok_and(|o| {
                    String::from_utf8_lossy(&o.stdout)
                        .trim_start()
                        .starts_with('Z')
                });
            !alive || zombie
        };
        let until = std::time::Instant::now() + Duration::from_secs(20);
        while !gone(pid) && std::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(gone(pid), "helper {pid} outlived the probe");
    }

    /// A tell from `lead` to `a`, as `agent-fleet tell` writes it.
    fn tell(kind: &str) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/lead".into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: "agent:h/s/a".into(),
                kind: kind.into(),
                reference: "x".into(),
                text: "hi".into(),
                closes: Vec::new(),
                group: None,
            }),
        )
    }

    /// The root-coordinator role event for `root`.
    fn coordinator_role(root: &str) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: root.into(),
            },
            "p",
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: root.into(),
                level: Some(Level::RootCoordinator),
                lead: None,
                domain: None,
            }),
        )
    }

    /// A relayed tell to `coordinator`, as another agent writes it, timestamped `at`.
    fn relay_to_coordinator(kind: &str, text: &str, at: chrono::DateTime<chrono::Utc>) -> Event {
        let mut tell = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/worker".into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: COORDINATOR.into(),
                kind: kind.into(),
                reference: "owner/repo#1".into(),
                text: text.into(),
                closes: Vec::new(),
                group: None,
            }),
        )
        .into_event();
        tell.ts = at;
        tell
    }

    async fn host_with_delivered_oc(
        dir: &Path,
        active: bool,
        ago_min: i64,
        rings: u32,
        read: bool,
        managed: bool,
    ) -> (
        Arc<Host>,
        crate::opencode_fake::FakeOc,
        tokio::task::JoinHandle<()>,
    ) {
        let (host, fake, _) = host_on_oc(dir).await;
        fake.set_active("ses_a", active);
        let now = Utc::now();
        let mut sent = tell("ASK").into_event();
        sent.ts = now - chrono::Duration::hours(1);
        let agent = "agent:h/s/a";
        let generation = host.panes.read().running("ses_a").unwrap().session.clone();
        let mut events = vec![sent.clone()];
        for (id, level, lead) in [
            (agent, Level::Implementer, Some("agent:h/s/lead")),
            ("agent:h/s/lead", Level::RootCoordinator, None),
        ]
        .into_iter()
        .filter(|_| managed)
        {
            events.push(
                Envelope::new(
                    Actor {
                        kind: ActorKind::Agent,
                        id: id.into(),
                    },
                    "p",
                    Known::AgentRole(AgentRole {
                        model_role: None,
                        agent: id.into(),
                        level: Some(level),
                        lead: lead.map(str::to_owned),
                        domain: None,
                    }),
                )
                .into_event(),
            );
        }
        for _ in 0..rings {
            let mut delivered = host
                .presence(Known::MsgDelivered(MsgDelivered {
                    to: agent.into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: Some(generation.clone()),
                }))
                .re(&sent.id)
                .into_event();
            delivered.ts = now - chrono::Duration::minutes(ago_min);
            events.push(delivered);
        }
        if read {
            let mut receipt = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: agent.into(),
                },
                "p",
                Known::MsgRead(MsgRead {}),
            )
            .re(&sent.id)
            .into_event();
            receipt.ts = now - chrono::Duration::minutes(ago_min - 1);
            events.push(receipt);
        }
        for event in events {
            host.replica.lock().unwrap().append(&event).unwrap();
        }
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        (host, fake, task)
    }
    #[tokio::test]
    async fn mail_restart_distinguishes_generations_but_fences_legacy_intents() {
        for (legacy, proven) in [(false, true), (false, false), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let (host, fake, _) = host_on_oc(dir.path()).await;
            let sent = tell("OK").into_event();
            let id = sent.id.clone();
            host.replica.lock().unwrap().append(&sent).unwrap();
            let old = Key {
                to: "agent:h/s/a".into(),
                session: "ses_a".into(),
                life: 0,
                generation: (!legacy).then(|| "old-generation".into()),
            };
            if !legacy {
                let old_id = format!("fleet-ring-{id}-0-ses_a-old-generation");
                fake.oc
                    .synthetic(
                        "ses_a",
                        &old_id,
                        "old",
                        "Fleet mail",
                        crate::opencode::Delivery::Steer,
                    )
                    .await
                    .unwrap();
                if proven {
                    assert!(fake.deliver(&format!("msg_{old_id}"), true));
                }
            }
            let mut saved = BTreeMap::new();
            saved.insert(id, Saved::Legacy((old, None, None)));
            write_unseen(dir.path(), &saved).unwrap();
            let task = tokio::spawn(host.clone().delivery_loop());
            for _ in 0..100 {
                host.wake.notify_one();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                fake.enqueues(),
                if proven {
                    2
                } else if legacy {
                    0
                } else {
                    1
                },
                "an unresolved or legacy input must remain fenced"
            );
            task.abort();
        }
    }

    #[tokio::test]
    async fn mail_restart_waits_after_definite_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let sent = tell("OK").into_event();
        let id = sent.id.clone();
        host.replica.lock().unwrap().append(&sent).unwrap();
        let generation = host.session_of("agent:h/s/a").unwrap();
        let key = Key {
            to: "agent:h/s/a".into(),
            session: "ses_a".into(),
            life: 0,
            generation: Some(generation),
        };
        let mut saved = BTreeMap::new();
        saved.insert(id, Saved::Retry((key, None, None, true)));
        write_unseen(dir.path(), &saved).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..20 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 0, "restart must not erase the retry delay");
        assert!(
            until(|| {
                host.wake.notify_one();
                fake.enqueues() == 1
            })
            .await,
            "a definite rejection may be retried after the delay"
        );
        task.abort();
    }

    #[tokio::test]
    async fn mail_rejection_is_persisted_only_after_the_submission_fence() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _, _) = host_on_oc(dir.path()).await;
        let mut key = host.key_of("agent:h/s/a");
        key.generation = host.session_of("agent:h/s/a");
        let mut ring = Ring::default();
        assert!(ring.apply("mail", Move::Unsee { key, cycle: None }));
        let mut rings = HashMap::from([("mail".to_string(), ring)]);
        let mut saved = Vec::new();
        assert!(host.save_unseen(&rings, &mut saved));
        assert!(matches!(
            load_unseen(dir.path()).unwrap()["mail"].state,
            Delivery::Unseen { .. }
        ));
        assert!(rings.get_mut("mail").unwrap().apply("mail", Move::Rejected));
        assert!(host.save_unseen(&rings, &mut saved));
        let restored = load_unseen(dir.path()).unwrap();
        assert!(matches!(restored["mail"].state, Delivery::Retry { .. }));
        assert!(restored["mail"].tried.unwrap().elapsed() < RETRY_AFTER);
    }

    #[test]
    fn mail_legacy_unseen_and_invalid_retry_are_not_treated_as_rejections() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(UNSEEN),
            r#"{"old":[{"to":"a","session":"ses_a"},null,null]}"#,
        )
        .unwrap();
        let rings = load_unseen(dir.path()).unwrap();
        assert!(matches!(rings["old"].state, Delivery::Unseen { .. }));
        std::fs::write(
            dir.path().join(UNSEEN),
            r#"{"bad":[{"to":"a","session":"ses_a"},null,null,false]}"#,
        )
        .unwrap();
        assert!(load_unseen(dir.path()).is_err());
    }

    /// #504: a ring seen but not reported is still not typed again after a restart.
    #[tokio::test]
    async fn an_unreported_delivery_is_not_typed_again_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, fake, _) = host_on_oc(dir.path()).await;
        let sent = tell("OK").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        connect_seeded_hub(&mut host, dir.path()).await;
        let generation = host.session_of("agent:h/s/a").unwrap();
        fake.fail_after_enqueue(true);
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| fake.enqueues() == 1).await,
            "first enqueue reached V2"
        );
        assert_eq!(
            delivered_count(&host),
            0,
            "a lost response proves no delivery"
        );
        let wire_id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_string();
        first.abort();
        let _ = first.await;
        fake.fail_after_enqueue(false);
        let Host {
            cfg,
            client,
            replica,
            ..
        } = Arc::try_unwrap(host)
            .ok()
            .expect("delivery loop released the old host");
        drop(replica);
        let reopened = Store::open(&cfg.replica).unwrap();
        let host = Arc::new(Host::new(cfg, client, reopened));
        host.inventory().await.unwrap();
        assert_eq!(host.session_of("agent:h/s/a"), Some(generation));
        assert!(host.panes.write().await.running("ses_a").is_some());
        let second = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1, "restart must reuse the saved input ID");
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert_eq!(
            delivered_count(&host),
            0,
            "queued input has not started a turn"
        );
        assert!(fake.deliver(&wire_id, true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "the same input's proven turn must be reported");
        assert_eq!(
            fake.enqueues(),
            1,
            "a proven turn must not enqueue a duplicate"
        );
        second.abort();
    }

    /// A queued V2 input with an unknown response outcome remains idempotent
    /// across a host restart and a transition to idle.
    #[tokio::test]
    async fn a_queued_ring_with_a_lost_response_is_not_enqueued_twice() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        fake.fail_after_enqueue(true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        assert_eq!(fake.inbox("ses_a")[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 0);
        first.abort();
        let _ = first.await;
        fake.fail_after_enqueue(false);
        fake.set_active("ses_a", false);
        let second = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..250 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            1,
            "the same queued input is not submitted twice"
        );
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert_eq!(
            delivered_count(&host),
            0,
            "the queued input has not started a turn"
        );
        second.abort();
    }

    /// #504: a queued ring that cannot be written down first is not typed.
    #[tokio::test]
    async fn a_queued_ring_that_cannot_be_saved_is_not_typed() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        std::fs::create_dir(dir.path().join(format!(".{UNSEEN}.tmp"))).unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            0,
            "an intent that cannot be saved must not reach V2"
        );
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    /// A proven old-generation input is not an acknowledgement for its replacement.
    #[tokio::test]
    async fn a_replaced_generation_cannot_inherit_an_old_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        let replacement = Local {
            agent: "agent:h/s/a".into(),
            state: AgentState::Idle,
            working: 0,
            epoch: 2,
            session: "replacement-generation".into(),
            name: Some("a".into()),
            seen: 2,
        };
        assert!(
            host.panes
                .write()
                .await
                .apply("ses_a", PaneMove::Detected(replacement))
        );
        assert!(fake.deliver(&id, true));
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    /// An acknowledgement owed to a former coordinator cannot follow the role.
    #[tokio::test]
    async fn a_role_handover_rejects_the_old_holders_owed_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.insert_session("ses_b", "b", "h", "s", "test");
        let up_b = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/b".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_b".into()),
        }));
        let generation_b = up_b.id.clone();
        assert!(host.publish(up_b).await);
        assert!(host.panes.write().await.apply(
            "ses_b",
            PaneMove::Detected(Local {
                agent: "agent:h/s/b".into(),
                state: AgentState::Idle,
                working: 0,
                epoch: 1,
                session: generation_b,
                name: Some("b".into()),
                seen: 1,
            })
        ));
        assert!(host.heard_session("agent:h/s/b", "ses_b", Instant::now()));
        let mut sent = tell("OK");
        let Known::MsgSent(msg) = &mut sent.body else {
            unreachable!()
        };
        msg.to = COORDINATOR.into();
        let id = sent.id.clone();
        let generation = host.panes.read().running("ses_a").unwrap().session.clone();
        for event in [
            coordinator_role("agent:h/s/a").into_event(),
            sent.into_event(),
        ] {
            host.replica.lock().unwrap().append(&event).unwrap();
        }
        assert_eq!(
            host.view().unwrap().state.recipient(COORDINATOR),
            Some("agent:h/s/a")
        );
        assert!(host.view().unwrap().state.mail[&id].queued());
        let mut ring = Ring {
            state: Delivery::Delivered {
                key: host.key_of("agent:h/s/a"),
                cycle: None,
                ring: MsgDelivered {
                    to: "agent:h/s/a".into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: Some(generation),
                },
                written: None,
            },
            ..Ring::default()
        };
        let mut moved = coordinator_role("agent:h/s/b").into_event();
        moved.ts += chrono::Duration::seconds(1);
        host.replica.lock().unwrap().append(&moved).unwrap();
        assert_eq!(
            host.view().unwrap().state.recipient(COORDINATOR),
            Some("agent:h/s/b")
        );
        host.write_ring(&mut ring, &id, "test").await;
        assert_eq!(delivered_count(&host), 0);
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| !fake.inbox("ses_b").is_empty()).await,
            "the new holder is rung"
        );
        assert!(fake.inbox("ses_a").is_empty(), "the old holder is not rung");
        let input = fake.inbox("ses_b")[0]["id"].as_str().unwrap().to_owned();
        assert!(fake.deliver(&input, true));
        let mut confirmed = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                confirmed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(confirmed, "the new holder's own turn is reported");
        task.abort();
    }

    fn delivered_count(host: &Host) -> usize {
        types(host).iter().filter(|t| *t == "msg.delivered").count()
    }

    #[tokio::test]
    async fn an_unread_tell_is_retransmitted_after_its_backoff_and_a_read_one_never_is() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, task) = host_with_delivered_oc(dir.path(), false, 6, 1, false, true).await;
        assert!(
            until(|| fake.enqueues() == 1).await,
            "first backoff expired"
        );
        let queued = fake.inbox("ses_a");
        assert_eq!(queued.len(), 1);
        assert!(
            queued[0]["payload"]["text"]
                .as_str()
                .unwrap()
                .contains("agent-fleet read")
        );
        assert_eq!(
            delivered_count(&host),
            1,
            "the retransmission is not yet proven"
        );
        assert!(fake.deliver(queued[0]["id"].as_str().unwrap(), true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 2 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "a proven retransmission is a second delivery");
        assert_eq!(fake.enqueues(), 1);
        task.abort();
        for (active, age, count, read) in [
            (true, 50, 1, true),
            (false, 120, MAX_RINGS, false),
            (false, 6, 2, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (_host, fake, task) =
                host_with_delivered_oc(dir.path(), active, age, count, read, true).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                fake.enqueues(),
                0,
                "read, exhausted or still in backoff: {active} {age} {count} {read}"
            );
            task.abort();
        }
    }

    /// #460: an agent stopped on its account cannot read; its unread tell is not typed again
    /// until it works.
    #[tokio::test]
    async fn an_agent_stopped_on_its_account_is_not_rung_again() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, task) = host_with_delivered_oc(dir.path(), false, 6, 1, false, true).await;
        // The loop has not run yet (one thread, no await since its spawn).
        let sig = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentSignal(AgentSignal {
                agent: "agent:h/s/a".into(),
                program: "claude".into(),
                signal: "account".into(),
                detail: Some("authentication_failed".into()),
            }),
        )
        .into_event();
        host.replica.lock().unwrap().append(&sig).unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(fake.enqueues(), 0);
        task.abort();
    }

    #[tokio::test]
    async fn an_unmanaged_pane_is_never_re_rung() {
        // a is `agent.up` only — no spawn record, no role: its tell's first ring was the
        // named delivery; the fleet never re-rings it on its own.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake, task) =
            host_with_delivered_oc(dir.path(), false, 6, 1, false, false).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(fake.enqueues(), 0);
        task.abort();
    }

    #[tokio::test]
    async fn a_busy_session_queues_an_unread_retransmission_until_its_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, task) = host_with_delivered_oc(dir.path(), true, 6, 1, false, true).await;
        assert!(until(|| fake.enqueues() == 1).await);
        let queued = fake.inbox("ses_a");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0]["delivery"], "queue");
        assert_eq!(
            delivered_count(&host),
            1,
            "the prior delivery is not proof for a retransmission"
        );
        assert!(fake.deliver(queued[0]["id"].as_str().unwrap(), true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 2 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "the retransmission's own turn is recorded");
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[test]
    fn a_hand_over_id_is_the_same_for_the_same_set_and_new_for_a_larger_one() {
        let (a, b, c) = (
            ulid::Ulid::new().to_string(),
            ulid::Ulid::new().to_string(),
            ulid::Ulid::new().to_string(),
        );
        let ab = dead_letter_id(&[a.clone(), b.clone()]);
        assert_eq!(ab, dead_letter_id(&[b.clone(), a.clone()]), "any order");
        assert_ne!(
            ab,
            dead_letter_id(&[a.clone(), b.clone(), c]),
            "a larger set is a new event"
        );
        assert_ne!(ab, dead_letter_id(std::slice::from_ref(&a)));
        assert!(ulid::Ulid::from_string(&ab).is_ok());
        let first = ulid::Ulid::from_string(&a).unwrap().timestamp_ms();
        assert_eq!(ulid::Ulid::from_string(&ab).unwrap().timestamp_ms(), first);
        // Pinned: every host, every build, computes the same id.
        assert_eq!(
            dead_letter_id(&["01M7TX00000000000000000000".into()]),
            "01M7TX0000HT0BP7S8N0Q4DNT9"
        );
    }

    #[test]
    fn retransmits_back_off_from_five_minutes_doubling_to_an_hour() {
        let m = chrono::Duration::minutes;
        let got: Vec<_> = (1..=6).map(retransmit_after).collect();
        assert_eq!(got, vec![m(5), m(10), m(20), m(40), m(60), m(60)]);
    }

    fn types(host: &Host) -> Vec<String> {
        host.replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .iter()
            .map(|e| match &e.body {
                Body::Known(k) => k.type_name().to_string(),
                Body::Unknown(_) => "?".into(),
            })
            .collect()
    }

    #[tokio::test]
    async fn an_idle_agent_is_rung_once_and_delivery_follows_logged_working() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        let sent = tell("FYI").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let queued = fake.inbox("ses_a");
        assert_eq!(queued[0]["delivery"], "steer");
        assert!(
            queued[0]["payload"]["text"]
                .as_str()
                .unwrap()
                .starts_with("[agent-fleet lead→a] FYI x: hi")
        );
        assert!(host.observe("ses_a", epoch, AgentState::Working).await);
        assert_eq!(
            delivered_count(&host),
            0,
            "working alone is not the input's turn"
        );
        let id = queued[0]["id"].as_str().unwrap();
        assert!(fake.deliver(id, true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            delivered,
            "the matching input and response must be reported"
        );
        let events = types(&host);
        assert!(
            events.iter().position(|x| x == "agent.state").unwrap()
                < events.iter().position(|x| x == "msg.delivered").unwrap()
        );
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn a_status_report_that_waited_out_a_reconnect_goes_to_the_coordinator_in_a_digest() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let mut sent = tell("MERGED").into_event();
        sent.ts -= chrono::Duration::hours(20);
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        let digests = || {
            host.replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .into_iter()
                .filter_map(|e| match e.body {
                    Body::Known(Known::MsgSent(m)) if m.kind == "DEADLETTER" => Some(m),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        for _ in 0..200 {
            if !digests().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        for _ in 0..3 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let got = digests();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(
            got[0]
                .text
                .starts_with("1 status report unread over 6 h:\n- 20h"),
            "{}",
            got[0].text
        );
        assert_eq!(got[0].closes.len(), 1);
        assert!(fake.enqueues() == 0, "a 20 h old MERGED rang");
        assert!(
            !types(&host).contains(&"msg.delivered".to_string()),
            "nothing is closed unrung"
        );
        task.abort();
    }

    #[tokio::test]
    async fn an_expired_tell_goes_to_the_coordinator_once_and_is_never_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let mut sent = tell("ASK").into_event();
        sent.ts -= chrono::Duration::hours(25);
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        let dead = || {
            let log = host.replica.lock().unwrap().all().unwrap();
            log.into_iter()
                .filter(
                    |e| matches!(&e.body, Body::Known(Known::MsgSent(m)) if m.kind == "DEADLETTER"),
                )
                .collect::<Vec<_>>()
        };
        for _ in 0..200 {
            if !dead().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // More passes: it is handed over once, never again.
        for _ in 0..3 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let got = dead();
        assert_eq!(got.len(), 1, "{got:?}");
        let Body::Known(Known::MsgSent(m)) = &got[0].body else {
            unreachable!()
        };
        assert_eq!(m.to, "coordinator");
        assert!(m.text.contains("from agent:h/s/lead to agent:h/s/a") && m.text.ends_with("] hi"));
        assert!(fake.enqueues() == 0, "an expired tell is never rung");
        let view = host.view().unwrap();
        assert!(
            view.state.msgs().values().all(|m| m.kind == "DEADLETTER"),
            "the original is closed"
        );
        // A replay of the same hand-over is the same event: the hub keeps one.
        let orig = got[0].re.clone().unwrap();
        assert_eq!(dead_letter_id(&[orig]), got[0].id);
        task.abort();
    }

    /// `a`'s codex hook reporting `signal`, `ago` before now.
    fn codex_signal(signal: &str, ago: chrono::Duration) -> Event {
        let mut e = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::AgentSignal(AgentSignal {
                agent: "agent:h/s/a".into(),
                program: "codex".into(),
                signal: signal.into(),
                detail: None,
            }),
        )
        .into_event();
        e.ts -= ago;
        e
    }

    fn observed(host: &Host) -> Vec<AgentState> {
        host.replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .iter()
            .filter_map(|e| match &e.body {
                Body::Known(Known::MsgDelivered(d)) => Some(d.observed),
                _ => None,
            })
            .collect()
    }

    /// An old prompt and a working state are not proof of the V2 input's own turn.
    async fn ring_codex(dir: &Path, prompted: bool) -> (Arc<Host>, Vec<AgentState>) {
        let (host, fake, epoch) = host_on_oc(dir).await;
        host.replica
            .lock()
            .unwrap()
            .append(&codex_signal("prompt", chrono::Duration::hours(1)))
            .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&tell("ASK").into_event())
            .unwrap();
        fake.set_active("ses_a", true);
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        assert!(host.observe("ses_a", epoch, AgentState::Working).await);
        assert_eq!(
            delivered_count(&host),
            0,
            "old prompt and a working state do not prove this input"
        );
        if prompted {
            let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
            assert!(fake.deliver(&id, true));
            for _ in 0..400 {
                host.wake.notify_one();
                if delivered_count(&host) == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(delivered_count(&host), 1);
        } else {
            for _ in 0..120 {
                host.wake.notify_one();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(delivered_count(&host), 0);
        }
        assert_eq!(fake.enqueues(), 1);
        task.abort();
        let got = observed(&host);
        (host, got)
    }

    #[tokio::test]
    async fn a_codex_old_prompt_and_working_do_not_prove_a_new_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, got) = ring_codex(dir.path(), false).await;
        assert!(
            got.is_empty(),
            "without the matching input turn there is no delivery"
        );
        assert!(
            !host.view().unwrap().state.msgs().is_empty(),
            "the tell remains pending"
        );
        let dir = tempfile::tempdir().unwrap();
        let (host, got) = ring_codex(dir.path(), true).await;
        assert_eq!(got.len(), 1);
        assert_eq!(host.view().unwrap().state.unread().len(), 1);
    }

    #[tokio::test]
    async fn another_programs_old_prompt_does_not_prove_a_new_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        let mut old = codex_signal("prompt", chrono::Duration::hours(1));
        if let Body::Known(Known::AgentSignal(d)) = &mut old.body {
            d.program = "claude".into();
        }
        host.replica.lock().unwrap().append(&old).unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&tell("ASK").into_event())
            .unwrap();
        fake.set_active("ses_a", true);
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        assert!(host.observe("ses_a", epoch, AgentState::Working).await);
        assert_eq!(delivered_count(&host), 0);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        assert!(fake.deliver(&id, true));
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn a_busy_claude_agent_gets_the_tell_queued() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let queued = fake.inbox("ses_a");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 0);
        assert!(fake.deliver(queued[0]["id"].as_str().unwrap(), true));
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn v2_permission_is_session_scoped_and_clears() {
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_a", "a", "h", "s", "test");
        fake.insert_session("ses_b", "b", "h", "s", "test");
        use crate::opencode::{BlockReason, Status};
        assert_eq!(fake.oc.status("ses_a").await.unwrap(), Status::Idle);
        fake.set_permission("ses_a", true);
        assert_eq!(
            fake.oc.status("ses_a").await.unwrap(),
            Status::Blocked(BlockReason::Permission)
        );
        assert_eq!(fake.oc.status("ses_b").await.unwrap(), Status::Idle);
        fake.set_permission("ses_a", false);
        assert_eq!(fake.oc.status("ses_a").await.unwrap(), Status::Idle);
    }

    #[tokio::test]
    async fn v2_form_blocks_only_its_session_until_answered() {
        use crate::opencode::{BlockReason, Status};
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.insert_session("ses_b", "b", "h", "s", "test");
        fake.set_active("ses_a", true);
        fake.set_form("ses_a", true);
        assert_eq!(
            fake.oc.status("ses_a").await.unwrap(),
            Status::Blocked(BlockReason::Form)
        );
        assert_eq!(fake.oc.status("ses_b").await.unwrap(), Status::Idle);
        fake.set_permission("ses_a", true);
        assert_eq!(
            fake.oc.status("ses_a").await.unwrap(),
            Status::Blocked(BlockReason::Permission)
        );
        fake.set_permission("ses_a", false);
        assert_eq!(
            fake.oc.status("ses_a").await.unwrap(),
            Status::Blocked(BlockReason::Form)
        );
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 0);
        assert_eq!(delivered_count(&host), 0);
        fake.set_form("ses_a", false);
        assert_eq!(fake.oc.status("ses_a").await.unwrap(), Status::Working);
        for _ in 0..400 {
            host.wake.notify_one();
            if fake.enqueues() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(fake.inbox("ses_a")[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn a_busy_claude_agents_mail_is_scoped_by_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.insert_session("ses_b", "b", "h", "s", "test");
        fake.set_active("ses_a", true);
        fake.set_permission("ses_b", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert!(fake.inbox("ses_b").is_empty());
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn a_busy_claude_agent_on_a_dialog_is_not_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        fake.set_permission("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 0, "pending permission blocks input");
        assert_eq!(delivered_count(&host), 0);
        fake.set_permission("ses_a", false);
        for _ in 0..400 {
            host.wake.notify_one();
            if fake.enqueues() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(fake.inbox("ses_a")[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn a_queued_ring_that_never_shows_in_the_input_is_left_undelivered() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn an_unseen_queued_ring_is_never_typed_twice_and_is_acked_once_seen() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(delivered_count(&host), 0);
        assert!(fake.deliver(&id, false));
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            delivered_count(&host),
            0,
            "input history without a following assistant is not proof"
        );
        fake.respond("ses_a");
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn an_unseen_queued_ring_is_not_typed_again_when_the_agent_turns_idle() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        fake.set_active("ses_a", false);
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1, "no replacement after idle");
        assert_eq!(delivered_count(&host), 0);
        task.abort();
    }

    #[tokio::test]
    async fn a_stale_status_verdict_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, epoch) = host_on_oc(dir.path()).await;
        assert!(host.observe("ses_a", epoch, AgentState::Working).await);
        let state = |h: &Arc<Host>| h.view().unwrap().state.agents["agent:h/s/a"].state;
        let (pane, epoch) = {
            let panes = host.panes.read();
            let (p, l) = panes.agents().next().unwrap();
            (p.clone(), l.epoch)
        };
        host.observe_from(&pane, epoch, Some(AgentState::Idle), AgentState::Blocked)
            .await;
        assert_eq!(state(&host), AgentState::Working);
        host.observe_from(&pane, epoch, Some(AgentState::Working), AgentState::Blocked)
            .await;
        assert_eq!(state(&host), AgentState::Blocked);
    }

    #[tokio::test]
    async fn a_devin_rate_limit_blocks_mail_until_resumed() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let mut signal = codex_signal("rate_limit", chrono::Duration::zero());
        if let Body::Known(Known::AgentSignal(d)) = &mut signal.body {
            d.program = "devin".into();
            d.detail = Some("rate limit resets in 10 minutes".into());
        }
        host.replica.lock().unwrap().append(&signal).unwrap();
        let view = host.view().unwrap();
        let episode = &view.state.episodes["agent:h/s/a"];
        assert!(matches!(
            episode.cause,
            crate::state::EpisodeCause::RateLimit { .. }
        ));
        assert!(episode.detail.contains("10 minutes"));
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 0);
        let mut resumed = codex_signal("resumed", chrono::Duration::zero());
        if let Body::Known(Known::AgentSignal(d)) = &mut resumed.body {
            d.program = "devin".into();
        }
        host.replica.lock().unwrap().append(&resumed).unwrap();
        assert!(
            !host
                .view()
                .unwrap()
                .state
                .episodes
                .contains_key("agent:h/s/a")
        );
        for _ in 0..400 {
            host.wake.notify_one();
            if fake.enqueues() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1);
        assert_eq!(fake.inbox("ses_a")[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 0);
        assert_eq!(
            types(&host).iter().filter(|t| *t == "agent.signal").count(),
            2
        );
        task.abort();
    }

    #[tokio::test]
    async fn a_codex_quota_episode_keeps_its_recorded_reset() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let mut signal = codex_signal("quota", chrono::Duration::zero());
        if let Body::Known(Known::AgentSignal(d)) = &mut signal.body {
            d.detail = Some("usage limit resets in 125 minutes".into());
        }
        host.replica.lock().unwrap().append(&signal).unwrap();
        let view = host.view().unwrap();
        let sig = &view.state.episodes["agent:h/s/a"];
        assert_eq!(
            (
                sig.cause.kind(),
                sig.program.as_ref().map(|p| p.name.as_str())
            ),
            (crate::event::StuckCause::Quota, Some("codex"))
        );
        assert_eq!(
            crate::stuck::retry_in(&sig.detail).map(|d| d.num_minutes()),
            Some(125)
        );
        assert_eq!(
            types(&host).iter().filter(|t| *t == "agent.signal").count(),
            1
        );
        // The recorded quota itself must prevent delivery, even without a permission dialog.
        host.replica
            .lock()
            .unwrap()
            .append(&tell("TASK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 0);
        assert_eq!(delivered_count(&host), 0);
        host.replica
            .lock()
            .unwrap()
            .append(&codex_signal("resumed", chrono::Duration::zero()))
            .unwrap();
        assert!(
            !host
                .view()
                .unwrap()
                .state
                .episodes
                .contains_key("agent:h/s/a")
        );
        for _ in 0..400 {
            host.wake.notify_one();
            if fake.enqueues() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            1,
            "an explicit resume clears the quota block"
        );
        assert_eq!(delivered_count(&host), 0, "enqueue is not delivery");
        task.abort();
    }

    #[tokio::test]
    async fn a_limit_after_enqueue_does_not_hide_a_proven_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        let mut signal = codex_signal("quota", chrono::Duration::zero());
        if let Body::Known(Known::AgentSignal(d)) = &mut signal.body {
            d.detail = Some("usage limit resets in 125 minutes".into());
        }
        host.replica.lock().unwrap().append(&signal).unwrap();
        assert!(
            host.view()
                .unwrap()
                .state
                .episodes
                .contains_key("agent:h/s/a")
        );
        assert!(fake.deliver(&id, true));
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1, "existing turns still reconcile");
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn an_estimated_limit_reset_does_not_prove_recovery() {
        for kind in ["quota", "rate_limit"] {
            let dir = tempfile::tempdir().unwrap();
            let (host, fake, _) = host_on_oc(dir.path()).await;
            let mut signal = codex_signal(kind, chrono::Duration::minutes(20));
            if let Body::Known(Known::AgentSignal(d)) = &mut signal.body {
                d.detail = Some("limit resets in 10 minutes".into());
            }
            host.replica.lock().unwrap().append(&signal).unwrap();
            let view = host.view().unwrap();
            let stop = &view.state.episodes["agent:h/s/a"];
            assert!(stop.cause.until().is_some_and(|until| until < Utc::now()));
            host.replica
                .lock()
                .unwrap()
                .append(&tell("OK").into_event())
                .unwrap();
            let task = tokio::spawn(host.clone().delivery_loop());
            for _ in 0..120 {
                host.wake.notify_one();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                fake.enqueues(),
                0,
                "{kind}: elapsed estimate is not recovery"
            );
            assert_eq!(delivered_count(&host), 0);
            host.replica
                .lock()
                .unwrap()
                .append(&codex_signal("resumed", chrono::Duration::zero()))
                .unwrap();
            for _ in 0..400 {
                host.wake.notify_one();
                if fake.enqueues() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                fake.enqueues(),
                1,
                "{kind}: explicit recovery resumes delivery"
            );
            task.abort();
        }
    }

    #[tokio::test]
    async fn a_devin_expired_countdown_does_not_turn_unknown_status_into_idle() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        let at = chrono::Utc::now() - chrono::Duration::minutes(11);
        let stop = crate::state::signalled(
            "rate_limit",
            Some("rate limit resets in 10 minutes"),
            "devin",
            at,
        )
        .unwrap();
        let program = stop.program.as_ref().unwrap();
        assert_eq!(
            crate::stuck::recorded_reset(program),
            at + chrono::Duration::minutes(10)
        );
        assert!(host.observe("ses_a", epoch, AgentState::Blocked).await);
        fake.set_permission("ses_a", true);
        fake.fail_status(true);
        fake.push_event("ses_a", 1, "session.execution.started");
        let cursors = crate::opencode::CursorStore::open(dir.path()).unwrap();
        assert!(
            host.reconcile_oc_log("ses_a", epoch, &cursors)
                .await
                .is_err()
        );
        assert_eq!(cursors.get("s", "ses_a").unwrap(), None);
        assert_eq!(
            host.panes.read().running("ses_a").unwrap().state,
            AgentState::Blocked,
            "an expired estimate and unknown live state do not prove idle"
        );
        assert_eq!(fake.enqueues(), 0);
    }

    #[tokio::test]
    async fn a_devin_doorbell_is_proven_without_a_state_transition() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        assert!(host.observe("ses_a", epoch, AgentState::Working).await);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        assert_eq!(delivered_count(&host), 0);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        assert!(fake.deliver(&id, true));
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn a_busy_agent_queues_without_claiming_delivery_early() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let queued = fake.inbox("ses_a");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0]["delivery"], "queue");
        assert_eq!(
            delivered_count(&host),
            0,
            "queue acceptance is not delivery"
        );
        let id = queued[0]["id"].as_str().unwrap();
        assert!(fake.deliver(id, true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            delivered,
            "queued input becomes delivered only after its turn"
        );
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    /// Polls `f` for up to 4 s.
    async fn until(mut f: impl FnMut() -> bool) -> bool {
        for _ in 0..400 {
            if f() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    #[tokio::test]
    async fn a_busy_session_receives_its_queued_tell_once_at_its_next_turn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let inbox = fake.inbox("ses_a");
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0]["delivery"], "queue");
        let text = inbox[0]["payload"]["text"].as_str().unwrap();
        assert!(
            text.contains("[agent-fleet lead→a] OK x: hi") && text.contains("agent-fleet read")
        );
        assert_eq!(delivered_count(&host), 0, "acceptance is not delivery");
        assert!(fake.deliver(inbox[0]["id"].as_str().unwrap(), true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "the actual turn is delivered");
        for _ in 0..20 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 1);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn a_queued_tell_is_not_resubmitted_when_the_session_turns_idle() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        fake.set_active("ses_a", false);
        for _ in 0..140 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            1,
            "idle must not enqueue a replacement input"
        );
        assert_eq!(fake.inbox("ses_a").len(), 1);
        assert_eq!(delivered_count(&host), 0);
        assert!(fake.deliver(&id, true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 1 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn a_retransmit_to_a_working_session_is_queued_once_per_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, task) = host_with_delivered_oc(dir.path(), true, 6, 1, false, true).await;
        assert!(until(|| fake.enqueues() == 1).await);
        let inbox = fake.inbox("ses_a");
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0]["delivery"], "queue");
        assert_eq!(delivered_count(&host), 1);
        assert!(fake.deliver(inbox[0]["id"].as_str().unwrap(), true));
        let mut delivered = false;
        for _ in 0..400 {
            host.wake.notify_one();
            if delivered_count(&host) == 2 {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered);
        for _ in 0..20 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(delivered_count(&host), 2);
        assert_eq!(fake.enqueues(), 1);
        task.abort();
    }

    #[tokio::test]
    async fn permission_blocks_a_ring_and_read_before_enqueue_prevents_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_permission("ses_a", true);
        let sent = tell("OK").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..120 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            0,
            "a pending permission must block sending"
        );
        assert_eq!(delivered_count(&host), 0);
        let read = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::MsgRead(MsgRead {}),
        )
        .re(&sent.id)
        .into_event();
        host.replica.lock().unwrap().append(&read).unwrap();
        fake.set_permission("ses_a", false);
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            fake.enqueues(),
            0,
            "read before enqueue cancels the pending notification"
        );
        assert_eq!(delivered_count(&host), 0, "reading is not delivery");
        task.abort();
    }

    #[tokio::test]
    async fn a_previous_runs_queued_input_is_reconciled_without_duplicate() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        let sent = tell("OK").into_event();
        host.replica.lock().unwrap().append(&sent).unwrap();
        fake.set_active("ses_a", true);
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() == 1).await);
        let id = fake.inbox("ses_a")[0]["id"].as_str().unwrap().to_owned();
        first.abort();
        let _ = first.await;
        let second = tokio::spawn(host.clone().delivery_loop());
        for _ in 0..150 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fake.enqueues(), 1, "restart reconciles the same ID");
        assert_eq!(fake.inbox("ses_a")[0]["id"], id);
        assert_eq!(delivered_count(&host), 0);
        second.abort();
    }

    #[tokio::test]
    async fn an_unread_tell_goes_back_to_its_sender_once_and_stays_queued() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.insert_session("ses_lead", "lead", "h", "s", "test");
        let lead = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/lead".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_lead".into()),
        }));
        assert!(host.publish(lead).await);
        // The sender is in the fleet tree (a role chained to the root): the UNREAD letter may ring it.
        for (agent, level, lead) in [
            ("agent:h/s/lead", Level::DomainLead, Some("agent:h/s/root")),
            ("agent:h/s/root", Level::RootCoordinator, None),
        ] {
            host.replica
                .lock()
                .unwrap()
                .append(
                    &Envelope::new(
                        Actor {
                            kind: ActorKind::Agent,
                            id: agent.into(),
                        },
                        "p",
                        Known::AgentRole(AgentRole {
                            model_role: None,
                            agent: agent.into(),
                            level: Some(level),
                            lead: lead.map(Into::into),
                            domain: None,
                        }),
                    )
                    .into_event(),
                )
                .unwrap();
        }
        let mut msg = tell("ASK").into_event();
        msg.ts -= chrono::Duration::minutes(11);
        host.replica.lock().unwrap().append(&msg).unwrap();
        // Delivered 11 min ago and still unread: the recipient had its 10 min.
        let mut delivered = host
            .presence(Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/a".into(),
                observed: AgentState::Idle,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: Some(host.panes.read().running("ses_a").unwrap().session.clone()),
            }))
            .re(&msg.id)
            .into_event();
        delivered.ts -= chrono::Duration::minutes(11);
        host.replica.lock().unwrap().append(&delivered).unwrap();
        let task = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| host.view().unwrap().state.escalated.contains(&msg.id)).await);
        for _ in 0..2 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let v = host.view().unwrap();
        let letter = dead_letter_id(&[msg.id.clone(), crate::state::UNREAD.into()]);
        let back: Vec<&crate::state::Msg> = v
            .state
            .queued()
            .map(|(id, m)| (id, &m.msg))
            .filter(|(_, m)| m.kind == crate::state::UNREAD)
            .map(|(id, m)| {
                assert_eq!(id, &letter, "a stable id");
                m
            })
            .collect();
        assert_eq!(back.len(), 1, "once");
        assert_eq!(back[0].to, "agent:h/s/lead");
        assert!(
            v.state.msgs().contains_key(&msg.id) || v.state.unread().contains_key(&msg.id),
            "the tell stays queued"
        );
        task.abort();
    }

    /// Notifications are scoped by V2 session, not by a terminal hook or its environment.
    #[tokio::test]
    async fn synthetic_mail_stays_in_its_own_session() {
        use crate::opencode::{Delivery as OcDelivery, MsgState};
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_a", "a", "h", "s", "test");
        fake.insert_session("ses_b", "b", "h", "s", "test");
        let a = fake
            .oc
            .synthetic("ses_a", "fleet-a", "ring for a", "mail", OcDelivery::Queue)
            .await
            .unwrap();
        let b = fake
            .oc
            .synthetic("ses_b", "fleet-b", "ring for b", "mail", OcDelivery::Queue)
            .await
            .unwrap();
        assert_eq!(
            fake.oc.find_message("ses_a", &a).await.unwrap(),
            Some(MsgState::Queued)
        );
        assert_eq!(fake.oc.find_message("ses_a", &b).await.unwrap(), None);
        assert_eq!(
            fake.inbox("ses_b").len(),
            1,
            "the other session's item is untouched"
        );
        assert!(fake.deliver(&a, true));
        assert!(fake.oc.turn_proven("ses_a", &a).await.unwrap());
        assert_eq!(
            fake.oc.find_message("ses_b", &b).await.unwrap(),
            Some(MsgState::Queued)
        );
        assert!(!fake.oc.turn_proven("ses_b", &a).await.unwrap());
    }

    #[tokio::test]
    async fn queued_synthetic_inputs_are_delivered_once_in_fifo_order() {
        use crate::opencode::{Delivery as OcDelivery, MsgState};
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.insert_session("ses_a", "a", "h", "s", "test");
        assert!(fake.inbox("ses_a").is_empty());
        let first = fake
            .oc
            .synthetic("ses_a", "fleet-first", "first", "mail", OcDelivery::Queue)
            .await
            .unwrap();
        let second = fake
            .oc
            .synthetic("ses_a", "fleet-second", "second", "mail", OcDelivery::Queue)
            .await
            .unwrap();
        let again = fake
            .oc
            .synthetic("ses_a", "fleet-first", "first", "mail", OcDelivery::Queue)
            .await
            .unwrap();
        assert_eq!(again, first);
        let inbox = fake.inbox("ses_a");
        assert_eq!(inbox.len(), 2, "same ID enqueues only once");
        assert_eq!(inbox[0]["id"], first);
        assert_eq!(inbox[1]["id"], second);
        assert_eq!(inbox[0]["payload"]["text"], "first");
        assert_eq!(inbox[1]["payload"]["text"], "second");
        assert!(fake.deliver(&first, true));
        assert!(!fake.deliver(&first, true), "delivery is not repeated");
        assert_eq!(
            fake.oc.find_message("ses_a", &first).await.unwrap(),
            Some(MsgState::Delivered)
        );
        assert_eq!(
            fake.oc.find_message("ses_a", &second).await.unwrap(),
            Some(MsgState::Queued)
        );
        assert_eq!(fake.inbox("ses_a")[0]["id"], second);
    }

    #[tokio::test]
    async fn a_newer_inventory_retires_the_old_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, old) = host_on_oc_hub(dir.path()).await;
        // The fixture installs epoch 1 directly; advance the allocator as a real detection does.
        host.next_epoch.store(old + 1, Ordering::Relaxed);
        fake.set_active("ses_a", true);
        let watches = host.inventory().await.unwrap();
        let new = watches.iter().find(|(id, _)| id == "ses_a").unwrap().1;
        assert!(new > old);
        assert!(!host.current("ses_a", old) && host.current("ses_a", new));
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].state,
            AgentState::Working
        );
    }

    /// #455: the sweep's orphan step publishes the ORPHAN tell from the replica, once.
    #[tokio::test]
    async fn the_orphan_step_tells_the_coordinator_once() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc_hub(dir.path()).await;
        let now = Utc::now();
        let mut tree = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::WorktreeState(WorktreeState {
                host: "h".into(),
                path: "/w/gone".into(),
                repo: "/r/main".into(),
                branch: Some("b".into()),
                head: "abc".into(),
                unpushed: 2,
                dirty: 0,
                dirty_submodules: 0,
                files: Vec::new(),
                last_commit: now,
                in_main: false,
                fleet_managed: true,
            }),
        )
        .into_event();
        tree.ts = now - chrono::Duration::hours(25);
        let tree: Envelope<Known> =
            serde_json::from_value(serde_json::to_value(tree).unwrap()).unwrap();
        assert!(host.publish(tree).await);
        crate::watch::tell_orphans(&host, now).await;
        crate::watch::tell_orphans(&host, now).await;
        let events = host.client.all_events().await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(&e.body, Body::Known(Known::MsgSent(m)) if m.kind == "ORPHAN"))
                .count(),
            1,
            "the hub receives the orphan report exactly once"
        );
    }

    /// #455: a `working` heartbeat is a `working` sighting the dedupe scans keep.
    #[test]
    fn the_dedupe_scans_keep_a_working_agent_seen() {
        let seen = |state| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::AgentSeen(AgentSeen {
                    agent: "agent:h/s/a".into(),
                    session: "01S".into(),
                    state,
                }),
            )
            .into_event()
        };
        assert!(dedupe_worthy(&seen(AgentState::Working)));
        assert!(!dedupe_worthy(&seen(AgentState::Idle)));
        // #460: the resume cap reads an agent's own `turn_end` from the view.
        let signal = |signal: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::AgentSignal(AgentSignal {
                    agent: "agent:h/s/a".into(),
                    program: "claude".into(),
                    signal: signal.into(),
                    detail: None,
                }),
            )
            .into_event()
        };
        assert!(dedupe_worthy(&signal("turn_end")));
        assert!(!dedupe_worthy(&signal("idle")));
    }

    /// #455 part 3: the host's `agent.state` and `agent.down` name the session it is about, so
    /// the fold refuses either for a later one.
    #[tokio::test]
    async fn the_hosts_state_and_down_name_the_agents_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        host.observe("ses_a", epoch, AgentState::Working).await;
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        let events = host.client.all_events().await.unwrap();
        assert!(events.iter().any(|e| matches!(&e.body, Body::Known(Known::AgentState(d)) if d.session.as_deref() == Some(generation.as_str()))));
        assert!(events.iter().any(|e| matches!(&e.body, Body::Known(Known::AgentDown(d)) if d.session.as_deref() == Some(generation.as_str()))));
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
    }

    /// A local restart cannot mint a new generation for a registered session.
    #[tokio::test]
    async fn locally_forgotten_registered_session_keeps_its_generation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        host.panes.lock().unwrap().remove("ses_a");
        host.inventory().await.unwrap();
        assert_eq!(
            host.panes.read().running("ses_a").unwrap().session,
            generation
        );
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].session,
            generation
        );
        let events = host.client.all_events().await.unwrap();
        assert_eq!(events.iter().filter(|e| matches!(&e.body, Body::Known(Known::AgentUp(u)) if u.agent == "agent:h/s/a")).count(), 1);
    }

    /// A fresh V2 inventory updates status without changing the registered generation.
    #[tokio::test]
    async fn a_relisted_session_is_seen_in_the_hubs_generation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        fake.set_active("ses_a", true);
        host.inventory().await.unwrap();
        let hub = host.client.state().await.unwrap();
        assert_eq!(hub.agents["agent:h/s/a"].session, generation);
        assert_eq!(hub.agents["agent:h/s/a"].state, AgentState::Working);
        let events = host.client.all_events().await.unwrap();
        assert!(events.iter().any(|e| matches!(&e.body, Body::Known(Known::AgentSeen(seen)) if seen.session == generation && seen.state == AgentState::Working)));
        assert_eq!(events.iter().filter(|e| matches!(&e.body, Body::Known(Known::AgentUp(up)) if up.agent == "agent:h/s/a")).count(), 1);
    }

    /// An `agent.up` of `a` this host did not write, newer than any it will.
    fn replacement(host: &Host, pane: &str) -> Event {
        let mut e = host
            .presence(Known::AgentUp(AgentUp {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                kind: Some("build".into()),
                state: AgentState::Idle,
                pane: Some(pane.into()),
            }))
            .into_event();
        e.id = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ".into();
        e
    }

    /// #502: a clock stepped back would mint an `agent.up` older than the session the id has. The
    /// birth is numbered after it, so the fold takes it and the pane speaks for it.
    #[tokio::test]
    async fn a_birth_under_a_stepped_back_clock_still_takes_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc_hub(dir.path()).await;
        let mut ahead = replacement(&host, "ses_a");
        ahead.id = ulid::Ulid::from_parts((1 << 48) - 1, 1).to_string();
        let envelope: Envelope<Known> =
            serde_json::from_value(serde_json::to_value(&ahead).unwrap()).unwrap();
        assert!(host.publish(envelope).await);
        let birth = host.birth(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_a".into()),
        });
        let generation = birth.id.clone();
        assert!(older(&ahead.id, &generation));
        assert!(host.publish(birth).await);
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].session,
            generation
        );
    }

    /// A pane that vanishes is taken down for its own incarnation only:
    /// never for the replacement the fold has up elsewhere.
    #[tokio::test]
    async fn a_deleted_session_does_not_take_its_replacement_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let newer = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = newer.id.clone();
        assert!(host.publish(newer).await);
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        let hub = host.client.state().await.unwrap();
        assert_eq!(hub.agents["agent:h/s/a"].session, generation);
        assert_eq!(hub.agents["agent:h/s/a"].pane.as_deref(), Some("ses_new"));
        let events = host.client.all_events().await.unwrap();
        assert!(
            !events
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::AgentDown(d))
                if d.agent == "agent:h/s/a" && d.session.as_deref() == Some(generation.as_str())))
        );
        assert!(!events.iter().any(|e|
            matches!(&e.body, Body::Known(Known::AgentCleared(c)) if c.agent == "agent:h/s/a")),
            "observing the hub-confirmed replacement cannot clear its ring history");
    }

    /// A birth that could not be written leaves the pane speaking for the session it had.
    #[tokio::test]
    async fn hub_unavailability_keeps_the_existing_generation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, epoch) = host_on_oc(dir.path()).await;
        let before = host.panes.read().running("ses_a").unwrap().session.clone();
        let info = json!({ "name": "a", "agent": "build", "agent_status": "working" });
        host.agent_up("ses_a", &info).await;
        let local = host.panes.read().running("ses_a").cloned().unwrap();
        assert_eq!(local.session, before);
        assert_eq!(
            local.epoch, epoch,
            "an unavailable hub must not authorize a new generation"
        );
    }

    /// What the pane reports after a sighting is of the hub's session, so the fold takes it.
    #[tokio::test]
    async fn a_relisted_sessions_reports_land() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        fake.set_active("ses_a", true);
        host.inventory().await.unwrap();
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].state,
            AgentState::Working
        );
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        let hub = host.client.state().await.unwrap();
        assert!(!hub.agents.contains_key("agent:h/s/a"));
        assert_eq!(
            hub.agents.last_session("agent:h/s/a"),
            Some(generation.as_str())
        );
    }

    /// A metadata change cannot end a different, newer incarnation.
    #[tokio::test]
    async fn foreign_metadata_does_not_down_a_newer_incarnation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let newer = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = newer.id.clone();
        assert!(host.publish(newer).await);
        fake.insert_session("ses_a", "b", "h", "s", "test");
        host.adopt("ses_a").await;
        let hub = host.client.state().await.unwrap();
        assert_eq!(hub.agents["agent:h/s/a"].session, generation);
        assert_eq!(hub.agents["agent:h/s/a"].pane.as_deref(), Some("ses_new"));
        assert!(
            !hub.agents.contains_key("agent:h/s/b"),
            "metadata alone cannot establish a new presence"
        );
    }

    /// Closing the previous V2 session cannot end its replacement.
    #[tokio::test]
    async fn closing_an_old_session_does_not_down_its_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = up.id.clone();
        assert!(host.publish(up).await);
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].session,
            generation
        );
        fake.delete_session("ses_new");
        host.inventory().await.unwrap();
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
    }

    /// Metadata preserves the registered identity across local recovery.
    #[tokio::test]
    async fn readopting_a_registered_session_keeps_its_metadata_name() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let before = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        host.panes.lock().unwrap().remove("ses_a");
        host.adopt("ses_a").await;
        let local = host.panes.read().running("ses_a").cloned().unwrap();
        assert_eq!(local.agent, "agent:h/s/a");
        assert_eq!(local.session, before);
        assert_eq!(
            fake.oc
                .get("ses_a")
                .await
                .unwrap()
                .unwrap()
                .fleet
                .unwrap()
                .name,
            "a"
        );
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].session,
            before
        );
    }

    #[tokio::test]
    async fn deleted_and_unmanaged_sessions_cannot_claim_a_name() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        fake.insert_unmanaged("ses_unmanaged");
        host.adopt("ses_unmanaged").await;
        let hub = host.client.state().await.unwrap();
        assert!(!hub.agents.contains_key("agent:h/s/a"));
        assert!(host.panes.read().running("ses_unmanaged").is_none());
    }

    fn role_of(agent: &str, level: Level, lead: Option<&str>) -> Event {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: agent.into(),
            },
            "p",
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: agent.into(),
                level: Some(level),
                lead: lead.map(str::to_string),
                domain: None,
            }),
        )
        .into_event()
    }

    /// Re-adopting a registered session retains its coordinator role.
    #[tokio::test]
    async fn a_readopted_session_keeps_its_coordinator_role() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc_hub(dir.path()).await;
        let root = "agent:h/s/a";
        assert!(host.publish(coordinator_role(root)).await);
        let generation = host.client.state().await.unwrap().agents[root]
            .session
            .clone();
        host.panes.lock().unwrap().remove("ses_a");
        host.adopt("ses_a").await;
        let hub = host.client.state().await.unwrap();
        assert_eq!(hub.coordinator(), Some(root));
        assert_eq!(hub.agents[root].session, generation);
        assert_eq!(host.panes.read().running("ses_a").unwrap().agent, root);
    }

    #[tokio::test]
    async fn restart_does_not_adopt_an_unregistered_same_name_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        fake.insert_session("ses_other", "a", "h", "s", "test");
        let host = Arc::try_unwrap(host).ok().unwrap();
        let restarted = Arc::new(Host::new(
            host.cfg,
            host.client,
            host.replica.into_inner().unwrap(),
        ));
        restarted.inventory().await.unwrap();
        let hub = restarted.client.state().await.unwrap();
        assert_eq!(hub.agents["agent:h/s/a"].pane.as_deref(), Some("ses_a"));
        assert_eq!(hub.agents["agent:h/s/a"].session, generation);
        assert!(restarted.panes.read().running("ses_other").is_none());
    }

    /// A repo `co` with a commit also on `origin/main`, and a linked worktree `wt` at it on
    /// branch `feat`: nothing ahead, nothing uncommitted — a retire's clean candidate.
    fn repo_tree(root: &Path, name: &str) -> (PathBuf, PathBuf) {
        let co = root.join(format!("{name}-co"));
        let wt = root.join(format!("{name}-wt"));
        std::fs::create_dir(&co).unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-c", "user.email=t@t", "-c", "user.name=t"])
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap()
                .success();
            assert!(ok, "{args:?}");
        };
        git(&co, &["init", "-q", "-b", "main"]);
        git(&co, &["commit", "-q", "--allow-empty", "-m", "i"]);
        git(
            &co,
            &["worktree", "add", "-q", wt.to_str().unwrap(), "-b", "feat"],
        );
        let sha = std::process::Command::new("git")
            .args(["-C", co.to_str().unwrap(), "rev-parse", "HEAD"])
            .output()
            .unwrap();
        let sha = String::from_utf8_lossy(&sha.stdout).trim().to_string();
        git(&co, &["update-ref", "refs/remotes/origin/main", &sha]);
        (co, wt)
    }

    /// A new host process re-adopts the hub's registered V2 session.
    #[tokio::test]
    async fn a_new_host_readopts_the_registered_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc_hub(dir.path()).await;
        let generation = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        let host = Arc::try_unwrap(host).ok().unwrap();
        let restarted = Arc::new(Host::new(
            host.cfg,
            host.client,
            host.replica.into_inner().unwrap(),
        ));
        restarted.inventory().await.unwrap();
        assert_eq!(
            restarted.panes.read().running("ses_a").unwrap().session,
            generation
        );
        assert_eq!(
            restarted.client.state().await.unwrap().agents["agent:h/s/a"].session,
            generation
        );
    }

    /// #535: an inventory's `agent.list` is a snapshot of when inventory began. An adoption
    /// that lands while that answer is in flight is newer than the snapshot: reconciliation
    /// must not remove it or publish its down.
    #[tokio::test]
    async fn a_stale_inventory_does_not_take_down_a_new_generation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.hide_session("ses_a");
        let barrier = fake.pause_next_list();
        let inventory = tokio::spawn({
            let host = host.clone();
            async move { host.inventory().await }
        });
        tokio::time::timeout(Duration::from_secs(5), barrier.captured())
            .await
            .unwrap();
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = up.id.clone();
        assert!(host.publish(up).await);
        fake.delete_session("ses_a");
        barrier.release();
        inventory.await.unwrap().unwrap();
        let hub = host.client.state().await.unwrap();
        assert_eq!(hub.agents["agent:h/s/a"].session, generation);
        assert_eq!(hub.agents["agent:h/s/a"].pane.as_deref(), Some("ses_new"));
        assert!(
            !host
                .client
                .all_events()
                .await
                .unwrap()
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::AgentDown(d))
                if d.agent == "agent:h/s/a" && d.session.as_deref() == Some(generation.as_str())))
        );
    }

    /// Same-name sessions never inherit one another's generations.
    #[tokio::test]
    async fn a_same_name_session_does_not_take_over_the_new_generation() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let old = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = up.id.clone();
        assert_ne!(old, generation);
        assert!(host.publish(up).await);
        host.inventory().await.unwrap();
        fake.delete_session("ses_new");
        host.inventory().await.unwrap();
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a"),
            "an older same-name session must not take over"
        );
        let events = host.client.all_events().await.unwrap();
        assert_eq!(events.iter().filter(|e| matches!(&e.body,
            Body::Known(Known::AgentDown(d))
                if d.agent == "agent:h/s/a" && d.session.as_deref() == Some(generation.as_str())
        )).count(), 1, "only the deleted generation is ended");
    }

    /// A session deleted while the list is in flight stays deleted.
    #[tokio::test]
    async fn a_stale_inventory_does_not_bring_back_a_deleted_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let barrier = fake.pause_next_list();
        let inventory = tokio::spawn({
            let host = host.clone();
            async move { host.inventory().await }
        });
        tokio::time::timeout(Duration::from_secs(5), barrier.captured())
            .await
            .unwrap();
        fake.delete_session("ses_a");
        host.agent_down("ses_a", "OpenCode session deleted").await;
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
        barrier.release();
        inventory.await.unwrap().unwrap();
        assert!(host.panes.read().running("ses_a").is_none());
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a"),
            "a stale list must not resurrect a closed generation"
        );
    }

    /// Closing the old session cannot prevent the current generation from ending.
    #[tokio::test]
    async fn closing_the_older_session_leaves_the_newer_able_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        let generation = up.id.clone();
        assert!(host.publish(up).await);
        host.inventory().await.unwrap();
        let replacement_key = host.key_of("agent:h/s/a");
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        assert_eq!(
            host.client.state().await.unwrap().agents["agent:h/s/a"].session,
            generation
        );
        assert!(
            host.key_of("agent:h/s/a").same(&replacement_key),
            "ending the old session must not invalidate the replacement's delivery key"
        );
        fake.delete_session("ses_new");
        host.inventory().await.unwrap();
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
    }

    #[tokio::test]
    async fn changed_metadata_cannot_reassign_a_registered_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let old = host.client.state().await.unwrap().agents["agent:h/s/a"]
            .session
            .clone();
        fake.insert_session("ses_a", "b", "h", "s", "test");
        host.adopt("ses_a").await;
        let hub = host.client.state().await.unwrap();
        assert_eq!(
            hub.agents["agent:h/s/a"].session, old,
            "metadata changes cannot impersonate or end the registered generation"
        );
        assert!(
            !hub.agents.contains_key("agent:h/s/b"),
            "unproved metadata is not a spawn"
        );
        assert!(!host.client.all_events().await.unwrap().iter().any(
            |e| matches!(&e.body, Body::Known(Known::AgentDown(d)) if d.agent == "agent:h/s/a")
        ));
    }

    #[tokio::test]
    async fn adopting_unmanaged_or_missing_sessions_registers_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_unmanaged("ses_unmanaged");
        host.adopt("ses_unmanaged").await;
        host.adopt("ses_missing").await;
        assert!(host.panes.read().running("ses_unmanaged").is_none());
        assert_eq!(host.client.state().await.unwrap().agents.len(), 1);
        assert!(!host.client.all_events().await.unwrap().iter().any(|e|
            matches!(&e.body, Body::Known(Known::AgentUp(up)) if up.pane.as_deref() == Some("ses_unmanaged"))));
    }

    #[tokio::test]
    async fn scratch_cleanup_requires_confirmed_session_absence() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        let scratch = crate::tmpdir::dir("agent:h/s/a").unwrap();
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::write(scratch.join("x"), "x").unwrap();
        fake.hide_session("ses_a");
        fake.fail_get(true);
        host.inventory().await.unwrap();
        assert!(
            scratch.exists(),
            "unknown session state cannot authorize cleanup"
        );
        fake.fail_get(false);
        fake.delete_session("ses_a");
        host.inventory().await.unwrap();
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .agents
                .contains_key("agent:h/s/a")
        );
        assert!(!scratch.exists(), "hub-confirmed down permits cleanup");
    }

    #[tokio::test]
    async fn spooled_down_does_not_authorize_scratch_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc(dir.path()).await;
        let scratch = crate::tmpdir::dir("agent:h/s/a").unwrap();
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::write(scratch.join("unconfirmed"), "keep").unwrap();
        let before = host.key_of("agent:h/s/a");
        host.agent_down("ses_a", "pane closed").await;
        assert!(
            scratch.join("unconfirmed").exists(),
            "a down only on the spool does not authorize deleting scratch"
        );
        assert!(
            host.key_of("agent:h/s/a").same(&before),
            "an unconfirmed down cannot invalidate a possibly newer incarnation"
        );
        crate::tmpdir::remove(&scratch).unwrap();
    }

    #[tokio::test]
    async fn relayed_tells_to_a_busy_coordinator_are_rung_as_one_digest() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.set_active("ses_a", true);
        let root = "agent:h/s/a";
        assert!(host.publish(coordinator_role(root)).await);
        let now = chrono::Utc::now();
        let mut ids = Vec::new();
        for (n, text) in ["first", "second", "third", "fourth", "fifth"]
            .into_iter()
            .enumerate()
        {
            let tell = relay_to_coordinator(
                "INFO",
                text,
                now - chrono::Duration::seconds(134 - n as i64),
            );
            ids.push(tell.id.clone());
            let tell: Envelope<Known> =
                serde_json::from_value(serde_json::to_value(tell).unwrap()).unwrap();
            assert!(host.publish(tell).await);
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.enqueues() > 0).await, "the digest was rung");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let prompts: Vec<String> = fake
            .inbox("ses_a")
            .iter()
            .map(|item| item["payload"]["text"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        assert!(prompts[0].contains("TELL-DIGEST digest:"), "{prompts:?}");
        for (text, id) in ["first", "second", "third", "fourth", "fifth"]
            .into_iter()
            .zip(&ids)
        {
            assert!(prompts[0].contains(text), "{prompts:?}");
            assert!(prompts[0].contains(id), "{prompts:?}");
        }
        let digests: Vec<MsgSent> = host
            .client
            .all_events()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::MsgSent(m)) if m.kind == crate::state::TELL_DIGEST => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(digests.len(), 1, "{digests:?}");
        assert_eq!(digests[0].closes, ids);
    }

    /// The nudges one host wrote, as `rotate_once` writes them.
    fn rotate_nudges(host: &Host) -> Vec<MsgSent> {
        host.replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::MsgSent(m)) if m.kind == crate::rotate::NUDGE_KIND => Some(m),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn a_coordinator_over_the_threshold_is_nudged_once_per_session() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        let (host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        fake.set_context_usage("ses_a", json!({"sessionID": "ses_a", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 149000}}));
        host.rotate_once(&mut false).await;
        assert!(rotate_nudges(&host).is_empty(), "under threshold");
        fake.set_context_usage("ses_a", json!({"sessionID": "ses_a", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 151000}}));
        host.rotate_once(&mut false).await;
        assert_eq!(rotate_nudges(&host).len(), 1);
        assert_eq!(rotate_nudges(&host)[0].to, root);
        host.rotate_once(&mut false).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            1,
            "same generation is not nudged twice"
        );

        let old_generation = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        host.replica
            .lock()
            .unwrap()
            .append(&down_of(root, &old_generation).into_event())
            .unwrap();
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: root.into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some("ses_new".into()),
        }));
        assert!(host.publish(up).await);
        fake.set_context_usage("ses_new", json!({"sessionID": "ses_new", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 152000}}));
        host.rotate_once(&mut false).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            2,
            "new generation uses its own usage"
        );
    }

    #[tokio::test]
    async fn unavailable_or_stale_session_usage_never_nudges_the_coordinator() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        let (host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        fake.set_context_usage("ses_old", json!({"sessionID": "ses_old", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 190000}}));
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "another session's usage is not evidence"
        );
        fake.set_context_usage("ses_a", json!({"sessionID": "ses_old", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 151000}}));
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "mismatched session identity is rejected"
        );
        fake.set_context_usage("ses_a", json!({"sessionID": "ses_a", "compactionCount": 0, "throughSeq": 0, "window": {"measured": 151000}}));
        fake.fail_status(true);
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "unknown status is not idle proof"
        );
        fake.fail_status(false);
        host.rotate_once(&mut false).await;
        assert_eq!(rotate_nudges(&host).len(), 1);
    }

    /// The host's down event for a specific generation, never a newer replacement.
    fn down_of(agent: &str, session: &str) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentDown(crate::event::AgentDown {
                agent: agent.into(),
                reason: Some("OpenCode session archived".into()),
                session: Some(session.into()),
            }),
        )
    }

    #[tokio::test]
    async fn v2_finish_recovery_stays_pending_when_opencode_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "brief = \"b.md\"\n[profiles.p]\nkind = \"claude\"\n[[rules]]\nprofile = \"p\"\n",
        )
        .unwrap();
        let (mut host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir.clone())).await;
        Arc::get_mut(&mut host)
            .unwrap()
            .cfg
            .checkouts
            .insert("org/repo".into(), dir.path().into());
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        connect_seeded_hub(&mut host, dir.path()).await;
        let generation = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        let spawn: crate::event::SpawnRequested = serde_json::from_value(json!({
            "name":"a", "agent":root, "host":"h", "session":"s", "repo":"org/repo",
            "branch":"main", "profile":"p", "brief":"initial", "why":"test"
        }))
        .unwrap();
        assert!(crate::spawn::host_profile(dir.path(), Some(&cfgdir), &spawn).is_ok());
        let job = crate::rotate::RotationJob {
            attempt: 1,
            agent: root.into(),
            host: "h".into(),
            server: "s".into(),
            old_session: "ses_a".into(),
            old_generation: generation.clone(),
            project: "p".into(),
            spawn,
            brief: "continue".into(),
            completed: false,
        };
        crate::rotate::queue_job(&cfgdir, &job).await.unwrap();
        fake.fail_get(true);
        for _ in 0..2 {
            host.rotate_once(&mut false).await;
        }
        let saved = crate::rotate::read_job(&cfgdir).unwrap().unwrap();
        assert!(
            !saved.completed,
            "unknown session state is never completion proof"
        );
        assert_eq!(saved.old_generation, generation);
        assert_eq!(
            fake.enqueues(),
            0,
            "no replacement input while the old session is unknown"
        );
        assert!(
            !host
                .replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|event| matches!(&event.body, Body::Known(Known::RotateFailed(_)))),
            "an unavailable server is not a failed rotation"
        );
        fake.fail_get(false);
        assert!(
            !fake.oc.get("ses_a").await.unwrap().unwrap().archived,
            "old coordinator stays available"
        );
    }

    #[tokio::test]
    async fn a_lost_rotation_failure_is_republished_only_once() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _, _) = host_on_oc_cfg(dir.path(), Some(cfgdir.clone())).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let session = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        std::fs::write(
            crate::rotate::rotation_path(&cfgdir),
            serde_json::to_vec(&json!({
                "state":"failed", "attempt":1, "session":session,
                "reason":"input was not written", "at_shell":false, "at":Utc::now()
            }))
            .unwrap(),
        )
        .unwrap();
        let started = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: root.into(),
            },
            "p",
            Known::RotateStarted(crate::event::RotateStarted {
                agent: root.into(),
                session: session.clone(),
                attempt: 1,
            }),
        );
        host.replica
            .lock()
            .unwrap()
            .append(&started.into_event())
            .unwrap();
        host.rotate_once(&mut false).await;
        host.rotate_once(&mut false).await;
        let events = host.replica.lock().unwrap().all().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_))))
                .count(),
            1
        );
        assert!(matches!(
            crate::state::State::fold(&events).rotations[root],
            crate::state::Rotation::Failed { attempt: 1, .. }
        ));
        assert_eq!(events.iter().filter(|e| matches!(&e.body, Body::Known(Known::MsgSent(m)) if m.kind == "BLOCKED" && m.reference == "coordinator-rotate")).count(), 1);
    }

    async fn host_on_oc_cfg(
        dir: &Path,
        cfg: Option<PathBuf>,
    ) -> (Arc<Host>, crate::opencode_fake::FakeOc, u64) {
        let (mut host, fake, epoch) = host_on_oc(dir).await;
        Arc::get_mut(&mut host).unwrap().cfg.config_dir = cfg;
        (host, fake, epoch)
    }

    /// Recovery must be acknowledged by the hub, not merely spooled locally.
    async fn host_on_oc_hub(dir: &Path) -> (Arc<Host>, crate::opencode_fake::FakeOc, u64) {
        let (mut host, fake, epoch) = host_on_oc(dir).await;
        connect_seeded_hub(&mut host, dir).await;
        (host, fake, epoch)
    }

    async fn connect_seeded_hub(host: &mut Arc<Host>, dir: &Path) {
        let store = Store::open(&dir.join("hub.db")).unwrap();
        for event in host.replica.lock().unwrap().all().unwrap() {
            store.append(&event).unwrap();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = crate::hub::router(crate::hub::Hub::new(store).unwrap(), "t".into());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Arc::get_mut(host).unwrap().client =
            Client::new(&base, "t".into(), dir.join("hub-spool.jsonl"));
    }

    /// The rotation file is the nudge authority: a nudge already recorded there holds even
    /// before its fleet event has folded, and a failure recorded there holds the retry until a
    /// compaction even when the fleet projection has not seen the failure.
    #[tokio::test]
    async fn the_rotation_file_not_its_fleet_projection_gates_a_nudge() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        let (host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir.clone())).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let session = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        fake.set_context_usage(
            "ses_a",
            json!({
                "sessionID": "ses_a", "throughSeq": 0, "compactionCount": 0,
                "window": { "measured": 190000 }
            }),
        );
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Nudge {
                session: session.clone(),
                at: Utc::now(),
                why: "context".into(),
            },
        )
        .await
        .unwrap();
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "the file's nudged state holds even without a folded rotate.nudged"
        );

        // A failed rotation written by a previous version must still gate V2 nudges.
        std::fs::write(
            crate::rotate::rotation_path(&cfgdir),
            serde_json::to_vec(&json!({
                "state":"failed", "attempt":1, "session":session,
                "reason":"the old session stayed", "at_shell":false,
                "at":Utc::now() - chrono::Duration::minutes(1)
            }))
            .unwrap(),
        )
        .unwrap();
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "the file's failed state holds the same session back until a compaction or 6 h"
        );
        fake.push_compaction("ses_a", 0, "auto");
        fake.set_context_usage(
            "ses_a",
            json!({
                "sessionID": "ses_a", "throughSeq": 0, "compactionCount": 1,
                "window": { "measured": 190000 }
            }),
        );
        host.rotate_once(&mut false).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            1,
            "a compaction after the failure re-arms the same session even without a folded rotate.failed"
        );
    }

    /// #458: a rotation in flight is never nudged again.
    #[tokio::test]
    async fn no_rotation_nudge_while_a_rotation_is_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        let (host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir.clone())).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let session = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        fake.set_context_usage(
            "ses_a",
            json!({
                "sessionID": "ses_a", "throughSeq": 0, "compactionCount": 0,
                "window": { "measured": 190000 }
            }),
        );
        // Legacy in-flight rotation records must remain a conservative gate.
        std::fs::write(
            crate::rotate::rotation_path(&cfgdir),
            serde_json::to_vec(&json!({
                "state":"rotating", "attempt":1, "session":session, "agent":root,
                "pid":1, "pid_started":null, "started":Utc::now(),
                "step":{"step":"waiting_rest"}, "handover":"handover", "pane":"ses_a"
            }))
            .unwrap(),
        )
        .unwrap();
        host.rotate_once(&mut false).await;
        assert!(rotate_nudges(&host).is_empty(), "a rotation is in flight");
        std::fs::write(
            crate::rotate::rotation_path(&cfgdir),
            serde_json::to_vec(&json!({
                "state":"done", "attempt":1, "session":session, "new_session":"ses_new"
            }))
            .unwrap(),
        )
        .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&down_of(root, &session).into_event())
            .unwrap();
        fake.insert_session("ses_new", "a", "h", "s", "test");
        let up = host.presence(Known::AgentUp(AgentUp {
            agent: root.into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Working,
            pane: Some("ses_new".into()),
        }));
        assert!(host.publish(up).await);
        let fresh = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        assert_ne!(fresh, session, "replacement has a fresh generation");
        fake.set_context_usage(
            "ses_new",
            json!({
                "sessionID": "ses_new", "throughSeq": 0, "compactionCount": 0,
                "window": { "measured": 190000 }
            }),
        );
        host.rotate_once(&mut false).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            1,
            "the fresh session may be due on its own context"
        );
    }

    #[tokio::test]
    async fn no_rotation_nudge_without_the_fleet_toml_switch() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, fake, _) = host_on_oc_cfg(dir.path(), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        fake.set_context_usage(
            "ses_a",
            json!({
                "sessionID":"ses_a", "throughSeq":0, "compactionCount":0,
                "window":{"measured":190000}
            }),
        );
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "off unless fleet.toml sets it"
        );
    }

    #[tokio::test]
    async fn a_ready_relay_flushes_the_coordinator_digest_inside_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        let root = "agent:h/s/a";
        let role = coordinator_role(root).into_event();
        host.replica.lock().unwrap().append(&role).unwrap();
        let now = chrono::Utc::now();
        for (kind, text, age) in [("INFO", "calm", 30), ("READY", "ready for review", 0)] {
            let tell = relay_to_coordinator(kind, text, now - chrono::Duration::seconds(age));
            host.replica.lock().unwrap().append(&tell).unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| fake.enqueues() > 0).await,
            "READY flushed the digest"
        );
        let prompts: Vec<String> = fake
            .inbox("ses_a")
            .iter()
            .map(|m| m["payload"]["text"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        assert!(prompts[0].contains("TELL-DIGEST digest:"), "{prompts:?}");
        assert!(
            prompts[0].contains("calm") && prompts[0].contains("ready for review"),
            "{prompts:?}"
        );
    }

    #[tokio::test]
    async fn a_forced_relay_to_a_busy_coordinator_is_rung_at_once_not_digested() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_oc(dir.path()).await;
        fake.set_active("ses_a", true);
        let root = "agent:h/s/a";
        let role = coordinator_role(root).into_event();
        host.replica.lock().unwrap().append(&role).unwrap();
        let tell = relay_to_coordinator(
            "DONE",
            "done [forced past 1 unread tell: ASK owner/repo#1 from agent:h/s/lead]",
            chrono::Utc::now(),
        );
        let id = tell.id.clone();
        host.replica.lock().unwrap().append(&tell).unwrap();
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| fake.enqueues() > 0).await,
            "the forced tell was rung"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let prompts: Vec<String> = fake
            .inbox("ses_a")
            .iter()
            .map(|m| m["payload"]["text"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        assert!(
            prompts[0].contains("DONE owner/repo#1: done [forced past"),
            "{prompts:?}"
        );
        assert!(prompts[0].contains(&id), "{prompts:?}");
        assert!(!prompts[0].contains("TELL-DIGEST"), "{prompts:?}");
        assert!(
            !host
                .replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .into_iter()
                .any(|e| matches!(e.body, Body::Known(Known::MsgSent(m)) if m.kind == crate::state::TELL_DIGEST)),
            "no digest written"
        );
    }

    /// A hub that is down (503) until `verdict` is set, then refuses every event with a 409.
    async fn refusing_hub(verdict: Arc<std::sync::atomic::AtomicBool>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().route(
            "/events",
            axum::routing::post(move || async move {
                let status = if verdict.load(Ordering::Relaxed) {
                    axum::http::StatusCode::CONFLICT
                } else {
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                };
                (status, axum::Json(json!({ "error": "a tightened rule" })))
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        base
    }

    /// A spooled write the hub later refuses leaves the host's State, whoever drained the spool,
    /// and stays out after a restart.
    #[tokio::test]
    async fn a_refused_replay_is_folded_out_of_the_view() {
        let dir = tempfile::tempdir().unwrap();
        let verdict = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let base = refusing_hub(verdict.clone()).await;
        let spool = dir.path().join("spool.jsonl");
        let replica = dir.path().join("replica.db");
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

            replica: replica.clone(),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let client = Client::new(&base, "t".into(), spool.clone());
        let host = Host::new(cfg, client, Store::open(&replica).unwrap());
        let tell = host.presence(Known::MsgSent(MsgSent {
            to: "agent:h/s/b".into(),
            kind: "FYI".into(),
            reference: "task:p/1".into(),
            text: "hi".into(),
            closes: Vec::new(),
            group: None,
        }));
        let id = tell.id.clone();
        assert!(host.publish(tell).await);
        let seen = host.view().unwrap();
        assert!(seen.state.msgs().contains_key(&id), "local: folded");
        // A second write the hub got after all (its answer was lost): the stream echoes it.
        let echoed = host.presence(Known::MsgSent(MsgSent {
            to: "agent:h/s/b".into(),
            kind: "FYI".into(),
            reference: "task:p/2".into(),
            text: "landed".into(),
            closes: Vec::new(),
            group: None,
        }));
        let landed = echoed.id.clone();
        assert!(host.publish(echoed.clone()).await);
        host.ingest(&[echoed.into_event()], None).unwrap();

        verdict.store(true, Ordering::Relaxed);
        // Another process on the machine drains the shared spool.
        let other = Client::new(&base, "t".into(), spool);
        assert_eq!(other.flush_spool().await.unwrap().rejected, 2);
        let after = host.view().unwrap();
        assert!(!after.state.msgs().contains_key(&id), "refused: unfolded");
        assert!(after.events.iter().all(|e| e.id != id));
        assert!(after.state.msgs().contains_key(&landed), "the hub has it");
        let kept: Vec<String> = Store::open(&replica)
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        assert_eq!(kept, vec![landed], "a restart folds the same");
    }

    #[test]
    fn the_host_reads_each_profiles_claude_account() {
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
[profiles.elsewhere]
kind = "claude"
env = { CLAUDE_CONFIG_DIR = "~/.claude-elsewhere" }
host = "other"
[[rules]]
profile = "work"
"#,
        )
        .unwrap();
        let checkout = dir.path().join("co");
        std::fs::create_dir(&checkout).unwrap();
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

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
            Client::new(
                "http://127.0.0.1:1",
                "t".into(),
                dir.path().join("spool.jsonl"),
            ),
            Store::open(&dir.path().join("replica.db")).unwrap(),
        );
        let (accounts, complete) = host.claude_account_sources();
        assert!(complete);
        assert_eq!(
            accounts
                .iter()
                .map(|(kind, _)| kind.as_str())
                .collect::<Vec<_>>(),
            ["claude@~/.claude-elsewhere", "claude@~/.claude-work"],
            "an explicit --host can start even a pinned profile here"
        );
        assert!(
            accounts
                .iter()
                .all(|(_, dir)| dir.starts_with(directories::BaseDirs::new().unwrap().home_dir())),
            "{accounts:?}"
        );
    }

    /// `view` folds the log once, then only applies what arrived: a quiet log hands back the
    /// same snapshot rather than re-reading and re-folding every row.
    #[test]
    fn the_view_is_kept_live_not_refolded() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

            replica: dir.path().join("replica.db"),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = Host::new(
            cfg,
            Client::new(
                "http://127.0.0.1:1",
                "t".into(),
                dir.path().join("spool.jsonl"),
            ),
            Store::open(&dir.path().join("replica.db")).unwrap(),
        );
        let first = host.view().unwrap();
        assert!(
            Arc::ptr_eq(&first, &host.view().unwrap()),
            "nothing new: the same snapshot, no re-read"
        );
        let e = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: "agent:h/s/b".into(),
                kind: "FYI".into(),
                reference: "task:p/1".into(),
                text: "hi".into(),
                closes: Vec::new(),
                group: None,
            }),
        )
        .into_event();
        host.replica.lock().unwrap().append(&e).unwrap();
        let grown = host.view().unwrap();
        assert!(!Arc::ptr_eq(&first, &grown));
        assert_eq!(grown.events.last().map(|e| &e.id), Some(&e.id));
        let all = host.replica.lock().unwrap().all().unwrap();
        assert_eq!(grown.state, State::fold(&all));
        assert!(Arc::ptr_eq(&grown, &host.view().unwrap()));
    }

    /// `View.events` keeps only the kinds the dedupe scans read, and never more than
    /// `VIEW_EVENTS_MAX` of them: the replica grows, this does not (#228).
    #[tokio::test]
    async fn the_view_keeps_a_bounded_dedupe_log() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

            replica: dir.path().join("replica.db"),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = Host::new(
            cfg,
            Client::new(
                "http://127.0.0.1:1",
                "t".into(),
                dir.path().join("spool.jsonl"),
            ),
            Store::open(&dir.path().join("replica.db")).unwrap(),
        );
        let actor = || Actor {
            kind: ActorKind::Agent,
            id: "agent:h/s/a".into(),
        };
        let mut tell_ids = Vec::new();
        for n in 0..VIEW_EVENTS_MAX + 16 {
            let health = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::HostHealth(Box::new(HostHealth {
                    host: "h".into(),
                    disk_free: n as u64,
                    disk_total: 1,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    stats: None,
                    commit: None,
                    behind_since: None,
                })),
            )
            .into_event();
            host.replica.lock().unwrap().append(&health).unwrap();
            let tell = Envelope::new(
                actor(),
                "p",
                Known::MsgSent(MsgSent {
                    to: "agent:h/s/b".into(),
                    kind: "FYI".into(),
                    reference: format!("r{n}"),
                    text: "x".into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event();
            tell_ids.push(tell.id.clone());
            host.replica.lock().unwrap().append(&tell).unwrap();
        }
        let v = host.view().unwrap();
        assert_eq!(
            v.events.len(),
            VIEW_EVENTS_MAX,
            "capped, however the log grows"
        );
        assert!(v.events.iter().all(dedupe_worthy));
        assert_eq!(
            v.events.first().map(|e| &e.id),
            tell_ids.get(16),
            "the first 16 tells are evicted"
        );
        assert_eq!(
            v.state.last.as_deref(),
            tell_ids.last().map(String::as_str),
            "the fold still sees the newest event"
        );
    }

    #[tokio::test]
    async fn sync_starts_over_when_the_hub_forgot_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = crate::hub::router(
            crate::hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "t".into(),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::new(&base, "t".into(), dir.path().join("spool.jsonl"));
        for n in 0..2 {
            let e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/a".into(),
                },
                "p",
                Known::BlockerRaised(BlockerRaised {
                    what: format!("b{n}"),
                    owner: None,
                    unblocks_when: None,
                    pid: None,
                    started: None,
                }),
            )
            .task("task:p/1");
            client.write(&e).await.unwrap();
        }
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

            replica: dir.path().join("replica.db"),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let replica = Store::open(&cfg.replica).unwrap();
        replica
            .set_meta("cursor", "01J00000000000000000000000")
            .unwrap();
        let host = Host::new(cfg, client, replica);
        let _ = tokio::time::timeout(Duration::from_secs(1), host.sync_once()).await;
        assert_eq!(host.replica.lock().unwrap().len().unwrap(), 2);
    }

    /// A reviewer's task, as `review::serve` writes it: `task.created` then `task.assigned`
    /// through `publish`, against a real hub. A second assignment is the hub's 409, which proves
    /// the first one reached it.
    #[tokio::test]
    async fn publish_writes_a_task_assignment_to_a_real_hub() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = crate::hub::router(
            crate::hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "t".into(),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s"),

            replica: dir.path().join("replica.db"),
            data_dir: dir.path().to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let client = Client::new(&base, "t".into(), dir.path().join("spool.jsonl"));
        let replica = Store::open(&cfg.replica).unwrap();
        let host = Host::new(cfg, client, replica);
        let task = "task:r/s-rv12-01234567";
        let ev = |body| Envelope::new(host.actor(), "r", body).task(task);
        let assign = |agent: &str| {
            ev(Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: agent.into(),
                lead: Some("agent:h/s/lead".into()),
            }))
        };
        let created = ev(Known::TaskCreated(TaskCreated {
            title: "review".into(),
            url: None,
        }));
        assert!(host.publish(created).await);
        assert!(host.publish(assign("agent:h/s/s-rv12-01234567")).await);
        assert_eq!(
            host.replica.lock().unwrap().len().unwrap(),
            2,
            "both in the replica"
        );
        assert!(
            !host.publish(assign("agent:h/s/other")).await,
            "the hub holds the first assignment"
        );
    }

    #[test]
    fn a_blocker_whose_pid_is_gone_or_reused_is_resolved_by_its_host() {
        let t0 = chrono::Utc::now();
        let proc_at = |started| scan::Proc {
            ppid: 1,
            cpu_ms: 0,
            rss_kb: 0,
            name: "sim".into(),
            cwd: None,
            deleted: false,
            args: None,
            started,
            pgid: None,
            sid: None,
            zombie: false,
            service: None,
        };
        let procs = scan::Procs(HashMap::from([
            (10, proc_at(Some(t0))),
            (11, proc_at(Some(t0 + chrono::Duration::seconds(5)))),
            (12, proc_at(None)),
        ]));
        let mut s = State::default();
        for (id, by, pid) in [
            ("alive", "agent:h/s/a", Some(10)),
            ("reused", "agent:h/s/a", Some(11)),
            ("unreadable", "agent:h/s/a", Some(12)),
            ("dead", "host:h", Some(13)),
            ("elsewhere", "agent:other/s/a", Some(13)),
            ("no-pid", "agent:h/s/a", None),
        ] {
            s.blockers.insert(
                id.into(),
                crate::state::Blocker {
                    task: None,
                    what: "sim lock".into(),
                    owner: None,
                    unblocks_when: None,
                    pid,
                    started: pid.map(|_| t0),
                    by: by.into(),
                    since: t0,
                },
            );
        }
        let mut gone = gone_blockers(&s, "h", &procs);
        gone.sort();
        assert_eq!(gone, [("dead".into(), 13), ("reused".into(), 11)]);
        let empty = scan::Procs::default();
        assert_eq!(
            gone_blockers(&s, "h", &empty),
            [],
            "no table proves nothing"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_main_checkout_reached_through_a_symlink_is_not_linked_ground() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("real/repo");
        std::fs::create_dir_all(&repo).unwrap();
        let link = tmp.path().join("link/repo");
        std::fs::create_dir_all(link.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&repo, &link).unwrap();
        let w = WorktreeState {
            host: "h".into(),
            fleet_managed: false,
            path: repo.canonicalize().unwrap().to_string_lossy().into(),
            repo: link.to_string_lossy().into(),
            branch: Some("main".into()),
            head: "0".repeat(40),
            unpushed: 0,
            dirty: 0,
            dirty_submodules: 0,
            files: Vec::new(),
            last_commit: Utc::now(),
            in_main: true,
        };
        let (path, linked) = worktree_ground(&w);
        assert_eq!(path, repo.canonicalize().unwrap().to_string_lossy());
        assert!(!linked, "a main checkout is never unheld-worktree ground");
    }

    /// #456: the dead-tree sweep's lines go per lead; the coordinator keeps only what has no
    /// lead, and a kept line already told is not told again.
    #[test]
    fn the_dead_tree_report_is_split_per_lead() {
        let report = |removed: &[&str], kept: &[&str]| crate::sweep::Report {
            removed: removed.iter().map(|r| r.to_string()).collect(),
            kept: kept
                .iter()
                .map(|k| (k.to_string(), 0, "w".to_string()))
                .collect(),
            ..Default::default()
        };
        let by_lead = BTreeMap::from([
            (COORDINATOR.to_string(), report(&["/w/c"], &["/w/ck"])),
            ("agent:h/s/l1".to_string(), report(&["/w/a"], &["/w/ak"])),
            ("agent:h/s/l2".to_string(), report(&[], &["/w/told"])),
        ]);
        let told = HashSet::from(["dead-tree /w/told w".to_string()]);
        let (own, leads) = split_dead(by_lead, &told);
        assert_eq!(own.report.removed, ["/w/c"]);
        assert_eq!(own.told, ["dead-tree /w/ck w"]);
        assert_eq!(
            leads.len(),
            1,
            "l2's only line was told: nothing to send, {leads:?}"
        );
        let (lead, d) = &leads[0];
        assert_eq!(lead, "agent:h/s/l1");
        assert_eq!(d.report.removed, ["/w/a"]);
        assert_eq!(d.told, ["dead-tree /w/ak w"]);
    }

    /// #476: each lead's share goes out as its own tell, and only a share whose tell went out
    /// counts its kept trees as told; a failed one is told again next time.
    #[tokio::test]
    async fn only_a_dead_tree_share_that_was_sent_counts_as_told() {
        let share = |kept: &str| DeadShare {
            report: crate::sweep::Report {
                kept: vec![(kept.to_string(), 0, "w".to_string())],
                ..Default::default()
            },
            told: vec![format!("dead-tree {kept} w")],
        };
        let leads = vec![
            ("agent:h/s/l1".to_string(), share("/w/a")),
            ("agent:h/s/l2".to_string(), share("/w/b")),
        ];
        let sent = std::cell::RefCell::new(Vec::new());
        let told = tell_leads(leads, "sweep", |lead, text| {
            let ok = lead != "agent:h/s/l2";
            sent.borrow_mut().push((lead, text));
            async move { ok }
        })
        .await;
        let sent = sent.into_inner();
        assert_eq!(sent.len(), 2, "one tell per lead");
        assert_eq!(sent[0].0, "agent:h/s/l1");
        assert!(
            sent[0].1.contains("/w/a") && !sent[0].1.contains("/w/b"),
            "{sent:?}"
        );
        assert!(sent[1].1.contains("/w/b"), "{sent:?}");
        assert_eq!(
            told,
            ["dead-tree /w/a w"],
            "l2's tell failed: told again later"
        );
    }

    /// Appends `body` by `actor` to the host's replica; returns the event's id.
    fn put(host: &Host, actor: Actor, body: Known) -> String {
        put_at(host, actor, body, Utc::now())
    }

    fn put_at(host: &Host, actor: Actor, body: Known, ts: DateTime<Utc>) -> String {
        let mut ev = Envelope::new(actor, "p", body).into_event();
        ev.ts = ts;
        let id = ev.id.clone();
        host.replica.lock().unwrap().append(&ev).unwrap();
        id
    }

    /// A spawn request of `agent:h/s/b` naming a tree, made at `ts`, unanswered; returns
    /// its id.
    fn spawn_b(host: &Host, tree: &str, ts: DateTime<Utc>) -> String {
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "b", "agent": "agent:h/s/b", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": tree
        }))
        .unwrap();
        let actor = Actor {
            kind: ActorKind::Agent,
            id: "agent:h/s/b".into(),
        };
        put_at(host, actor, Known::SpawnRequested(Box::new(req)), ts)
    }

    /// The host's replica's events of one kind.
    fn logged<T>(host: &Host, pick: impl Fn(&Event) -> Option<T>) -> Vec<T> {
        host.replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .iter()
            .filter_map(pick)
            .collect()
    }

    fn retire_ends(host: &Host) -> Vec<WorktreeRetireEnded> {
        logged(host, |e| match &e.body {
            Body::Known(Known::WorktreeRetireEnded(d)) => Some(d.clone()),
            _ => None,
        })
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// Simulate the marker written by spawn at creation, not a sweep observation.
    fn fixture_spawn_marker(tree: &Path, owner: &str) {
        let gitdir = crate::scan::worktree_gitdir(tree.to_str().unwrap()).unwrap();
        std::fs::write(gitdir.join(crate::scan::SPAWN_MARK), owner).unwrap();
        assert_eq!(
            crate::scan::marked_agent(tree.to_str().unwrap()).as_deref(),
            Some(owner)
        );
    }

    /// A real linked worktree with the marker and successful fresh-spawn record required
    /// for creation_proven. Seed before starting the hub so both stores have the same log.
    fn made_claim_tree(host: &Host, root: &Path, name: &str, owner: &str) -> PathBuf {
        let (_, tree) = repo_tree(root, name);
        let path = tree.to_string_lossy().into_owned();
        fixture_spawn_marker(&tree, owner);
        let agent_name = owner.rsplit('/').next().unwrap();
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": agent_name, "agent": owner, "host": "h", "session": "s", "repo": "r",
            "branch": name, "profile": "p", "brief": "x", "why": "test"
        }))
        .unwrap();
        let at = Utc::now() - chrono::Duration::hours(6);
        let id = put_at(
            host,
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/lead".into(),
            },
            Known::SpawnRequested(Box::new(req)),
            at,
        );
        let mut result = Envelope::new(
            host.actor(),
            "p",
            Known::SpawnResult(SpawnResult {
                agent: owner.into(),
                ok: true,
                pane: Some(format!("ses_{agent_name}")),
                worktree: Some(path.clone()),
                error: None,
                detail: None,
            }),
        )
        .re(&id)
        .into_event();
        result.ts = at;
        host.replica.lock().unwrap().append(&result).unwrap();
        assert!(
            crate::retire::creation_proven(&host.view().unwrap().state, "h", &path).is_ok(),
            "fixture must prove creation before the hub is seeded"
        );
        tree.canonicalize().unwrap()
    }

    /// #505 review T1, D: a retire takes a dead tree. Its claim is written, the stale spawn claim
    /// on the tree is resolved failed, no end is written while it runs, and the tree is live
    /// here until the guard is dropped. The resolution restarts the owner's dead clock; the
    /// claim does not judge the tree again, so that does not refuse it.
    #[tokio::test]
    async fn a_retire_claims_a_dead_tree_and_resolves_its_stale_spawn() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "dead", "agent:h/s/maker");
        let path = tree.to_str().unwrap();
        let attempt = Utc::now();
        let id = spawn_b(&host, path, attempt - chrono::Duration::hours(3));
        connect_seeded_hub(&mut host, dir.path()).await;
        let os = ["agent:h/s/b".to_string()];
        let live = host
            .claim_tree(path, attempt, None, &os, HOUR)
            .await
            .expect("the tree is taken");
        let claims = logged(&host, |e| match &e.body {
            Body::Known(Known::WorktreeRetiring(d)) => Some(d.at),
            _ => None,
        });
        assert_eq!(claims, [attempt], "one claim, of this attempt");
        let resolved = logged(&host, |e| match &e.body {
            Body::Known(Known::SpawnResult(r)) if e.re.as_deref() == Some(id.as_str()) => {
                Some((e.re.clone(), r.ok))
            }
            _ => None,
        });
        assert_eq!(resolved, [(Some(id), false)], "the stale claim is resolved");
        assert!(retire_ends(&host).is_empty(), "no end while it runs");
        let key = (crate::state::worktree_key("h", path), attempt);
        assert_eq!(
            host.client
                .state()
                .await
                .unwrap()
                .retiring
                .get(&key.0)
                .map(|r| r.at),
            Some(attempt)
        );
        assert!(host.retiring_live.lock().unwrap().contains(&key));
        drop(live);
        assert!(host.retiring_live.lock().unwrap().is_empty());
    }

    /// #505 review T1: a spawn still in flight on the tree refuses the retire after its claim:
    /// the claim is ended, not done, and nothing stays live.
    #[tokio::test]
    async fn a_retire_ends_its_claim_when_a_spawn_claims_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "claimed", "agent:h/s/maker");
        let path = tree.to_str().unwrap();
        let attempt = Utc::now();
        spawn_b(&host, path, attempt - chrono::Duration::minutes(1));
        connect_seeded_hub(&mut host, dir.path()).await;
        let os = ["agent:h/s/b".to_string()];
        let got = host.claim_tree(path, attempt, None, &os, HOUR).await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
        let ends = retire_ends(&host);
        assert_eq!(ends.len(), 1);
        assert!(ends[0].at == attempt && !ends[0].done);
        let v = host.view().unwrap();
        assert!(
            !v.state
                .retiring
                .contains_key(&crate::state::worktree_key("h", path))
        );
        assert!(host.retiring_live.lock().unwrap().is_empty());
    }

    /// #617 review: a pending spawn in a checkout nested inside the tree is a claim on the
    /// outer tree too: removing the outer tree would remove its workplace with it.
    #[tokio::test]
    async fn a_retire_ends_its_claim_when_a_spawn_claims_a_tree_inside_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "nested", "agent:h/s/maker");
        let nested = tree.join("src/platform");
        std::fs::create_dir_all(&nested).unwrap();
        spawn_of_agent(&host, "agent:h/s/rv", nested.to_str());
        connect_seeded_hub(&mut host, dir.path()).await;
        let got = host
            .claim_tree(tree.to_str().unwrap(), Utc::now(), None, &[], HOUR)
            .await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
        let ends = retire_ends(&host);
        assert_eq!(ends.len(), 1);
        assert!(!ends[0].done);
    }

    /// #505 review T1: a tree another attempt holds is not taken, and that attempt keeps it.
    #[tokio::test]
    async fn a_retire_does_not_take_a_tree_another_attempt_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "held", "agent:h/s/maker");
        let path = tree.to_str().unwrap();
        let first = Utc::now();
        let host_actor = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let claim = |at| {
            Known::WorktreeRetiring(WorktreeRetiring {
                host: "h".into(),
                path: path.into(),
                by: "h".into(),
                at,
                agent: None,
            })
        };
        put(&host, host_actor, claim(first));
        connect_seeded_hub(&mut host, dir.path()).await;
        let attempt = first + chrono::Duration::minutes(1);
        let got = host.claim_tree(path, attempt, None, &[], HOUR).await;
        assert!(got.is_err_and(|why| why == "its retire claim was not taken"));
        let v = host.view().unwrap();
        let key = crate::state::worktree_key("h", path);
        assert_eq!(v.state.retiring.get(&key).map(|r| r.at), Some(first));
        assert_eq!(
            host.client
                .state()
                .await
                .unwrap()
                .retiring
                .get(&key)
                .map(|r| r.at),
            Some(first)
        );
        assert!(host.retiring_live.lock().unwrap().is_empty());
    }

    /// A spawn request of `agent` on host `h` naming `worktree`, if any; returns its id.
    fn spawn_of_agent(host: &Host, agent: &str, worktree: Option<&str>) -> String {
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "n", "agent": agent, "host": "h", "session": "s", "repo": "r",
            "branch": "n", "profile": "p", "brief": "x", "why": "t", "worktree": worktree
        }))
        .unwrap();
        let actor = Actor {
            kind: ActorKind::Agent,
            id: agent.into(),
        };
        put(host, actor, Known::SpawnRequested(Box::new(req)))
    }

    /// #505 review: a fresh spawn of the agent that marked the tree names no worktree, and only
    /// `claims_on` sees it: it refuses the retire.
    #[tokio::test]
    async fn a_retire_is_refused_by_a_spawn_of_the_agent_that_marked_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "marked", "agent:h/s/m");
        spawn_of_agent(&host, "agent:h/s/m", None);
        connect_seeded_hub(&mut host, dir.path()).await;
        let got = host
            .claim_tree(
                tree.to_str().unwrap(),
                Utc::now(),
                Some("agent:h/s/m"),
                &[],
                HOUR,
            )
            .await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
        assert!(tree.exists());
    }

    /// #505 review: a spawn answered into the tree whose agent is not up yet is booting there;
    /// only its result names the tree, and it refuses the retire.
    #[tokio::test]
    async fn a_retire_is_refused_by_a_spawn_booting_into_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "booting", "agent:h/s/maker");
        fake.insert_session("ses_d", "d", "h", "s", "test");
        let id = spawn_of_agent(&host, "agent:h/s/d", None);
        let ok = Known::SpawnResult(SpawnResult {
            detail: None,
            agent: "agent:h/s/d".into(),
            ok: true,
            pane: Some("ses_d".into()),
            worktree: Some(tree.to_string_lossy().into_owned()),
            error: None,
        });
        let ev = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            ok,
        )
        .re(&id)
        .into_event();
        host.replica.lock().unwrap().append(&ev).unwrap();
        connect_seeded_hub(&mut host, dir.path()).await;
        let v = host.view().unwrap();
        assert!(v.state.spawns[&id].result().is_some_and(|r| r.ok));
        let got = host
            .claim_tree(tree.to_str().unwrap(), Utc::now(), None, &[], HOUR)
            .await;
        assert!(got.is_err_and(|why| why.contains("not dead")));
        assert!(tree.exists());
    }

    /// #505 review D: an extra `reap_extras` decreed dead, whose owner nothing records, is
    /// taken; an owner that is up refuses the claim.
    #[tokio::test]
    async fn a_retire_claim_asks_only_whether_something_came_alive() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "extra-claim", "agent:h/s/maker");
        let live_tree = made_claim_tree(&host, dir.path(), "live-claim", "agent:h/s/maker2");
        connect_seeded_hub(&mut host, dir.path()).await;
        let now = Utc::now();
        let extra = ["agent:h/s/c".to_string()];
        let live = host
            .claim_tree(tree.to_str().unwrap(), now, None, &extra, HOUR)
            .await;
        assert!(live.is_ok(), "an unrecorded owner is not alive");
        drop(live);
        let up = ["agent:h/s/a".to_string()];
        assert!(host.view().unwrap().state.agents.contains_key(&up[0]));
        let got = host
            .claim_tree(live_tree.to_str().unwrap(), now, None, &up, HOUR)
            .await;
        assert!(got.is_err_and(|why| why.contains("not dead")));
        assert!(live_tree.exists());
    }

    #[tokio::test]
    async fn an_unconfirmed_hub_claim_never_grants_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "unconfirmed", "agent:h/s/maker");
        let attempt = Utc::now();
        let got = host
            .claim_tree(tree.to_str().unwrap(), attempt, None, &[], HOUR)
            .await;
        assert!(got.is_err_and(|why| why.contains("hub did not accept")));
        assert!(tree.exists());
        assert!(host.retiring_live.lock().unwrap().is_empty());
        assert!(
            !host
                .view()
                .unwrap()
                .state
                .retiring
                .contains_key(&crate::state::worktree_key("h", tree.to_str().unwrap()))
        );
    }

    /// An unended retire is ended by the scan itself, not only by a due sweep: a sweep that
    /// never runs must not leave the tree `Retiring` for good (#505 review, B).
    #[tokio::test]
    async fn the_scan_ends_an_unended_retire_without_a_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "recover", "agent:h/s/maker");
        connect_seeded_hub(&mut host, dir.path()).await;
        let at = chrono::Utc::now() - chrono::Duration::hours(2);
        let start = host.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: tree.to_string_lossy().into_owned(),
            by: "h".into(),
            at,
            agent: None,
        }));
        assert!(host.publish(start).await);
        host.recover_pass().await;
        let v = host.view().unwrap();
        assert!(
            !v.state
                .retiring
                .contains_key(&crate::state::worktree_key("h", tree.to_str().unwrap())),
            "the scan ended no retire"
        );
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .retiring
                .contains_key(&crate::state::worktree_key("h", tree.to_str().unwrap()))
        );
        assert!(
            tree.exists(),
            "recovery releases the claim, not the worktree"
        );
    }

    #[tokio::test]
    async fn the_view_a_scan_reads_has_its_unended_retires_ended() {
        let dir = tempfile::tempdir().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "recover-view", "agent:h/s/maker");
        connect_seeded_hub(&mut host, dir.path()).await;
        let at = chrono::Utc::now() - RETIRE_STUCK - chrono::Duration::minutes(1);
        let start = host.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: tree.to_string_lossy().into_owned(),
            by: "h".into(),
            at,
            agent: None,
        }));
        assert!(host.publish(start).await);
        let key = crate::state::worktree_key("h", tree.to_str().unwrap());
        assert!(host.view().unwrap().state.retiring.contains_key(&key));
        let v = host.scan_view().await.unwrap();
        assert!(
            !v.state.retiring.contains_key(&key),
            "the scan read an unended retire"
        );
        assert!(
            !host
                .client
                .state()
                .await
                .unwrap()
                .retiring
                .contains_key(&key)
        );
        assert!(tree.exists());
    }

    #[tokio::test]
    async fn recovery_keeps_the_claim_and_tree_when_the_hub_cannot_confirm_release() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc(dir.path()).await;
        let tree = made_claim_tree(&host, dir.path(), "recover-offline", "agent:h/s/maker");
        let at = Utc::now() - RETIRE_STUCK - chrono::Duration::minutes(1);
        let start = host.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: tree.to_string_lossy().into_owned(),
            by: "h".into(),
            at,
            agent: None,
        }));
        host.replica
            .lock()
            .unwrap()
            .append(&start.into_event())
            .unwrap();
        host.recover_pass().await;
        assert!(
            host.view()
                .unwrap()
                .state
                .retiring
                .contains_key(&crate::state::worktree_key("h", tree.to_str().unwrap()))
        );
        assert!(tree.exists());
    }

    /// #438: a proved dead tree is retired; a lead, in-place spawn, foreign V2 session
    /// and live owner preserve their trees. No shared server or unrelated session is stopped.
    #[tokio::test]
    async fn the_sweep_retires_only_a_proved_dead_agents_tree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (mut host, fake, _) = host_on_oc(dir.path()).await;
        let old = chrono::Utc::now() - chrono::Duration::hours(8);
        let host_actor = || Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let put = |e: Envelope<Known>| {
            host.replica
                .lock()
                .unwrap()
                .append(&e.into_event())
                .unwrap();
        };
        let spawned = |agent: &str, name: &str, wt: &Path, in_place: bool, claim: bool| {
            let req: SpawnRequested = serde_json::from_value(json!({
                "name": name, "agent": agent, "host": "h", "session": "s", "repo": "o/r",
                "issue": 1, "branch": "feat", "profile": "p", "brief": "x", "why": "t",
                "worktree": claim.then(|| wt.to_string_lossy()),
                "in_place": in_place
            }))
            .unwrap();
            let mut ask = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/lead".into(),
                },
                "p",
                Known::SpawnRequested(Box::new(req)),
            );
            ask.ts = old;
            let mut res = Envelope::new(
                host_actor(),
                "p",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: agent.into(),
                    ok: true,
                    pane: Some(format!("ses_{name}")),
                    worktree: Some(wt.to_string_lossy().into_owned()),
                    error: None,
                }),
            )
            .re(&ask.id);
            res.ts = old;
            put(ask);
            put(res);
        };
        let down = |agent: &str| {
            let mut u = Envelope::new(
                host_actor(),
                "p",
                Known::AgentUp(AgentUp {
                    agent: agent.into(),
                    host: "h".into(),
                    kind: Some("build".into()),
                    state: AgentState::Working,
                    pane: Some(format!("ses_{}", agent.rsplit('/').next().unwrap())),
                }),
            );
            u.ts = old - chrono::Duration::hours(1);
            put(u);
            let mut d = Envelope::new(
                host_actor(),
                "p",
                Known::AgentDown(AgentDown {
                    agent: agent.into(),
                    reason: Some("gone".into()),
                    session: None,
                }),
            );
            d.ts = old;
            put(d);
        };
        // dv's tree is dead; fx's tree contains an unrelated V2 session. A lead,
        // an in-place spawn and a live owner each hold a tree too.
        let (co1, wt1) = repo_tree(&root, "ret");
        let (_co2, wt2) = repo_tree(&root, "lead");
        let (_co3, wt3) = repo_tree(&root, "inplace");
        let (co4, wt4) = repo_tree(&root, "foreign");
        let (_co5, wt5) = repo_tree(&root, "live");
        spawned("agent:h/s/dv", "dv", &wt1, false, false);
        fixture_spawn_marker(&wt1, "agent:h/s/dv");
        down("agent:h/s/dv");
        spawned("agent:h/s/lead2", "lead2", &wt2, false, false);
        down("agent:h/s/lead2");
        host.replica
            .lock()
            .unwrap()
            .append(&role_of("agent:h/s/lead2", Level::DomainLead, None))
            .unwrap();
        // The handoff shape: an in-place spawn carrying a pinned checkout — it owns no tree.
        spawned("agent:h/s/ip", "ip", &wt3, true, true);
        down("agent:h/s/ip");
        spawned("agent:h/s/fx", "fx", &wt4, false, false);
        fixture_spawn_marker(&wt4, "agent:h/s/fx");
        down("agent:h/s/fx");
        spawned("agent:h/s/lv", "lv", &wt5, false, false);
        fake.insert_session("ses_lv", "lv", "h", "s", "test");
        put(Envelope::new(
            host_actor(),
            "p",
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/lv".into(),
                host: "h".into(),
                kind: Some("build".into()),
                state: AgentState::Working,
                pane: Some("ses_lv".into()),
            }),
        ));
        fake.oc
            .create(crate::opencode::CreateSession {
                id: "ses_foreign".into(),
                title: "foreign".into(),
                directory: wt4.clone(),
                agent: Some("build".into()),
                model: None,
                permissions: None,
                fleet: crate::opencode::FleetMeta {
                    instance: "other".into(),
                    host: "h".into(),
                    server: "s".into(),
                    name: "foreign".into(),
                    agent: "agent:h/s/foreign".into(),
                    spawn: None,
                    rotated_from: None,
                    run: None,
                    level: None,
                    lead: None,
                    role: None,
                },
            })
            .await
            .unwrap();
        fake.set_active("ses_foreign", true);
        connect_seeded_hub(&mut host, dir.path()).await;
        let made: Vec<(PathBuf, String)> = [&wt1, &wt2, &wt3, &wt4, &wt5]
            .into_iter()
            .zip([&co1, &_co2, &_co3, &co4, &_co5])
            .map(|(w, c)| (w.clone(), c.to_string_lossy().into_owned()))
            .collect();
        // A close that lands during a drain retires nothing; the dead-tree sweep below takes
        // the tree, as the restarted host's would.
        host.drain("test".into(), tokio::time::Instant::now());
        host.retire_closed(
            "agent:h/s/dv".into(),
            "o/r".into(),
            wt1.to_string_lossy().into_owned(),
            Some(1),
        );
        tokio::time::timeout(Duration::from_secs(60), async {
            while Arc::strong_count(&host) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("draining retire task did not finish");
        assert!(wt1.exists(), "refused while draining");
        let stopped =
            Arc::try_unwrap(host).unwrap_or_else(|_| panic!("draining host still has work"));
        let host = Arc::new(Host::new(
            stopped.cfg,
            stopped.client,
            stopped.replica.into_inner().unwrap(),
        ));
        assert!(!host.is_draining(), "the replacement host is serving");
        let mut by_lead = BTreeMap::new();
        host.retire_dead(&mut by_lead, &made, Duration::from_secs(3600), false)
            .await;
        // #456: the dead agent's tree is its lead's to hear about (its spawn's writer here).
        let ret = |r: &crate::sweep::Report| {
            r.removed.iter().any(|l| l.contains("ret-wt"))
                || r.kept.iter().any(|(p, ..)| p.contains("ret-wt"))
        };
        assert_eq!(
            by_lead
                .iter()
                .filter(|(_, r)| ret(r))
                .map(|(l, _)| l.as_str())
                .collect::<Vec<_>>(),
            ["agent:h/s/lead"],
            "{by_lead:?}"
        );
        let mut rep = crate::sweep::Report::default();
        for r in by_lead.into_values() {
            rep.removed.extend(r.removed);
            rep.kept.extend(r.kept);
        }
        // A same-uid process /proc hides keeps the tree only when it started after the
        // spawn landed: session daemons older than it cannot have entered it. The retire
        // case runs wherever nothing unreadable postdates it; the keep asserts either way.
        let procs = scan::Procs::read();
        let ambient = scan::open_in(&root)
            .await
            .map(|p| p.unseen)
            .unwrap_or_default();
        if crate::sweep::unseen_after(&procs, &ambient, old) > 0 {
            assert!(wt1.exists(), "{:?}", rep.removed);
            assert!(
                rep.kept
                    .iter()
                    .any(|(p, _, w)| p.contains("ret-wt") && w.contains("unreadable")),
                "{:?}",
                rep
            );
        } else {
            assert!(!wt1.exists(), "{:?}", rep.removed);
            assert!(
                rep.removed.iter().any(|l| l.contains("ret-wt")),
                "{:?}",
                rep
            );
            assert!(
                !host
                    .client
                    .state()
                    .await
                    .unwrap()
                    .retiring
                    .contains_key(&crate::state::worktree_key("h", &wt1.to_string_lossy())),
                "successful claim was ended on the hub"
            );
        }
        for keep in [&wt2, &wt3, &wt4, &wt5] {
            assert!(keep.exists(), "{keep:?}");
        }
        let kept: Vec<&str> = rep.kept.iter().map(|(p, _, _)| p.as_str()).collect();
        assert!(
            kept.iter().any(|p| p.contains("foreign-wt")),
            "the stranger's session keeps it: {rep:?}"
        );
        assert!(fake.oc.get("ses_foreign").await.unwrap().is_some());
        assert!(fake.oc.get("ses_lv").await.unwrap().is_some());
        assert!(
            !kept
                .iter()
                .any(|p| p.contains("live-wt") || p.contains("lead-wt")),
            "a live owner or a lead is skipped without a line: {rep:?}"
        );
    }

    /// #226: a `sweep.requested` for this host runs a sweep at once, past the interval, and the
    /// finished sweep answers it with its report and the free space per filesystem, once.
    #[tokio::test]
    async fn a_draining_host_claims_no_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_oc(dir.path()).await;
        host.drain("test".into(), tokio::time::Instant::now());
        let mut sw = Sweeps::load(dir.path());
        let none = BTreeMap::new();
        let state = crate::state::State::default();
        host.sweep_once(&mut sw, &none, &[], &BTreeMap::new(), &state)
            .await;
        assert!(sw.job.is_none() && sw.clean_job.is_none());
        assert!(!dir.path().join("sweep-last.json").exists(), "no claim");
    }

    #[tokio::test]
    async fn an_asked_sweep_runs_at_once_and_answers_the_ask_once() {
        let dir = tempfile::tempdir().unwrap();
        // A broken [sweep] skips the cache and scratch sweeps: no repos, nothing real is read.
        let cfg = dir.path().join("cfg");
        std::fs::create_dir(&cfg).unwrap();
        std::fs::write(cfg.join("fleet.toml"), "[sweep]\nevery = \"soon\"\n").unwrap();
        let (host, _fake, _) = host_on_oc_cfg(dir.path(), Some(cfg)).await;
        std::fs::write(
            dir.path().join("sweep-last.json"),
            json!({ "daily": Utc::now().timestamp() }).to_string(),
        )
        .unwrap();
        let none = BTreeMap::new();
        let mut sw = Sweeps::load(dir.path());
        let mut state = crate::state::State::default();
        host.sweep_once(&mut sw, &none, &[], &BTreeMap::new(), &state)
            .await;
        assert!(sw.job.is_none(), "nothing due, nobody asked");
        let ask = |h: &str| crate::state::DiskSweep {
            by: "agent:h/s/a".into(),
            since: Utc::now(),
            host: Some(h.into()),
            results: BTreeMap::new(),
        };
        state.disk_sweeps.insert("theirs".into(), ask("other"));
        host.sweep_once(&mut sw, &none, &[], &BTreeMap::new(), &state)
            .await;
        assert!(sw.job.is_none(), "another host's ask");
        state.disk_sweeps.insert("ask-1".into(), ask("h"));
        host.sweep_once(&mut sw, &none, &[], &BTreeMap::new(), &state)
            .await;
        assert!(sw.job.is_some(), "asked: a sweep at once");
        for _ in 0..500 {
            if sw.job.as_ref().is_some_and(|j| j.is_finished()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        host.sweep_once(&mut sw, &none, &[], &BTreeMap::new(), &state)
            .await;
        assert!(sw.sent.contains("ask-1"));
        assert!(
            sw.job.is_none(),
            "answered here: not run again before the hub says so"
        );
        let spool = std::fs::read_to_string(dir.path().join("spool.jsonl")).unwrap();
        let answers: Vec<&str> = spool
            .lines()
            .filter(|l| l.contains("sweep.result"))
            .collect();
        assert_eq!(answers.len(), 1, "{spool}");
        let a = answers[0];
        assert!(
            a.contains("ask-1") && a.contains("disk sweep (asked)"),
            "{a}"
        );
        assert!(a.contains("free on "), "the free space per filesystem: {a}");
    }

    /// #226: an asked sweep takes a stale target cache though the disk has room; the regular
    /// sweep leaves it while free space is over `target_cache_free_gb`.
    #[tokio::test]
    async fn an_asked_sweep_takes_stale_target_caches_though_the_disk_has_room() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("cfg");
        std::fs::create_dir(&cfg).unwrap();
        std::fs::write(
            cfg.join("fleet.toml"),
            "[sweep]\ntarget_cache_free_gb = 0\n",
        )
        .unwrap();
        let (host, _fake, _) = host_on_oc_cfg(dir.path(), Some(cfg)).await;
        let cache = crate::cache::root().unwrap();
        let stale = cache.join("x-9-target");
        std::fs::create_dir_all(stale.join("debug")).unwrap();
        std::fs::write(stale.join("debug/out"), "x").unwrap();
        let long_ago = std::time::SystemTime::now() - Duration::from_secs(5 * 86_400);
        for p in [stale.join("debug/out"), stale.join("debug"), stale.clone()] {
            std::fs::File::open(&p)
                .unwrap()
                .set_modified(long_ago)
                .unwrap();
        }
        let none = BTreeMap::new();
        let mut state = crate::state::State::default();
        let run = |sw: &mut Sweeps, state: &crate::state::State| {
            let (host, none, state) = (host.clone(), none.clone(), state.clone());
            let mut sw2 = std::mem::replace(sw, Sweeps::load(dir.path()));
            async move {
                host.sweep_once(&mut sw2, &none, &[], &BTreeMap::new(), &state)
                    .await;
                tokio::time::timeout(Duration::from_secs(60), async {
                    while sw2.job.as_ref().is_some_and(|j| !j.is_finished()) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("sweep job did not finish");
                host.sweep_once(&mut sw2, &none, &[], &BTreeMap::new(), &state)
                    .await;
                sw2
            }
        };
        // The first scan's regular sweep (nothing ran yet): room on disk, the cache stays.
        let mut sw = Sweeps::load(dir.path());
        sw = run(&mut sw, &state).await;
        assert!(
            stale.exists(),
            "the regular sweep keeps it while the disk has room"
        );
        state.disk_sweeps.insert(
            "ask-1".into(),
            crate::state::DiskSweep {
                by: "agent:h/s/a".into(),
                since: Utc::now(),
                host: Some("h".into()),
                results: BTreeMap::new(),
            },
        );
        sw = run(&mut sw, &state).await;
        assert!(sw.sent.contains("ask-1"));
        assert!(!stale.exists(), "asked: the stale cache goes");
        let _ = std::fs::remove_dir_all(&cache);
    }

    /// Neither a matching name, cwd, creation time nor lead role proves ownership.
    #[tokio::test]
    async fn a_scan_attributes_and_marks_an_agents_own_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, _fake, _) = host_on_oc(dir.path()).await;
        let (repo, _unused) = repo_tree(&root, "base");
        let git = |args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-C", repo.to_str().unwrap()])
                .args(args)
                .status()
                .unwrap()
                .success();
            assert!(ok, "{args:?}");
        };
        // `x-1-side` names the agent; `by-cwd` a process cwd attributes to it; `pre-up` was
        // made before the agent sighted to it came up; `lead-1-check` names a lead.
        let wt = root.join("x-1-side");
        let wt2 = root.join("by-cwd");
        let wt3 = root.join("pre-up");
        let wt4 = root.join("lead-1-check");
        git(&[
            "worktree",
            "add",
            "-q",
            wt.to_str().unwrap(),
            "-b",
            "x-1-side",
        ]);
        git(&[
            "worktree",
            "add",
            "-q",
            wt2.to_str().unwrap(),
            "-b",
            "other",
        ]);
        git(&[
            "worktree",
            "add",
            "-q",
            wt3.to_str().unwrap(),
            "-b",
            "pre-up",
        ]);
        git(&[
            "worktree",
            "add",
            "-q",
            wt4.to_str().unwrap(),
            "-b",
            "lead-1-check",
        ]);
        // `sweep-last.json` claims nothing is due, so this pass spawns no removal task.
        std::fs::write(
            dir.path().join("sweep-last.json"),
            json!({ "daily": Utc::now().timestamp() }).to_string(),
        )
        .unwrap();
        let mut state = crate::state::State::default();
        let mut up_an_hour = |id: &str, since: chrono::DateTime<Utc>| {
            state.agents.insert(
                id.into(),
                crate::state::Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: crate::event::AgentState::Working,
                    since,
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        };
        // Up since before the trees above were made: both of x-1's sit inside its stretch.
        up_an_hour("agent:h/s/x-1", Utc::now() - chrono::Duration::hours(1));
        // Up only now: `pre-up`, made before, is outside its stretch — a sighting alone
        // proves nothing.
        up_an_hour("agent:h/s/old", Utc::now());
        // A lead, up as long as x-1: naming it still claims nothing.
        up_an_hour("agent:h/s/lead-1", Utc::now() - chrono::Duration::hours(1));
        state.roles.insert(
            "agent:h/s/lead-1".into(),
            crate::state::Role {
                model_role: None,
                level: crate::event::Level::DomainLead,
                lead: None,
                domain: None,
                by: "agent:h/s/lead-1".into(),
                since: Utc::now() - chrono::Duration::hours(1),
            },
        );
        let mut sw = Sweeps::load(dir.path());
        let tops: BTreeMap<String, BTreeSet<String>> = [
            (
                "agent:h/s/x-1".to_string(),
                BTreeSet::from([wt2.to_string_lossy().into_owned()]),
            ),
            (
                "agent:h/s/old".to_string(),
                BTreeSet::from([wt3.to_string_lossy().into_owned()]),
            ),
        ]
        .into_iter()
        .collect();
        let repos = vec![repo.to_string_lossy().into_owned()];
        let named: BTreeMap<String, Option<String>> = [
            (
                wt.to_string_lossy().into_owned(),
                Some("x-1-side".to_string()),
            ),
            (
                wt4.to_string_lossy().into_owned(),
                Some("lead-1-check".to_string()),
            ),
        ]
        .into_iter()
        .collect();
        host.sweep_once(&mut sw, &tops, &repos, &named, &state)
            .await;
        for t in [&wt, &wt2, &wt3, &wt4] {
            assert!(
                !sw.attr
                    .values()
                    .any(|paths| paths.contains(&t.to_string_lossy().into_owned())),
                "unproven {t:?} must not be attributed: {:?}",
                sw.attr
            );
            assert!(
                scan::marked_agent(&t.to_string_lossy()).is_none(),
                "unproven {t:?} must not acquire a Fleet marker"
            );
        }
        let saved = crate::sweep::load(dir.path());
        for t in [&wt, &wt2, &wt3, &wt4] {
            assert!(
                !saved
                    .values()
                    .any(|paths| paths.contains(&t.to_string_lossy().into_owned())),
                "no persisted false attribution for {t:?}"
            );
        }
        // A legacy attribution is not ownership either: try to reap every tree
        // under the claimed agent and verify that all four survive.
        let attr: crate::sweep::Attribution = [(
            "agent:h/s/x-1".to_string(),
            [&wt, &wt2, &wt3, &wt4]
                .into_iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect(),
        )]
        .into_iter()
        .collect();
        let mut rep = crate::sweep::Report::default();
        host.reap_extras(&mut rep, &attr, &BTreeSet::new(), "agent:h/s/x-1")
            .await;
        for t in [&wt, &wt2, &wt3, &wt4] {
            assert!(t.exists(), "unproven {t:?} must survive reap: {rep:?}");
            assert!(
                scan::marked_agent(&t.to_string_lossy()).is_none(),
                "reap must not mark {t:?}"
            );
            assert!(
                rep.kept
                    .iter()
                    .any(|(p, _, why)| p.as_str() == t.to_string_lossy().as_ref()
                        && why.contains("unproven")),
                "each unproven tree must be explicitly kept: {t:?}: {rep:?}"
            );
        }
    }

    /// #442 under V2: attribution, legacy timestamps and a marker alone do not prove
    /// creation. The other agent's tree, live co-claimant and spawn's own tree stay too.
    #[tokio::test]
    async fn a_retired_agents_unproven_extra_trees_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, fake, _) = host_on_oc_hub(dir.path()).await;
        fake.insert_session("ses_dv", "dv", "h", "s", "test");
        fake.insert_session("ses_fx2", "fx2", "h", "s", "test");
        fake.insert_session("ses_lv2", "lv2", "h", "s", "test");
        let dv = "agent:h/s/dv";
        // The legacy marker alone does not prove that Fleet created the tree.
        let (_co, wt) = repo_tree(&root, "extra");
        fixture_spawn_marker(&wt, dv);
        // An unmarked legacy record under the scratch roots also needs creation proof.
        let (_co2, wt2) = repo_tree(&root, "legacy");
        // Marked for another agent: its own retire's, not dv's.
        let (_co3, wt3) = repo_tree(&root, "other");
        fixture_spawn_marker(&wt3, "agent:h/s/fx");
        // A live agent is attributed to it too: kept, and said.
        let (_co4, wt4) = repo_tree(&root, "shared");
        fixture_spawn_marker(&wt4, dv);
        // A spawn's own tree: its own spawn's retire's, never an extra's.
        let (co5, wt5) = repo_tree(&root, "spawned");
        fixture_spawn_marker(&wt5, dv);
        // fx2's unmarked extra, under the roots but made after its stretch ended: kept.
        let (_co6, wt6) = repo_tree(&root, "stale");
        // Neither a marker outside the scratch roots nor an unmarked record suffices.
        let out_root = tempfile::tempdir_in("/var/tmp").unwrap();
        let (_co7, wt7) = repo_tree(&out_root.path().canonicalize().unwrap(), "out");
        fixture_spawn_marker(&wt7, dv);
        let (_co8, wt8) = repo_tree(&out_root.path().canonicalize().unwrap(), "bare");
        let old = chrono::Utc::now() - chrono::Duration::hours(8);
        let host_actor = || Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let put = |e: Envelope<Known>| {
            host.replica
                .lock()
                .unwrap()
                .append(&e.into_event())
                .unwrap()
        };
        // dv came up 9 h ago and went down just now — the trees above were made inside its
        // stretch. fx2 came up and went down 8 h ago — wt6, made now, is outside it.
        for (kind, ts) in [
            (
                Known::AgentUp(AgentUp {
                    agent: dv.into(),
                    host: "h".into(),
                    kind: Some("build".into()),
                    state: AgentState::Working,
                    pane: Some("ses_dv".into()),
                }),
                old - chrono::Duration::hours(1),
            ),
            (
                Known::AgentDown(AgentDown {
                    agent: dv.into(),
                    reason: Some("gone".into()),
                    session: None,
                }),
                chrono::Utc::now(),
            ),
            (
                Known::AgentUp(AgentUp {
                    agent: "agent:h/s/fx2".into(),
                    host: "h".into(),
                    kind: Some("build".into()),
                    state: AgentState::Working,
                    pane: Some("ses_fx2".into()),
                }),
                old - chrono::Duration::hours(1),
            ),
            (
                Known::AgentDown(AgentDown {
                    agent: "agent:h/s/fx2".into(),
                    reason: Some("gone".into()),
                    session: None,
                }),
                old,
            ),
        ] {
            let mut u = Envelope::new(host_actor(), "p", kind);
            u.ts = ts;
            put(u);
        }
        // Spawn records prove both agents' stretches; lv2's also ties wt5 to a live agent.
        for (name, agent, wt, ts) in [
            (
                "dv",
                dv,
                root.join("dv-own"),
                old - chrono::Duration::hours(1),
            ),
            ("lv2", "agent:h/s/lv2", wt5.clone(), old),
            (
                "fx2",
                "agent:h/s/fx2",
                root.join("fx2-own"),
                old - chrono::Duration::hours(1),
            ),
        ] {
            let req: SpawnRequested = serde_json::from_value(json!({
                "name": name, "agent": agent, "host": "h", "session": "s",
                "repo": "o/r", "issue": 1, "branch": "feat", "profile": "p", "brief": "x",
                "why": "t"
            }))
            .unwrap();
            let mut ask = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/lead".into(),
                },
                "p",
                Known::SpawnRequested(Box::new(req)),
            );
            ask.ts = ts;
            let mut res = Envelope::new(
                host_actor(),
                "p",
                Known::SpawnResult(SpawnResult {
                    detail: None,
                    agent: agent.into(),
                    ok: true,
                    pane: Some(format!("ses_{name}")),
                    worktree: Some(wt.to_string_lossy().into_owned()),
                    error: None,
                }),
            )
            .re(&ask.id);
            res.ts = ts;
            put(ask);
            put(res);
        }
        let mut attr: crate::sweep::Attribution = BTreeMap::new();
        for t in [&wt, &wt2, &wt3, &wt4, &wt5, &wt7, &wt8] {
            attr.entry(dv.into())
                .or_default()
                .insert(t.to_string_lossy().into_owned());
        }
        attr.entry("agent:h/s/fx2".into())
            .or_default()
            .insert(wt6.to_string_lossy().into_owned());
        attr.entry("agent:h/s/lv".into())
            .or_default()
            .insert(wt4.to_string_lossy().into_owned());
        let live = BTreeSet::from(["agent:h/s/lv".to_string()]);
        let mut rep = crate::sweep::Report::default();
        host.reap_extras(&mut rep, &attr, &live, dv).await;
        assert!(
            wt.exists(),
            "marker without creation record is insufficient: {rep:?}"
        );
        assert!(wt2.exists(), "legacy attribution is insufficient: {rep:?}");
        assert!(wt3.exists(), "another agent's marker");
        assert!(wt4.exists(), "a live co-claimant: {rep:?}");
        assert!(wt5.exists(), "a spawn's own tree");
        assert!(
            wt7.exists(),
            "a marker outside the roots still needs creation proof: {rep:?}"
        );
        assert!(wt8.exists(), "unmarked and outside the roots: {rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.contains("bare-wt") && w.contains("outside the scratch roots")),
            "{rep:?}"
        );
        for tree in [&wt, &wt2, &wt7] {
            assert!(
                rep.kept
                    .iter()
                    .any(|(p, _, why)| p.as_str() == tree.to_str().unwrap()
                        && (why.contains("creation") || why.contains("marked Fleet-owned"))),
                "unproven tree must be reported: {tree:?}: {rep:?}"
            );
        }
        assert!(rep.removed.is_empty(), "no unproven tree removed: {rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.contains("shared-wt") && w.contains("live agent")),
            "{rep:?}"
        );
        assert!(
            !rep.kept.iter().any(|(p, _, _)| p.contains("other-wt")),
            "silently skipped, not a keep: {rep:?}"
        );
        assert!(co5.exists(), "the repo stays");
        // An unmarked record outside the agent's up stretch is nobody's: kept, and said.
        host.reap_extras(&mut rep, &attr, &live, "agent:h/s/fx2")
            .await;
        assert!(wt6.exists(), "made outside its stretch: {rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.contains("stale-wt") && w.contains("not made while it was up")),
            "{rep:?}"
        );
    }

    /// #442, the keep: an extra tree whose commits sit on no remote — and whose repo names
    /// no slug to check PRs against — is kept and reported, never silently dropped. Its
    /// unpushed commits and its uncommitted work leave as patches under the stash root
    /// first, so the kept tree is not their only copy.
    #[tokio::test]
    async fn a_proven_tree_with_unpushed_work_is_stashed_reported_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (mut host, _fake, _) = host_on_oc(dir.path()).await;
        let dv = "agent:h/s/dv";
        let wt = made_claim_tree(&host, &root, "unpushed", dv);
        let co = crate::retire::main_of(&wt).unwrap();
        connect_seeded_hub(&mut host, dir.path()).await;
        let git = |args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-c", "user.email=t@t", "-c", "user.name=t"])
                .args(["-C", wt.to_str().unwrap()])
                .args(args)
                .status()
                .unwrap()
                .success();
            assert!(ok, "{args:?}");
        };
        git(&["commit", "-q", "--allow-empty", "-m", "wip"]);
        std::fs::write(wt.join("notes.txt"), "wip\n").unwrap();
        let mut rep = crate::sweep::Report::default();
        let view = host.view().unwrap();
        assert!(crate::retire::creation_proven(&view.state, "h", wt.to_str().unwrap()).is_ok());
        let mut scan = host.dead_scan(&view.state).await;
        let claim = Candidacy {
            os: vec![dv.into()],
            marked: Some(dv.into()),
            tree: crate::tree::Tree::Dead {
                since: Utc::now() - chrono::Duration::hours(8),
            },
            after: Duration::ZERO,
            born: None,
            siblings: false,
            stash_kept: true,
            floor: false,
        };
        host.retire_tree(
            &mut rep,
            &mut scan,
            &wt,
            wt.to_str().unwrap(),
            co.to_str().unwrap(),
            &claim,
        )
        .await;
        assert!(wt.exists(), "nothing provably safe: {rep:?}");
        let kept = rep
            .kept
            .iter()
            .find(|(p, _, _)| p.contains("unpushed-wt"))
            .unwrap_or_else(|| panic!("{rep:?}"));
        assert!(kept.2.contains("no remote"), "{:?}", kept.2);
        let patches = dir.path().join("retired-patches");
        let names: Vec<String> = std::fs::read_dir(&patches)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            names.iter().any(|n| n.ends_with("-commits.patch")),
            "the unpushed commit as a patch: {names:?}"
        );
        assert!(
            names.iter().any(|n| n.ends_with("-uncommitted.patch")),
            "the uncommitted work as a patch: {names:?}"
        );
        assert!(kept.2.contains("its work is in"), "{:?}", kept.2);
    }

    #[tokio::test]
    async fn a_second_clone_is_learned_from_an_agent_named_tree_under_tmp() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-c", "user.email=t@t", "-c", "user.name=t"])
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap()
                .success();
            assert!(ok, "{args:?}");
        };
        let clone = root.join("clone2");
        std::fs::create_dir(&clone).unwrap();
        git(&clone, &["init", "-q", "-b", "main"]);
        git(&clone, &["commit", "-q", "--allow-empty", "-m", "i"]);
        let tmp = root.join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        for dir in ["dv1050-check-1a2b3c4d", "someone-elses"] {
            let p = tmp.join(dir);
            git(
                &clone,
                &["worktree", "add", "-q", "--detach", p.to_str().unwrap()],
            );
        }
        let mut s = crate::state::State::default();
        assert!(
            agent_clones(&s, std::slice::from_ref(&tmp))
                .await
                .is_empty(),
            "no agent known"
        );
        s.spawned.insert("agent:a/s/dv-1050".into());
        let got = agent_clones(&s, &[tmp]).await;
        assert_eq!(
            got.into_iter().collect::<Vec<_>>(),
            [clone.to_string_lossy().into_owned()]
        );
    }

    #[tokio::test]
    async fn the_clone_scan_refreshes_every_tenth_scan_and_serves_the_cache_between() {
        // #365: the walk of the temp roots is a steady syscall cost on a busy machine, so it
        // runs every tenth scan; between scans the cached clones stand in.
        let d = tempfile::tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-c", "user.email=t@t", "-c", "user.name=t"])
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap()
                .success();
            assert!(ok, "{args:?}");
        };
        let clone = root.join("clone2");
        std::fs::create_dir(&clone).unwrap();
        git(&clone, &["init", "-q", "-b", "main"]);
        git(&clone, &["commit", "-q", "--allow-empty", "-m", "i"]);
        let tmp = root.join("tmp");
        std::fs::create_dir(&tmp).unwrap();
        let tree = tmp.join("dv1050-check-1a2b3c4d");
        git(
            &clone,
            &["worktree", "add", "-q", "--detach", tree.to_str().unwrap()],
        );
        let mut s = crate::state::State::default();
        s.spawned.insert("agent:a/s/dv-1050".into());
        let mut cs = CloneScan::default();
        let first = cs.get(&s, std::slice::from_ref(&tmp)).await.clone();
        assert_eq!(
            first.into_iter().collect::<Vec<_>>(),
            [clone.to_string_lossy().into_owned()],
            "the first scan walks"
        );
        git(
            &clone,
            &["worktree", "remove", "--force", tree.to_str().unwrap()],
        );
        for scan in 1..10 {
            assert!(
                !cs.get(&s, std::slice::from_ref(&tmp)).await.is_empty(),
                "scan {scan} serves the cache, not a fresh walk"
            );
        }
        assert!(
            cs.get(&s, std::slice::from_ref(&tmp)).await.is_empty(),
            "the tenth scan after walks again and sees the tree gone"
        );
    }
}
