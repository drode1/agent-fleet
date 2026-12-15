//! `agent-fleet host`: one per machine and herdr session. Presence from herdr, disk health, a local replica of the log,
//! and doorbell delivery into herdr agents.

use crate::presence::older;
use crate::tell::{Delivery, Key, Mail, Move, next_delivery};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Notify;

use crate::client::{Client, Refused, Sent};
use crate::event::*;
use crate::pane::{Local, Pane, PaneMove, PaneStore, PaneWrite};
use crate::scan;
use crate::state::State;
use crate::store::{Standing, Store, UnknownCursor};

/// herdr socket protocol this build understands.
pub const HERDR_PROTOCOL: u64 = 22;

// ---------- herdr socket API: newline-delimited JSON, one request per connection ----------

/// An open herdr subscription. herdr ends it when the client hangs up, so the write half lives here too.
struct Sub {
    lines: Lines<BufReader<OwnedReadHalf>>,
    _wr: OwnedWriteHalf,
}

/// A request herdr certainly did not act on: never sent, or answered with an error. Any other
/// failure leaves it unknown.
#[derive(Debug)]
struct NotTaken(String);

impl std::fmt::Display for NotTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotTaken {}

async fn send(sock: &Path, method: &str, params: Value) -> Result<(Value, Sub)> {
    let stream = UnixStream::connect(sock)
        .await
        .map_err(|e| NotTaken(format!("connect herdr at {}: {e}", sock.display())))?;
    let (rd, mut wr) = stream.into_split();
    let req = json!({ "id": "fleet", "method": method, "params": params });
    wr.write_all(format!("{req}\n").as_bytes()).await?;
    let mut lines = BufReader::new(rd).lines();
    let line = lines
        .next_line()
        .await?
        .with_context(|| format!("herdr closed the connection on {method}"))?;
    let mut res: Value = serde_json::from_str(&line)?;
    if let Some(err) = res.get("error") {
        return Err(NotTaken(format!("herdr {method}: {err}")).into());
    }
    Ok((res["result"].take(), Sub { lines, _wr: wr }))
}

/// The agent an `agent.get` reply describes, or `None` when its pane holds none: herdr 0.9.5
/// omits the inner `agent` key for a named pane back at its shell (#402), and may send `null`.
pub(crate) fn running_agent(got: &Value) -> Option<&Value> {
    got.get("agent")
        .filter(|a| a.get("agent").is_some_and(|k| !k.is_null()))
}

pub async fn herdr_call(sock: &Path, method: &str, params: Value) -> Result<Value> {
    Ok(send(sock, method, params).await?.0)
}

async fn herdr_subscribe(sock: &Path, subscriptions: Value) -> Result<Sub> {
    Ok(send(
        sock,
        "events.subscribe",
        json!({ "subscriptions": subscriptions }),
    )
    .await?
    .1)
}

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
struct LiveRetire<'a> {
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
    pub herdr_socket: PathBuf,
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

/// How long a ring waits for its program's `prompt` (`Host::took_turn`): the hook posts to the
/// hub and the replica follows it.
const PROMPT_WAIT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 20 });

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

/// The herdr session an agent last ran: `agent_session.value`, and its program.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Session {
    pub(crate) id: String,
    pub(crate) kind: String,
}

const SESSIONS: &str = "sessions.json";

/// What `save_sessions` wrote; none (or unreadable: logged) is an empty map.
fn load_sessions(dir: &Path) -> BTreeMap<String, Session> {
    let file = dir.join(SESSIONS);
    let read = match std::fs::read_to_string(&file) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return BTreeMap::new(),
        r => r.map_err(anyhow::Error::from),
    };
    read.and_then(|t| Ok(serde_json::from_str(&t)?))
        .unwrap_or_else(|e| {
            // Kept aside, not overwritten by the next save.
            let bad = dir.join(format!("{SESSIONS}.bad-{}", Utc::now().timestamp()));
            let kept = std::fs::rename(&file, &bad).map_or_else(
                |r| format!("not moved aside: {r}"),
                |()| format!("moved to {}", bad.display()),
            );
            eprintln!(
                "agent-fleet host: {} unreadable, no sessions known ({kept}): {e:#}",
                file.display()
            );
            BTreeMap::new()
        })
}

fn save_sessions(dir: &Path, s: &BTreeMap<String, Session>) -> Result<()> {
    let tmp = dir.join(format!(".{SESSIONS}.tmp"));
    let mut f = std::fs::File::create(&tmp)?;
    std::io::Write::write_all(&mut f, &serde_json::to_vec_pretty(s)?)?;
    // A power cut, the restart #404 is about, must not leave an empty file.
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(SESSIONS))?;
    Ok(())
}

/// The session herdr reports for a pane's agent (`agent_session.value`); a pane back at its
/// shell keeps its last one.
fn session_of(info: &Value) -> Option<&str> {
    info["agent_session"]["value"]
        .as_str()
        .filter(|s| !s.is_empty())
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
    /// What is in each herdr pane. `PaneStore` hands out one ordered write permit at a time:
    /// a report is applied whole before the next one moves a pane (#535).
    panes: PaneStore,
    /// Agent id → the herdr session it last ran (`sessions.json` in the data dir), so a pane
    /// herdr restores unnamed on that session is the agent again (#404).
    sessions: Mutex<BTreeMap<String, Session>>,
    next_epoch: AtomicU64,
    /// Sequences herdr reports. Every row of one inventory carries its sequence; a detection
    /// applied after it carries a newer one, so the older list cannot remove it.
    next_report: AtomicU64,
    /// Agents that left their pane since the delivery loop's last pass.
    incarnations: Mutex<Incarnations>,
    /// Reads a filesystem's free space (#577): `real_fs`; a test's never short.
    pub(crate) fs: crate::sweep::FsReader,
    /// Wakes the delivery loop.
    pub(crate) wake: Notify,
    /// Fires after an `agent.state` is recorded.
    seen: Notify,
    started: Instant,
    n: Counters,
    /// The run mode (serving, draining for a replaced binary, exiting) with the work in flight
    /// behind its one lock, so a mode change and a guard's registration cannot slip apart.
    run: Mutex<crate::run_mode::Run>,
    /// The rotation attempt whose dead-child incarnation wait was already logged.
    rotation_wait_logged: Mutex<Option<u32>>,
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
    herdr_errors: AtomicU64,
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
/// How long after a queued ring the host waits before it looks for the text on the screen.
const QUEUE_CHECK: Duration = Duration::from_secs(2);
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

/// The UDIDs still usable by a device/test tool: anything `devicectl` sees connected plus
/// every booted simulator. `None` when the toolchain cannot answer — a list that may be
/// incomplete proves no device gone, so the whole stray pass skips rather than guesses.
async fn live_devices() -> Option<HashSet<String>> {
    if !cfg!(target_os = "macos") {
        return Some(HashSet::new());
    }
    async fn out_of(args: &[&str]) -> Option<String> {
        let out = tokio::process::Command::new("xcrun")
            .args(args)
            .output()
            .await
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    }
    let connected = out_of(&["devicectl", "list", "devices"]).await?;
    let booted = out_of(&["simctl", "list", "devices", "booted"]).await?;
    Some(
        scan::udids(&connected)
            .union(&scan::udids(&booted))
            .cloned()
            .collect(),
    )
}

/// The build and download caches every toolchain fills, relative to home (#248). With herdr's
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

/// What one breakdown measures: each `<repo>/<name>` worktree under `worktrees` (or a worktree
/// made straight in it, which has its own `.git`), each served checkout's `.claude/worktrees`
/// (Claude Code's subagent worktrees), and the
/// `CACHE_ROOTS` present under `home`, with `IOS_CACHE_ROOTS` when `ios`. A symlink is never a
/// root (dust follows one handed to it), and nothing on a mount home is not on is (#240).
fn disk_roots(
    home: &Path,
    worktrees: &Path,
    checkouts: &[PathBuf],
    mounts: &HashSet<PathBuf>,
    ios: bool,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let real_dir = |p: &Path| {
        std::fs::symlink_metadata(p).is_ok_and(|m| m.is_dir()) && !foreign(p, home, mounts)
    };
    let dirs = |p: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| real_dir(p))
            .collect()
    };
    let mut trees: Vec<PathBuf> = if real_dir(worktrees) {
        dirs(worktrees)
            .into_iter()
            .flat_map(|r| {
                if r.join(".git").exists() {
                    vec![r]
                } else {
                    dirs(&r)
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    trees.extend(
        checkouts
            .iter()
            .map(|c| c.join(".claude").join("worktrees"))
            .filter(|p| real_dir(p)),
    );
    trees.sort();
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

/// The cached answer to "what uses the disk" on `volume`: each herdr worktree, the subagent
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
    let worktrees =
        crate::scan::herdr_worktrees().unwrap_or_else(|| home.join(".herdr").join("worktrees"));
    let (trees, caches) = disk_roots(home, &worktrees, &checkouts, &mount_points(), ios);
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

/// Everything the sweep knows of the ground a process may stand in: the worktrees the scan
/// found, who claims them, and the fleet's proof it made each one.
struct Ground<'a> {
    /// `(path, linked)` per worktree the scan knows — main checkouts and trees alike.
    all: &'a [(String, bool)],
    /// The worktrees live agents are assigned (contain or are contained by the judged path).
    assigned: &'a [String],
    /// Worktree → the agents ever spawned on it, from the spawn records.
    owners: &'a HashMap<String, Vec<String>>,
    /// Worktrees a spawn still claims — the handoff gap: an unanswered spawn's request
    /// worktree, a marked tree whose agent has an unanswered spawn, and an answered spawn's
    /// tree while its agent is not up yet, and a tree named for a live agent here
    /// (`scan::named_worktrees`). A failed spawn claims nothing.
    claimed: &'a HashSet<String>,
    /// Agents that are up.
    up: &'a HashSet<String>,
    /// `(path, repo)` per recorded worktree — includes ones already gone from disk.
    recorded: &'a [(String, String)],
    /// Worktrees that are on disk (a member of `recorded` missing here is `gone`).
    on_disk: &'a HashSet<String>,
    /// Repos whose `worktree list` did not answer — their trees are never `gone`.
    unanswered: &'a HashSet<String>,
    /// `scan::fleet_marked` — a test can stub the filesystem check.
    marked: &'a dyn Fn(&str, Option<&str>) -> bool,
    /// Each fleet-made tree as retirement reads it (`ground_trees`): the same table state, with
    /// the time its owner died or its spawn answered.
    trees: &'a HashMap<String, crate::tree::Tree>,
    /// When the ground is read: a tree is a grave once it has been dead as long as a retire waits.
    now: DateTime<Utc>,
}

/// Whether `agent`'s spawn still holds its tree as the ownership table reads it: claimed, or
/// booting, and not yet gone stale (`tree_of`). The kill scan and the retire ask this one way.
fn live_claim(state: &State, agent: &str, now: DateTime<Utc>) -> bool {
    matches!(
        crate::tree::tree_of(state, &[agent.to_string()], now),
        crate::tree::Tree::Claimed { .. } | crate::tree::Tree::Booting { .. }
    )
}

/// The kill scan's view of this host's spawn records: the trees each names (`owners`), and the
/// ones a spawn still holds (`claimed`) — an unanswered or booting spawn whose claim is live
/// (`live_claim`), by the tree it names or the marker (`marked_agent`) it left in one.
fn spawn_claims(
    state: &State,
    host: &str,
    up: &HashSet<String>,
    all: &[(String, bool)],
    now: DateTime<Utc>,
    marked_agent: &dyn Fn(&str) -> Option<String>,
) -> (HashMap<String, Vec<String>>, HashSet<String>) {
    let mut owners: HashMap<String, Vec<String>> = HashMap::new();
    let mut claimed: HashSet<String> = HashSet::new();
    for s in state.spawns.values() {
        if s.request.host != host {
            continue; // another host's spawn claims trees on its own machine
        }
        match s.result() {
            // Unanswered: a handoff's request names the tree it lands in.
            None => {
                if let Some(w) = s.request.worktree.as_deref()
                    && live_claim(state, &s.request.agent, now)
                {
                    claimed.insert(crate::scan::real(w));
                }
            }
            Some(r) if r.ok => {
                if let Some(w) = r.worktree.as_deref() {
                    owners
                        .entry(crate::scan::real(w))
                        .or_default()
                        .push(s.request.agent.clone());
                    // The result landed but the agent is not up yet — a tree its agent
                    // is still booting into is claimed, never a grave.
                    if !up.contains(&s.request.agent) && live_claim(state, &s.request.agent, now) {
                        claimed.insert(crate::scan::real(w));
                    }
                }
            }
            // A failed spawn keeps no claim — its tree's uncommitted work is for a
            // retire's --decide, not for holding the ground hostage.
            Some(_) => {}
        }
    }
    // A fresh spawn's worktree is not in its request — the spawn marks the tree before
    // the answer lands and the marker names the agent, so a marked tree a landing spawn
    // owns is claimed the same: unanswered, or answered while the agent is not up.
    let pending: HashSet<&str> = state
        .spawns
        .values()
        .filter(|s| {
            s.request.host == host
                && match s.result() {
                    None => true,
                    Some(r) => r.ok && !up.contains(&s.request.agent),
                }
                && live_claim(state, &s.request.agent, now)
        })
        .map(|s| s.request.agent.as_str())
        .collect();
    if !pending.is_empty() {
        for (path, linked) in all {
            if *linked
                && let Some(agent) = marked_agent(path)
                && pending.contains(agent.as_str())
            {
                claimed.insert(path.clone());
            }
        }
    }
    (owners, claimed)
}

/// The ownership state of each tree the fleet's spawn records or markers name on `host`: what
/// `retire_dead` reads (`tree_of`, then `owned`), so the kill scan cannot disagree with it.
fn ground_trees(
    state: &State,
    host: &str,
    all: &[(String, bool)],
    now: DateTime<Utc>,
) -> HashMap<String, crate::tree::Tree> {
    let mut agents: HashMap<String, Vec<String>> = HashMap::new();
    let mut add = |path: String, agent: &str| {
        let e = agents.entry(path).or_default();
        if !e.iter().any(|a| a == agent) {
            e.push(agent.to_string());
        }
    };
    for s in state.spawns.values().filter(|s| s.request.host == host) {
        for w in [
            s.request.worktree.as_deref(),
            s.result().and_then(|r| r.worktree.as_deref()),
        ]
        .into_iter()
        .flatten()
        {
            add(scan::real(w), &s.request.agent);
        }
    }
    for (path, linked) in all {
        if *linked && let Some(a) = scan::marked_agent(path) {
            add(path.clone(), &a);
        }
    }
    agents
        .into_iter()
        .map(|(path, os)| {
            let t = crate::tree::owned(state, host, &path, crate::tree::tree_of(state, &os, now));
            (path, t)
        })
        .collect()
}

/// A scanned worktree as orphan ground: its canonical path, and whether it is linked rather
/// than the repository's main checkout. Git canonicalizes the paths it prints while a configured
/// repo path may pass through a symlink, so both sides are canonicalized before the comparison.
fn worktree_ground(w: &WorktreeState) -> (String, bool) {
    let path = crate::scan::real(&w.path);
    let linked = path != crate::scan::real(&w.repo);
    (path, linked)
}

/// The linked worktrees under herdr's worktree directory that no live agent holds and no
/// spawn claims. `assigned` containment runs both ways, as it does for a grave: a pane first
/// seen in a subdirectory still holds its tree, and a held nested tree protects the root
/// around it. A main checkout never appears here — `all` marks it unlinked — because its
/// processes may be the operator's own. Without herdr's root there is no unheld ground at
/// all: a person's own linked tree, wherever it sits, is never kill ground this way.
fn unheld_worktrees(g: &Ground, herdr_root: Option<&str>) -> Vec<String> {
    let Some(root) = herdr_root.map(crate::scan::real) else {
        return Vec::new();
    };
    let held = |path: &str| {
        g.assigned
            .iter()
            .any(|a| crate::scan::inside(path, a) || crate::scan::inside(a, path))
            || g.claimed
                .iter()
                .any(|c| crate::scan::inside(path, c) || crate::scan::inside(c, path))
    };
    let mut out: Vec<String> = g
        .all
        .iter()
        .filter(|(_, linked)| *linked)
        .map(|(path, _)| path.clone())
        .filter(|path| crate::scan::inside(path, &root) && !held(path))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The trees under `root` a live agent here made for itself, named for it (`scan::named_worktrees`).
/// A tree the fleet made (a spawn record in `owners`, or its marker) has its owner on record:
/// a name match never overrules that, so a retired `dv-12-review` stays a grave while `dv-12`
/// lives.
fn named_claims(
    all: &[(String, bool)],
    root: &str,
    names: &[&str],
    owners: &HashMap<String, Vec<String>>,
    marked: &dyn Fn(&str, Option<&str>) -> bool,
) -> Vec<String> {
    crate::scan::named_worktrees(all, root, names)
        .into_iter()
        .filter(|p| !owners.contains_key(p) && !marked(p, None))
        .collect()
}

/// The trees under `root` the fleet did not make (no spawn record in `owners`, no marker) whose
/// directory name `cache::tree_owner` gives to an agent that is up on any host, or whose direct
/// lead is up: a tree an agent or its worker made by hand, over ssh too, is held while either
/// lives (#366). The root coordinator holds nothing this way: it leads every worker it spawned
/// and runs for days, so its leftovers would never be proved.
fn up_named_claims(
    all: &[(String, bool)],
    root: &str,
    state: &State,
    owners: &HashMap<String, Vec<String>>,
    marked: &dyn Fn(&str, Option<&str>) -> bool,
) -> Vec<String> {
    all.iter()
        .filter(|(path, linked)| *linked && path != root && crate::scan::inside(path, root))
        .filter(|(path, _)| !owners.contains_key(path) && !marked(path, None))
        .filter(|(path, _)| {
            Path::new(path)
                .file_name()
                .and_then(|f| f.to_str())
                .and_then(|dir| crate::cache::tree_owner(state, dir))
                .is_some_and(|id| {
                    let up = |a: &str| state.agents.contains_key(a);
                    let lead = state.roles.get(&id).and_then(|r| r.lead.as_deref());
                    up(&id)
                        || lead.is_some_and(|l| {
                            up(l)
                                && state
                                    .roles
                                    .get(l)
                                    .is_none_or(|r| r.level != Level::RootCoordinator)
                        })
                })
        })
        .map(|(path, _)| path.clone())
        .collect()
}

/// The worktrees dead to the fleet, split from the live ones: `retired` — linked (`all`'s
/// flag) worktrees on disk — and `gone` — `recorded` worktrees no longer on disk. Either is a
/// grave only when the fleet provably made it — a spawn record names it (`owners`), or the
/// marker a spawn left in the tree's git admin dir is there (`fleet_marked` — the record is
/// pruned 24 h after its answer; the marker is not) — every agent that ever spawned into it
/// is down, nobody is assigned it, and no unanswered spawn claims it (the gap between a
/// handoff's old agent closing and its new one landing). A worktree nobody spawned — the
/// user's own, even under herdr's directory — is `live` ground for these grave proofs, as is
/// every other worktree the scan knows. An `assigned` path can sit inside its worktree (a
/// hand-started agent's first cwd is the pane's, not the root), so `inside` in either direction
/// claims it.
fn dead_worktrees(g: &Ground) -> (Vec<String>, Vec<String>, Vec<String>) {
    let is_assigned = |path: &str| {
        g.assigned
            .iter()
            .any(|a| crate::scan::inside(path, a) || crate::scan::inside(a, path))
    };
    let repo_of = |path: &str| {
        g.recorded
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, r)| r.as_str())
    };
    let fleet_made = |path: &str| g.owners.contains_key(path) || (g.marked)(path, repo_of(path));
    // The ground's tree (`tree.rs`): a kill is on `Dead` ground only. The ground has no clock,
    // so a dead tree carries the earliest time: it is asked "dead?", never "dead for how long?".
    let tree_of = |path: &str| {
        use crate::tree::{Event, Tree};
        if !fleet_made(path) {
            Tree::Foreign
        } else if g.claimed.contains(path) {
            Tree::Claimed { spawn: path.into() }
        } else if is_assigned(path) {
            // A live pane's cwd is in it.
            Tree::Held {
                owners: std::collections::BTreeSet::from([path.to_string()]),
            }
        } else {
            // The tree retirement reads, when the scan has one; else the earliest time: asked
            // "dead?", with nothing to say for how long.
            let mut t = g.trees.get(path).cloned().unwrap_or(Tree::Dead {
                since: chrono::DateTime::<Utc>::MIN_UTC,
            });
            for a in g.owners.get(path).into_iter().flatten() {
                if g.up.contains(a) {
                    let up = Event::AgentUp { agent: a.clone() };
                    t = crate::tree::next(&t, &up).unwrap_or(t);
                }
            }
            t
        }
    };
    let dead = |path: &str| crate::tree::may_retire(&tree_of(path), g.now, crate::tree::DEAD_AFTER);
    let retired: Vec<String> = g
        .all
        .iter()
        .filter(|(_, linked)| *linked)
        .map(|(path, _)| path.clone())
        .filter(|path| dead(path))
        .collect();
    let gone: Vec<String> = g
        .recorded
        .iter()
        .filter(|(path, repo)| {
            !g.on_disk.contains(path) && !g.unanswered.contains(repo) && dead(path)
        })
        .map(|(path, _)| path.clone())
        .collect();
    let graves: HashSet<&str> = retired.iter().chain(&gone).map(String::as_str).collect();
    let live: Vec<String> = g
        .all
        .iter()
        .map(|(p, _)| p.clone())
        .filter(|p| !graves.contains(p.as_str()))
        .collect();
    (retired, gone, live)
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

/// A pane `agent.list` shows no agent in — a bare restored shell — with the workspace it
/// sits in, so a dead owner can be tied to it (#438).
struct ShellPane {
    pane: String,
    workspace: String,
}

/// Once for all candidates of a dead-tree pass: the state fold, herdr's bare panes, the
/// pane→agent-name memory, the /proc table `unseen` and `idle_shell` checks take, and the
/// per-repo `worktree.list` and PR caches every candidate shares.
struct DeadScan<'a> {
    state: &'a crate::state::State,
    now: chrono::DateTime<chrono::Utc>,
    shells: HashMap<u32, ShellPane>,
    names: HashMap<String, String>,
    wtl: HashMap<String, Vec<Value>>,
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
        let sessions = Mutex::new(load_sessions(&cfg.data_dir));
        Self {
            cfg,
            client,
            replica: Mutex::new(replica),
            view: Mutex::default(),
            retiring_live: Mutex::default(),
            panes: PaneStore::default(),
            sessions,
            next_epoch: AtomicU64::new(1),
            next_report: AtomicU64::new(1),
            incarnations: Default::default(),
            fs: if cfg!(test) {
                crate::sweep::roomy_fs
            } else {
                crate::sweep::real_fs
            },
            wake: Notify::new(),
            seen: Notify::new(),
            started: Instant::now(),
            n: Counters::default(),
            run: Mutex::default(),
            rotation_wait_logged: Mutex::default(),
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

    /// Counts a failed herdr call, reported in `host.health`.
    pub(crate) fn herdr_error(&self) {
        bump(&self.n.herdr_errors);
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
            herdr_errors: get(&self.n.herdr_errors),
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

    /// Each herdr pane the fleet knows: its agent and the pane's shell pid. A pane herdr cannot
    /// describe is skipped.
    pub(crate) async fn pane_shells(&self) -> Result<Vec<(String, u32)>> {
        let asked = Instant::now();
        let list = herdr_call(&self.cfg.herdr_socket, "agent.list", json!({})).await?;
        let Some(agents) = list["agents"].as_array() else {
            bail!("agent.list answered without agents");
        };
        let mut out = Vec::new();
        for a in agents {
            let pane = a["pane_id"].as_str().unwrap_or_default();
            let Some(agent) = self.panes.read().running(pane).map(|l| l.agent.clone()) else {
                continue;
            };
            // A session changes inside a running agent (`/clear`): keep the latest.
            self.note_session(&agent, pane, a, asked);
            if self.owes_up(&agent) {
                self.born_again(pane, a).await;
            }
            let target = json!({ "pane_id": pane });
            let info = match herdr_call(&self.cfg.herdr_socket, "pane.process_info", target).await {
                Ok(info) => info,
                Err(err) => {
                    bump(&self.n.herdr_errors);
                    eprintln!("agent-fleet host: watch: processes of {pane}: {err:#}");
                    continue;
                }
            };
            if let Some(shell) = info["process_info"]["shell_pid"].as_u64() {
                out.push((agent, shell as u32));
            }
        }
        Ok(out)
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
    /// `write` is the ordered permit of the herdr report this detection is part of; `report` is
    /// that report's sequence. Every publication it makes is inside the permit, so no concurrent
    /// report can move the pane between the decision and the write.
    async fn agent_listed_ordered(
        &self,
        pane: &str,
        info: &Value,
        hub: Option<&State>,
        asked: Instant,
        report: u64,
        write: &mut PaneWrite<'_>,
    ) -> u64 {
        let epoch = self.next_epoch.fetch_add(1, Ordering::Relaxed);
        let prior = write.get(pane);
        if prior.as_ref().is_some_and(|p| report <= p.seen()) {
            return epoch;
        }
        let named = info["name"].as_str().filter(|n| !n.is_empty());
        let kept = match named {
            Some(_) => None,
            None => {
                let mem = prior.as_ref().and_then(|p| p.name().map(str::to_string));
                mem.map(|n| (n, "pane-name-memory"))
                    .or_else(|| self.resumed(pane, info).map(|n| (n, "session")))
            }
        };
        let agent = self.agent_id(
            named
                .or(kept.as_ref().map(|(n, _)| n.as_str()))
                .unwrap_or(pane),
        );
        if let Some((name, rule)) = &kept {
            if *rule == "session" {
                eprintln!(
                    "agent-fleet host: {pane} runs {name}'s last session: re-adopted as {name}"
                );
            }
            // Say who renamed and why before the `agent.up` that carries the name.
            self.publish(self.presence(Known::AgentRenamed(AgentRenamed {
                agent: agent.clone(),
                pane: pane.into(),
                from: Some(self.agent_id(pane)),
                rule: (*rule).into(),
            })))
            .await;
            let params = json!({ "target": pane, "name": name });
            // Timed: this runs under the one pane write permit.
            let call = herdr_call(&self.cfg.herdr_socket, "agent.rename", params);
            let renamed = tokio::time::timeout(Duration::from_secs(10), call).await;
            if let Err(e) = renamed.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer"))) {
                bump(&self.n.herdr_errors);
                eprintln!("agent-fleet host: rename {pane} to {name}: {e:#}");
            }
        }
        self.note_session(&agent, pane, info, asked);
        let state = agent_state(&info["agent_status"]);
        // The same agent re-detected keeps its counter, so a delivery in flight still sees it.
        let held = write
            .running(pane)
            .filter(|l| l.agent == agent)
            .map(|l| l.working);
        let kind = info["agent"].as_str().map(str::to_string);
        // A pane this host let go (its `agent.down` may still be in flight) is a birth.
        let owed = self.owes_up(&agent);
        if owed {
            self.publish_cleared(&agent).await;
        }
        let seen_session = hub.filter(|_| held.is_some() && !owed).and_then(|hub| {
            hub.agents
                .get(&agent)
                .filter(|a| a.pane.as_deref() == Some(pane) && !a.session.is_empty())
                .filter(|a| kind.is_none() || a.kind == kind)
                .map(|a| a.session.clone())
        });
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
        let written = self.publish(event).await;
        // A session the hub never got would have it refuse every later report of this pane.
        let session = seen_session
            .or_else(|| (!written).then(|| self.session_of(&agent)).flatten())
            .unwrap_or(id);
        let local = Local {
            agent: agent.clone(),
            state,
            working: held.unwrap_or(0),
            epoch,
            session,
            name: named
                .map(str::to_string)
                .or(kept.map(|(n, _)| n))
                .or_else(|| prior.and_then(|p| p.name().map(str::to_string))),
            seen: report,
        };
        if !write.apply(pane, PaneMove::Detected(local)) {
            return epoch;
        }
        if written && born {
            self.up_written(&agent);
        }
        self.wake.notify_one();
        epoch
    }

    /// Tests relist a pane without opening an inventory.
    #[cfg(test)]
    async fn agent_listed(
        &self,
        pane: &str,
        info: &Value,
        hub: Option<&State>,
        asked: Instant,
    ) -> u64 {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        self.agent_listed_ordered(pane, info, hub, asked, report, &mut write)
            .await
    }

    /// The name of the known agent whose last session the unnamed agent in `pane` runs, unless
    /// that agent is up in another pane.
    fn resumed(&self, pane: &str, info: &Value) -> Option<String> {
        info["agent"].as_str()?;
        let id = session_of(info)?;
        let prefix = self.agent_id("");
        let agent = self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .find(|(a, s)| s.id == id && a.starts_with(&prefix))
            .map(|(a, _)| a.clone())?;
        let live = self.panes.read().runs_elsewhere(&agent, pane);
        (!live).then(|| short(&agent).to_string())
    }

    /// Records the session of the agent `info` describes in `pane`, unless it is a pane-id stub.
    fn note_session(&self, agent: &str, pane: &str, info: &Value, asked: Instant) {
        // An older answer: nothing it says is news.
        if let Some(id) = session_of(info)
            && !self.heard_session(agent, id, asked)
        {
            return;
        }
        if agent != self.agent_id(pane)
            && let (Some(kind), Some(id)) = (info["agent"].as_str(), session_of(info))
        {
            self.remember_session(agent, kind, id);
        }
    }

    /// Whether a changed session still waits for its `agent.up` to be written.
    fn owes_up(&self, agent: &str) -> bool {
        self.incarnations.lock().unwrap().owed_up.contains(agent)
    }

    fn up_written(&self, agent: &str) {
        self.incarnations.lock().unwrap().owed_up.remove(agent);
    }

    /// The agent in `pane` changed session in place (`/clear`): a new `agent.up`, so a report
    /// stamped with the old one is refused.
    async fn born_again(&self, pane: &str, info: &Value) {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        let Some(l) = write.running(pane) else {
            return;
        };
        if l.seen >= report {
            return;
        }
        let up = AgentUp {
            agent: l.agent.clone(),
            host: self.cfg.host.clone(),
            kind: info["agent"].as_str().map(str::to_string),
            state: l.state,
            pane: Some(pane.to_string()),
        };
        self.publish_cleared(&l.agent).await;
        let event = self.birth(up);
        if !self.publish(event.clone()).await {
            return;
        }
        self.up_written(&l.agent);
        write.apply(
            pane,
            PaneMove::Adopted {
                epoch: l.epoch,
                session: event.id,
                seen: report,
            },
        );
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

    /// Records `agent`'s session on disk when it changed. A session is one agent's: an agent
    /// that ran it before (an `adopt` under another name) no longer does.
    // ponytail: one entry per named agent ever run here, never pruned; prune by age if it grows.
    fn remember_session(&self, agent: &str, kind: &str, id: &str) {
        let new = Session {
            id: id.into(),
            kind: kind.into(),
        };
        let mut s = self.sessions.lock().unwrap();
        if s.get(agent) == Some(&new) {
            return;
        }
        let before = s.clone();
        s.retain(|_, v| v.id != id);
        s.insert(agent.into(), new);
        if let Err(e) = save_sessions(&self.cfg.data_dir, &s) {
            eprintln!(
                "agent-fleet host: save the session of {agent} (the next agent.up retries): {e:#}"
            );
            *s = before;
        }
    }

    /// `pane` is at its shell (`info` has no `agent`). If it held a known agent the hub had up
    /// (`was_up`), by its last session or by name, tell that agent's lead how to resume it;
    /// nothing is started. The root coordinator's report goes to every domain lead that is up.
    /// An agent that left its pane on purpose was taken down then, so it is not reported.
    #[cfg(test)]
    pub(crate) async fn at_shell(&self, pane: &str, info: &Value, was_up: &HashSet<String>) {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        self.at_shell_ordered(pane, info, was_up, report, &mut write)
            .await;
    }

    /// `at_shell` inside the ordered permit of its report.
    async fn at_shell_ordered(
        &self,
        pane: &str,
        info: &Value,
        was_up: &HashSet<String>,
        report: u64,
        write: &mut PaneWrite<'_>,
    ) {
        if !info["agent"].is_null() {
            return;
        }
        let prefix = self.agent_id("");
        let found = {
            let s = self.sessions.lock().unwrap();
            let by_session = session_of(info)
                .and_then(|id| s.iter().find(|(a, v)| v.id == id && a.starts_with(&prefix)));
            let by_name = || {
                let name = info["name"].as_str().filter(|n| !n.is_empty())?;
                s.get_key_value(&self.agent_id(name))
            };
            by_session
                .or_else(by_name)
                .map(|(a, v)| (a.clone(), v.clone()))
        };
        let Some((agent, sess)) = found else { return };
        let owed = matches!(
            write.get(pane),
            Some(Pane::AtShell { agent: ref a, reported: false, .. }) if *a == agent
        );
        if write.runs_elsewhere(&agent, pane) || !(owed || was_up.contains(&agent)) {
            return;
        }
        if !write.apply(
            pane,
            PaneMove::ShellOwed {
                agent: agent.clone(),
                seen: report,
            },
        ) {
            return;
        }
        // After a herdr restart the shell is in a new pane: the program ended all the same.
        self.ended(&agent);
        self.publish_cleared(&agent).await;
        let resume = match sess.kind.as_str() {
            "codex" => format!("codex resume {}", sess.id),
            k => format!("{k} --resume {}", sess.id),
        };
        let name = short(&agent);
        let text = format!(
            "{name} is back at its shell in {pane} after a herdr restart; nothing was started. Resume it with: herdr pane run {pane} '{resume}'"
        );
        eprintln!("agent-fleet host: {text}");
        let leads = self.at_shell_leads(&agent);
        if leads.is_empty() {
            eprintln!(
                "agent-fleet host: nobody is up to hear that {name} is at its shell; the next inventory tries again"
            );
            return;
        }
        let mut all = true;
        for to in leads {
            let m = Known::MsgSent(MsgSent {
                to,
                kind: "BLOCKED".into(),
                reference: name.into(),
                text: text.clone(),
                closes: Vec::new(),
                group: None,
            });
            if !self.publish(self.presence(m)).await {
                eprintln!(
                    "agent-fleet host: the at-shell report of {name} was not written; the next inventory tries again"
                );
                all = false;
            }
        }
        if all {
            write.apply(pane, PaneMove::ShellReported { agent });
        }
    }

    /// Who hears that `agent` is at its shell: every up domain lead for the root coordinator,
    /// else its lead (its spawn's, else its role's, else the coordinator). None without a view:
    /// the coordinator may be the very agent at its shell.
    fn at_shell_leads(&self, agent: &str) -> Vec<String> {
        let v = match self.view() {
            Ok(v) => v,
            Err(e) => {
                eprintln!("agent-fleet host: who hears that {agent} is at its shell: {e:#}");
                return Vec::new();
            }
        };
        let s = &v.state;
        if s.roles
            .get(agent)
            .is_some_and(|r| r.level == Level::RootCoordinator)
        {
            return s
                .roles
                .iter()
                .filter(|(id, r)| r.level == Level::DomainLead && s.agents.contains_key(id))
                .map(|(id, _)| id.clone())
                .collect();
        }
        let lead = crate::spawn::find_spawn(s, agent)
            .map(crate::spawn::lead_of)
            .or_else(|| s.roles.get(agent).and_then(|r| r.lead.clone()));
        vec![lead.unwrap_or_else(|| COORDINATOR.into())]
    }

    /// `agent-fleet adopt` renamed `pane` in herdr: register its agent under the new name.
    pub(crate) async fn adopt(self: &Arc<Self>, pane: &str) {
        match herdr_call(
            &self.cfg.herdr_socket,
            "agent.get",
            json!({ "target": pane }),
        )
        .await
        {
            Ok(info) => self.adopted(pane, &info["agent"]).await,
            Err(e) => {
                bump(&self.n.herdr_errors);
                eprintln!("agent-fleet host: adopt {pane}: {e:#}");
            }
        }
    }

    /// Up under the name `info` carries; the record it had in this pane (the pane-id stub, or
    /// any other) goes down, `adopted as <name>`, unless another pane still holds that agent.
    pub(crate) async fn adopted(self: &Arc<Self>, pane: &str, info: &Value) {
        // The agent quit since `adopt` ran (or the event is replayed after a restart): a bare
        // shell is not an agent, and nothing would ever take the phantom down.
        if info["agent"].is_null() {
            return;
        }
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        let ran = write.running(pane);
        let old = ran
            .as_ref()
            .map_or_else(|| self.agent_id(pane), |l| l.agent.clone());
        let epoch = self
            .agent_listed_ordered(pane, info, None, Instant::now(), report, &mut write)
            .await;
        let new = write.running(pane).map(|l| l.agent.clone());
        let held = write.agents().iter().any(|(_, l)| l.agent == old);
        if let Some(new) = &new
            && *new != old
            && let Some(ran) = &ran
        {
            self.hand_over_ordered(ran, report, &mut write);
        }
        // With no record of its own, only a session the hub has up in this very pane.
        let session = ran.map(|l| l.session).or_else(|| {
            let view = self.view().ok()?;
            let a = view.state.agents.get(&old)?;
            (a.pane.as_deref() == Some(pane)).then(|| a.session.clone())
        });
        if let Some(new) = new.filter(|n| *n != old && !held) {
            self.publish(self.presence(Known::AgentDown(AgentDown {
                agent: old,
                reason: Some(format!("adopted as {}", crate::spawn::short(&new))),
                session,
            })))
            .await;
        }
        drop(write);
        self.watch_pane(pane.to_string(), epoch);
    }

    /// Forgets `pane`. `agent.down` is published only if that agent is not alive in another pane
    /// (a moved pane, or herdr restored with the agent elsewhere).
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
        if write.agents().iter().any(|(_, o)| o.agent == l.agent) {
            self.hand_over_ordered(&l, report, &mut write);
            return;
        }
        // Every attempt made on it is an older one now.
        self.ended(&l.agent);
        // Read before `agent.down` is applied: it drops the agent, and its spawn record with it
        // once that is 24 h old. Only a real close retires; a pane its agent merely left, or a
        // herdr listing gap, leaves a live shell in the tree.
        let closed = matches!(reason, "pane closed" | "workspace closed");
        let target = closed.then(|| self.retire_target(&l.agent)).flatten();
        let written = self
            .publish(self.presence(Known::AgentDown(AgentDown {
                session: Some(l.session.clone()),
                agent: l.agent.clone(),
                reason: Some(reason.into()),
            })))
            .await;
        // A written down the fold did not take: a newer incarnation holds the name.
        if written
            && self
                .view()
                .is_ok_and(|v| v.state.agents.contains_key(&l.agent))
        {
            eprintln!(
                "agent-fleet host: {} is up in a newer session: nothing cleaned",
                l.agent
            );
            return;
        }
        // A closed pane's agent is gone, so is any use of its scratch dir: remove it now,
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

    /// `closed` no longer runs its agent but other panes of that name do. If the hub holds the
    /// agent in `closed`'s session, they speak for it from now: else nobody could end it.
    fn hand_over_ordered(&self, closed: &Local, report: u64, write: &mut PaneWrite<'_>) {
        if self.session_of(&closed.agent).as_ref() != Some(&closed.session) {
            return;
        }
        let others: Vec<(String, u64)> = write
            .agents()
            .into_iter()
            .filter(|(_, l)| l.agent == closed.agent)
            .map(|(p, l)| (p, l.epoch))
            .collect();
        for (pane, epoch) in others {
            let adopted = PaneMove::Adopted {
                epoch,
                session: closed.session.clone(),
                seen: report,
            };
            if !write.apply(&pane, adopted) {
                eprintln!(
                    "agent-fleet host: {pane} did not take {}'s session",
                    closed.agent
                );
            }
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
            let done = match crate::spawn::retire_in(&host, &repo, &wt, &agent).await {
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

    /// Attribute extra trees to agents (inline: in memory plus one git call per cwd), then hand
    /// the removals to a spawned task, so `lsof`, git and `uv cache prune` never block the scan
    /// loop. At most one task runs at a time; its result is applied by a later scan.
    async fn sweep_once(
        self: &Arc<Self>,
        sw: &mut Sweeps,
        tops: &BTreeMap<String, BTreeSet<String>>,
        repos: &[String],
        named: &BTreeMap<String, Option<String>>,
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
        let herdr_root = scan::herdr_worktrees().map(|r| scan::real(&r.to_string_lossy()));
        let spawned_trees: HashSet<String> = state
            .spawns
            .values()
            .filter_map(|s| s.result()?.worktree.as_deref().map(scan::real))
            .collect();
        let now = Utc::now();
        for (agent, tops) in tops {
            let own = crate::spawn::find_spawn(state, agent)
                .and_then(|s| s.result()?.worktree.as_deref().map(scan::real));
            // Another agent's herdr worktree, or any tree under herdr's directory, is never an
            // agent's "extra": only scratch trees and other checkouts' worktrees are.
            let tops: Vec<String> = tops
                .iter()
                .filter(|t| !is_herdr_tree(t, herdr_root.as_deref(), &spawned_trees))
                .cloned()
                .collect();
            sw.dirty |= crate::sweep::record(&mut sw.attr, agent, own.as_deref(), &tops);
            // A sighting alone never writes the marker — a worker may only have `cd`'d in:
            // it lands when the tree was provably made while this agent was up, never for a
            // lead. The record above stands either way.
            for t in &tops {
                if scan::marked_agent(t).is_none()
                    && sw.attr.get(agent).is_some_and(|s| s.contains(t))
                    && crate::sweep::markable(state, agent, t, now)
                {
                    crate::sweep::mark(t, agent);
                }
            }
        }
        // The other attribution of #442: a linked worktree of a scanned repo with no fleet
        // marker, whose directory or branch names exactly one of this host's agents and whose
        // gitdir was made while it was up, is that agent's extra tree — recorded like a cwd
        // sighting and marked so every later path treats it as fleet-made. A herdr worktree
        // or a spawn's is nobody's extra, as the cwd sighting above filters them.
        for (t, branch) in named {
            if is_herdr_tree(t, herdr_root.as_deref(), &spawned_trees)
                || sw.attr.values().any(|s| s.contains(t))
                || scan::marked_agent(t).is_some()
            {
                continue;
            }
            if let Some(agent) =
                crate::sweep::claim(state, &self.cfg.host, t, branch.as_deref(), now)
            {
                sw.dirty |=
                    crate::sweep::record(&mut sw.attr, &agent, None, std::slice::from_ref(t));
                crate::sweep::mark(t, &agent);
            }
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
            .chain(herdr_root.iter().map(PathBuf::from))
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
        let checkouts: Vec<(String, PathBuf)> = self
            .cfg
            .checkouts_now()
            .map(|c| c.into_iter().collect())
            .unwrap_or_else(|e| {
                eprintln!("agent-fleet host: disk sweep: connected repos: {e:#}");
                Vec::new()
            });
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
        // fleet roots, the scratch root, herdr's worktree dir and every parent a recorded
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
        transcript_roots.extend(herdr_root.iter().map(PathBuf::from));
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
            .flat_map(|w| {
                [
                    crate::transcripts::encode(w),
                    crate::transcripts::encode(&scan::real(w)),
                ]
            })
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
            // herdr's and every spawn's trees are never orphans, however their HEAD stands:
            // a lead's tree may be detached (#226).
            not_orphans: herdr_root,
            spawn_trees: spawned_trees
                .iter()
                .cloned()
                .chain(
                    state
                        .spawns
                        .values()
                        .filter_map(|s| s.request.worktree.as_deref().map(scan::real)),
                )
                .collect(),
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
            self.reap_extras(&mut rep, &job.attr, &job.live, agent)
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
                for t in crate::sweep::linked_trees(repo).await {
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
            let trees = crate::sweep::orphan_candidates(
                &trees,
                Path::new(&scan::real(&job.scratch.to_string_lossy())),
                &temp,
                &globs,
                job.not_orphans.as_deref(),
                &job.spawn_trees,
            );
            let mut rep = crate::sweep::sweep_orphans(
                &trees,
                &job.attr,
                &job.live,
                &job.live_names,
                cache.as_deref(),
                probe,
                crate::sweep::real_pr_head,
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

    /// The bare panes herdr keeps — restored shells with no agent in them — as shell pid →
    /// pane. A failure means none are proved: every tree a holder sits in is kept.
    async fn shell_panes(&self) -> HashMap<u32, ShellPane> {
        let mut out = HashMap::new();
        let Ok(list) = herdr_call(&self.cfg.herdr_socket, "agent.list", json!({})).await else {
            return out;
        };
        for a in list["agents"].as_array().into_iter().flatten() {
            if !a["agent"].is_null() {
                continue;
            }
            let Some(pane) = a["pane_id"].as_str() else {
                continue;
            };
            let info = herdr_call(
                &self.cfg.herdr_socket,
                "pane.process_info",
                json!({ "pane_id": pane }),
            )
            .await;
            if let Some(pid) = info
                .ok()
                .and_then(|i| i["process_info"]["shell_pid"].as_u64())
            {
                out.insert(
                    pid as u32,
                    ShellPane {
                        pane: pane.to_string(),
                        workspace: a["workspace_id"].as_str().unwrap_or_default().to_string(),
                    },
                );
            }
        }
        out
    }

    /// The shared read a guarded dead-tree retire takes once for all candidates (#438, #442).
    async fn dead_scan<'a>(&self, state: &'a crate::state::State) -> DeadScan<'a> {
        let names = self.panes.read().names();
        DeadScan {
            state,
            now: Utc::now(),
            shells: self.shell_panes().await,
            names,
            wtl: HashMap::new(),
            procs: tokio::task::spawn_blocking(scan::Procs::read)
                .await
                .unwrap_or_default(),
            prs: HashMap::new(),
        }
    }

    /// One claimed tree's guarded retire (#438, #442): `claim` proves it dead-owned, then
    /// commits must sit on a remote or a merged or closed PR's tip, `open_in` may find only
    /// idle shells of panes tied to an owner — closed first — and the same `assess`/`finish`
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
            let Some(slug) = crate::spawn::slug_of(Path::new(repo)) else {
                keep(
                    rep,
                    Some(ahead),
                    "unproven: commits on no remote and its repo's slug is unknown".into(),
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
        // `unseen` counts only same-uid processes the probe could not read — other
        // uids' hardened daemons never land in it, as the orphan `judge` ignores.
        if !cx.wtl.contains_key(repo) {
            let v = herdr_call(
                &self.cfg.herdr_socket,
                "worktree.list",
                json!({ "cwd": repo }),
            )
            .await
            .ok()
            .and_then(|w| w["worktrees"].as_array().cloned())
            .unwrap_or_default();
            cx.wtl.insert(repo.to_string(), v);
        }
        // The label an owner's spawn wrote on this worktree at `worktree.create`.
        let wants: HashSet<String> = cx
            .state
            .spawns
            .values()
            .filter(|s| {
                claim.os.contains(&s.request.agent)
                    && (s
                        .request
                        .worktree
                        .as_deref()
                        .is_some_and(|w| scan::real(w) == t)
                        || s.result()
                            .and_then(|r| r.worktree.as_deref())
                            .is_some_and(|w| scan::real(w) == t))
            })
            .map(|s| crate::spawn::label_of(&s.request))
            .collect();
        let owned_ws = cx.wtl[repo]
            .iter()
            .find(|w| w["path"].as_str().is_some_and(|p| scan::real(p) == t))
            .filter(|w| w["label"].as_str().is_some_and(|l| wants.contains(l)))
            .and_then(|w| w["open_workspace_id"].as_str());
        let shorts: HashSet<&str> = claim.os.iter().map(|o| crate::spawn::short(o)).collect();
        // An idle shell counts only in a pane tied to a dead owner — the pane-name
        // memory, or the worktree's label on the workspace it sits in. A shell in any
        // other pane is a stranger's: the tree stays.
        let tied: HashMap<u32, &str> = cx
            .shells
            .iter()
            .filter(|(_, p)| {
                cx.names
                    .get(&p.pane)
                    .is_some_and(|n| shorts.contains(n.as_str()))
                    || owned_ws.is_some_and(|ws| !p.workspace.is_empty() && ws == p.workspace)
            })
            .map(|(pid, p)| (*pid, p.pane.as_str()))
            .collect();
        let shell_panes: BTreeSet<u32> = tied.keys().copied().collect();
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
        let slug = crate::spawn::slug_of(Path::new(repo));
        let merged = |sha: &str| {
            slug.as_deref()
                .is_some_and(|r| crate::retire::merged_head(r, sha))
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
            merged: &merged,
            reviewer,
            transcripts: &transcripts,
            protect: Some(crate::retire::protect_for(cx.state, &self.cfg.host, None)),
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
        let panes: Vec<String> = probe
            .holders
            .iter()
            .filter_map(|p| tied.get(p).map(|s| s.to_string()))
            .collect();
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
        let outcome = crate::retire::guarded_panes(
            &plan,
            t,
            Some(crate::retire::Decide::Stash),
            crate::retire::WAIT,
            &panes,
            &self.cfg.herdr_socket,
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
    async fn claim_tree(
        &self,
        t: &str,
        attempt: DateTime<Utc>,
        marked: Option<&str>,
        os: &[String],
        after: Duration,
    ) -> Result<LiveRetire<'_>, &'static str> {
        let key = crate::state::worktree_key(&self.cfg.host, t);
        let live = LiveRetire::new(&self.retiring_live, key.clone(), attempt);
        let wrote = self
            .publish(self.presence(Known::WorktreeRetiring(WorktreeRetiring {
                host: self.cfg.host.clone(),
                path: t.to_string(),
                by: self.cfg.host.clone(),
                at: attempt,
                agent: marked.map(str::to_string),
            })))
            .await;
        let mine = |s: &State| {
            s.retiring
                .get(&key)
                .is_some_and(|r| r.by == self.cfg.host && r.at == attempt)
        };
        let view = |what: &str| {
            self.view()
                .inspect_err(|e| eprintln!("agent-fleet host: retire of {t}: {what}: {e:#}"))
        };
        if !(wrote && view("its claim is unread").is_ok_and(|v| mine(&v.state))) {
            // An end names its attempt: one that is not current changes nothing.
            if wrote {
                self.end_retire(t, attempt, false).await;
            }
            return Err("its retire claim was not taken");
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
    async fn end_retire(&self, t: &str, at: DateTime<Utc>, done: bool) {
        for _ in 0..3 {
            let sent = self
                .publish(
                    self.presence(Known::WorktreeRetireEnded(WorktreeRetireEnded {
                        host: self.cfg.host.clone(),
                        path: t.to_string(),
                        done,
                        at,
                    })),
                )
                .await;
            if sent {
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
    /// (`retire_tree`): a tied idle pane shell is no holder, its commits must sit on a remote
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

    /// herdr's current list, reconciled against what the hub believes about this session: agents
    /// it has but herdr does not are marked down. Returns the panes to watch.
    async fn inventory(self: &Arc<Self>) -> Result<Vec<(String, u64)>> {
        // One sequence for every row of this list. A detection applied after it has a newer one,
        // so this older answer cannot take it down (#535).
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let asked = Instant::now();
        // The hub's view, not the replica's: at start the replica may not have synced yet. Read
        // before the list so no session it names can be newer than the panes it is paired with.
        let hub = self.client.state().await.ok();
        let list = herdr_call(&self.cfg.herdr_socket, "agent.list", json!({})).await?;
        let entries: Vec<&Value> = list["agents"].as_array().into_iter().flatten().collect();
        // A pane at its shell holds no agent (#402): it is not up, only maybe reported below.
        let running: HashSet<&str> = entries
            .iter()
            .filter(|a| !a["agent"].is_null())
            .filter_map(|a| a["pane_id"].as_str())
            .collect();
        let known = match &hub {
            Some(s) => s.clone(),
            None => self.view()?.state.clone(),
        };
        // Panes herdr lists with no program in them: what ran there ended.
        let shells: HashSet<&str> = entries
            .iter()
            .filter(|a| a["agent"].is_null())
            .filter_map(|a| a["pane_id"].as_str())
            .collect();

        // The whole reconciliation is one ordered report: absence, detections, downs and shell
        // reports are decided against one pane state, with no watcher or adoption in between.
        let mut write = self.panes.write().await;
        let mut gone: Vec<(String, Local)> = Vec::new();
        for pane in write.ids() {
            if running.contains(pane.as_str()) {
                continue;
            }
            let ran = write.running(&pane);
            let listed = entries.iter().any(|a| a["pane_id"] == pane.as_str());
            if write.apply(
                &pane,
                PaneMove::Unlisted {
                    listed,
                    seen: report,
                },
            ) && let Some(l) = ran
            {
                gone.push((pane, l));
            }
        }

        let mut watch = Vec::new();
        for a in entries.iter().filter(|a| !a["agent"].is_null()) {
            let pane = a["pane_id"].as_str().unwrap_or_default().to_string();
            let epoch = self
                .agent_listed_ordered(&pane, a, hub.as_ref(), asked, report, &mut write)
                .await;
            watch.push((pane, epoch));
        }
        let live: HashSet<String> = write.agents().into_iter().map(|(_, l)| l.agent).collect();
        let prefix = self.agent_id("");
        let at_shell = gone
            .iter()
            .map(|(p, l)| (p.as_str(), &l.agent))
            .chain(
                known
                    .agents
                    .iter()
                    .filter_map(|(id, a)| Some((a.pane.as_deref()?, id))),
            )
            .filter(|(p, a)| shells.contains(p) && a.starts_with(&prefix) && !live.contains(*a))
            .map(|(_, a)| a.clone())
            .collect::<BTreeSet<String>>();
        for agent in &at_shell {
            self.ended(agent);
        }
        // The down of a pane that was removed carries the session that pane held. A hub-known
        // agent with no such pane carries only the hub's own session when that session is not a
        // newer replacement already up elsewhere (#531 round 3).
        let mut down: BTreeMap<String, Option<String>> = BTreeMap::new();
        for (_, l) in &gone {
            if live.contains(&l.agent) {
                self.hand_over_ordered(l, report, &mut write);
            } else if l.agent.starts_with(&prefix) {
                let held = self.session_of(&l.agent).as_ref() == Some(&l.session);
                let session = down.entry(l.agent.clone()).or_default();
                if held || session.is_none() {
                    *session = Some(l.session.clone());
                }
            }
        }
        for (id, a) in &known.agents {
            if id.starts_with(&prefix) && !live.contains(id) {
                down.entry(id.clone())
                    .or_insert_with(|| (!a.session.is_empty()).then(|| a.session.clone()));
            }
        }
        for (agent, session) in down {
            // A shell where the program was proves it ended; a listing gap proves nothing.
            if at_shell.contains(&agent) {
                self.publish_cleared(&agent).await;
            }
            self.publish(self.presence(Known::AgentDown(AgentDown {
                session,
                agent,
                reason: Some("gone from herdr".into()),
            })))
            .await;
        }
        // After every pane is up: a domain lead listed after the pane hears it too.
        let was_up: HashSet<String> = known.agents.keys().cloned().collect();
        for a in entries.iter().filter(|a| a["agent"].is_null()) {
            let pane = a["pane_id"].as_str().unwrap_or_default();
            self.at_shell_ordered(pane, a, &was_up, report, &mut write)
                .await;
        }
        Ok(watch)
    }

    /// One status watcher per agent generation (herdr scopes `pane.agent_status_changed` to a
    /// pane). It re-subscribes with backoff whenever herdr drops it, and stops once the pane
    /// closes or holds a newer agent.
    fn watch_pane(self: &Arc<Self>, pane: String, epoch: u64) {
        let host = self.clone();
        tokio::spawn(async move {
            let mut wait = Duration::from_secs(1);
            while host.current(&pane, epoch) {
                match host.watch(&pane, epoch).await {
                    Ok(()) => return,
                    Err(why) => {
                        bump(&host.n.herdr_errors);
                        eprintln!("agent-fleet host: watch {pane}: {why:#}; again in {wait:?}");
                        tokio::time::sleep(wait).await;
                        wait = backoff(wait);
                    }
                }
            }
        });
    }

    /// `Ok` when the watch is over for good (agent gone, or superseded); `Err` when it was lost.
    async fn watch(self: &Arc<Self>, pane: &str, epoch: u64) -> Result<()> {
        let sub = json!([{ "type": "pane.agent_status_changed", "pane_id": pane }]);
        let mut sub = herdr_subscribe(&self.cfg.herdr_socket, sub).await?;
        // Catch up on whatever changed before the subscription existed.
        let info = herdr_call(
            &self.cfg.herdr_socket,
            "agent.get",
            json!({ "target": pane }),
        )
        .await?;
        if running_agent(&info).is_none() {
            self.agent_down_of(pane, Some(epoch), "agent left the pane")
                .await;
            return Ok(());
        }
        self.observe(pane, epoch, agent_state(&info["agent"]["agent_status"]))
            .await;
        while let Some(line) = sub.lines.next_line().await? {
            if !self.current(pane, epoch) {
                return Ok(());
            }
            let Ok(ev) = serde_json::from_str::<Value>(&line) else {
                eprintln!("agent-fleet host: unreadable herdr event: {line}");
                continue;
            };
            if ev["event"] != "pane.agent_status_changed" {
                continue;
            }
            if ev["data"]["agent"].is_null() {
                self.agent_down_of(pane, Some(epoch), "agent left the pane")
                    .await;
                return Ok(());
            }
            self.observe(pane, epoch, agent_state(&ev["data"]["agent_status"]))
                .await;
        }
        bail!("herdr ended the subscription")
    }

    /// Publishes a state change, then records it: a waiter that sees the record can rely on the
    /// event being in the log.
    async fn observe(&self, pane: &str, epoch: u64, state: AgentState) {
        self.observe_from(pane, epoch, None, state).await;
    }

    /// `observe`; a screen verdict names the `was` it was reached from and is dropped when the
    /// pane has moved on while the screen was read.
    async fn observe_from(
        &self,
        pane: &str,
        epoch: u64,
        was: Option<AgentState>,
        state: AgentState,
    ) {
        let report = self.next_report.fetch_add(1, Ordering::Relaxed);
        let mut write = self.panes.write().await;
        let Some(l) = write.running(pane) else { return };
        if l.epoch != epoch || l.state == state || was.is_some_and(|w| w != l.state) {
            return;
        }
        let logged = self
            .publish(self.presence(Known::AgentState(AgentStateChanged {
                session: Some(l.session.clone()),
                agent: l.agent.clone(),
                state,
            })))
            .await;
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
        self.seen.notify_waiters();
        self.wake.notify_one();
    }

    /// Presence is push. If herdr goes away, restarts or speaks another protocol, presence
    /// retries with backoff; replica sync and delivery keep running meanwhile.
    async fn presence_loop(self: Arc<Self>) {
        let mut wait = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            if let Err(err) = self.presence_once().await {
                bump(&self.n.herdr_errors);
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
        let pong = herdr_call(&self.cfg.herdr_socket, "ping", json!({})).await?;
        if pong["protocol"].as_u64() != Some(HERDR_PROTOCOL) {
            bail!(
                "herdr speaks protocol {} but this agent-fleet build knows {HERDR_PROTOCOL}; presence is off",
                pong["protocol"]
            );
        }
        let subs = json!([
            { "type": "pane.agent_detected" }, { "type": "pane.closed" },
            { "type": "pane.exited" }, { "type": "workspace.closed" }
        ]);
        let mut sub = herdr_subscribe(&self.cfg.herdr_socket, subs).await?;
        for (pane, epoch) in self.inventory().await? {
            self.watch_pane(pane, epoch);
        }
        // One bad line or one failed lookup is logged and skipped.
        while let Some(line) = sub.lines.next_line().await? {
            let Ok(ev) = serde_json::from_str::<Value>(&line) else {
                eprintln!("agent-fleet host: unreadable herdr event: {line}");
                continue;
            };
            let data = &ev["data"];
            let pane = data["pane_id"].as_str().unwrap_or_default().to_string();
            match ev["event"].as_str().unwrap_or_default() {
                "pane_agent_detected" => {
                    let target = json!({ "target": pane });
                    match herdr_call(&self.cfg.herdr_socket, "agent.get", target).await {
                        // Gone again before the read: nothing to bring up.
                        Ok(info) if running_agent(&info).is_none() => {}
                        Ok(info) => {
                            let epoch = self.agent_up(&pane, &info["agent"]).await;
                            self.watch_pane(pane, epoch);
                        }
                        Err(err) => {
                            bump(&self.n.herdr_errors);
                            eprintln!("agent-fleet host: agent in {pane}: {err}");
                        }
                    }
                }
                "pane_closed" | "pane_exited" => self.agent_down(&pane, "pane closed").await,
                "workspace_closed" => {
                    let ws = format!("{}:", data["workspace_id"].as_str().unwrap_or("?"));
                    let panes: Vec<String> = self
                        .panes
                        .read()
                        .ids()
                        .filter(|p| p.starts_with(&ws))
                        .cloned()
                        .collect();
                    for p in panes {
                        self.agent_down(&p, "workspace closed").await;
                    }
                }
                _ => {}
            }
        }
        bail!("herdr ended the event subscription")
    }

    async fn health_loop(self: Arc<Self>) {
        // First report once the inventory has had a moment, then every minute.
        let start = tokio::time::Instant::now() + Duration::from_secs(5);
        let every = Duration::from_secs(crate::stats::HEALTH_EVERY_S as u64);
        let mut tick = tokio::time::interval_at(start, every);
        let worktree_volume = crate::scan::herdr_worktrees()
            .and_then(|p| p.ancestors().find(|a| a.exists()).map(Path::to_path_buf))
            .unwrap_or_else(|| self.cfg.data_dir.clone());
        let mut disk: Option<(u64, u64, DateTime<Utc>)> = None;
        let breakdown = Arc::new(Mutex::new(None::<(DateTime<Utc>, Vec<DiskEntry>)>));
        let breakdown_running = Arc::new(AtomicBool::new(false));
        let sizes = Arc::new(Mutex::new(Sizes::new()));
        let mut breakdown_sampled: Option<Instant> = None;
        loop {
            tick.tick().await;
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
                        bump(&self.n.herdr_errors);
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
    /// (`rotate::due`): its claude context snapshot reached the machine fleet.toml's
    /// `[coordinator] rotate_at_tokens`, or it was compacted 3 times this incarnation and its turn
    /// is over (#458). Never while a rotation is in flight.
    async fn rotate_once(&self, cfg_warned: &mut bool) {
        let Some(dir) = self.cfg.config_dir.as_deref() else {
            return;
        };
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
        let mut local = match crate::rotate::read_rotation(dir).await {
            Ok(local) => local,
            Err(err) => {
                eprintln!("agent-fleet host: read the coordinator rotation: {err:#}");
                return;
            }
        };
        self.republish_unheard_failure(&local).await;
        if let crate::rotate::Rotation::Rotating {
            attempt,
            pid,
            pid_started,
            started,
            pane,
            session,
            step,
            ..
        } = &local
        {
            if let Ok(view) = self.view()
                && let Some(current) = self.local_coordinator_session(&view)
                && crate::rotate::is_replacement_incarnation(&local, &current)
            {
                let event = crate::rotate::RotationEvent::NewIncarnation { session: current };
                match crate::rotate::update_rotation(dir, &event).await {
                    Ok(_) => crate::rotate::mark_handover_used(dir),
                    Err(err) => {
                        eprintln!("agent-fleet host: record the rotated coordinator: {err:#}")
                    }
                }
                return;
            }
            if crate::rotate::rotation_holder_alive(*pid, *pid_started, *started) {
                return;
            }
            // `OldGone` is durable before the replacement may start. Once it is recorded, an
            // agent in that pane is the replacement even when its `agent.up` has not folded yet.
            if matches!(
                step,
                crate::rotate::Step::OldGone | crate::rotate::Step::Starting { .. }
            ) && matches!(
                crate::rotate::holds_agent(&self.cfg.herdr_socket, pane).await,
                Ok(true)
            ) {
                let event = crate::rotate::RotationEvent::Finish {
                    attempt: *attempt,
                    session: session.clone(),
                    new_session: None,
                };
                match crate::rotate::update_rotation(dir, &event).await {
                    Ok(_) => crate::rotate::mark_handover_used(dir),
                    Err(err) => eprintln!(
                        "agent-fleet host: record the finished coordinator rotation: {err:#}"
                    ),
                }
                return;
            }
            let at_shell = crate::rotate::pane_at_shell(&self.cfg.herdr_socket, pane).await;
            // Past the old session's exit with the pane unreadable, the dead child's work
            // may already be the new session starting in it: the NewIncarnation observation
            // completes the rotation, and a failure declared now would punish a success.
            // That wait is bounded by the file's last step write; after it, a pane that
            // never proved itself the coordinator is a dead rotation, not a silent wedge.
            let last_step = std::fs::metadata(crate::rotate::rotation_path(dir))
                .and_then(|m| m.modified())
                .ok();
            let grace_over = last_step.is_some_and(|at| {
                at.elapsed().unwrap_or_default() > crate::rotate::INCARNATION_GRACE
            });
            if matches!(
                step,
                crate::rotate::Step::OldGone | crate::rotate::Step::Starting { .. }
            ) && !at_shell
                && !grace_over
            {
                let mut logged = self.rotation_wait_logged.lock().unwrap();
                if *logged != Some(*attempt) {
                    eprintln!(
                        "agent-fleet host: coordinator rotation attempt {attempt} waits for its new incarnation: finish process {pid} is gone and {pane} cannot be read"
                    );
                    *logged = Some(*attempt);
                }
                return;
            }
            match crate::rotate::recover_dead_rotation(dir, at_shell).await {
                Ok(Some(recovered)) => {
                    let reason = recovered.reason.clone();
                    eprintln!("agent-fleet host: coordinator rotation recovery: {reason}");
                    // Files written before the attempt carried its agent id fall back to the
                    // current holder; new files never misattribute a role that moved meanwhile.
                    let agent = match recovered.agent.as_str() {
                        "" => self
                            .view()
                            .ok()
                            .and_then(|v| v.state.root_coordinator_holder().map(str::to_string)),
                        _ => Some(recovered.agent.clone()),
                    };
                    if let Some(agent) = agent {
                        let fact = self.presence(Known::RotateFailed(crate::event::RotateFailed {
                            agent: agent.clone(),
                            reason: reason.clone(),
                            session: Some(recovered.session.clone()),
                            attempt: Some(recovered.attempt),
                            at_shell: Some(recovered.at_shell),
                        }));
                        if !self.publish(fact).await {
                            eprintln!("agent-fleet host: write rotate.failed failed");
                        }
                        let how = if recovered.at_shell {
                            format!(
                                "start it with: agent-fleet coordinator claude --pane {}",
                                recovered.pane
                            )
                        } else {
                            "inspect the rotation and start it again".into()
                        };
                        let text = format!(
                            "coordinator rotation of {agent} attempt {} failed: {reason}; {how}",
                            recovered.attempt
                        );
                        let leads = self
                            .view()
                            .map(|v| {
                                crate::rotate::failure_recipients(&v.state, recovered.at_shell)
                            })
                            .unwrap_or_else(|_| vec![COORDINATOR.into()]);
                        for to in leads {
                            if !self
                                .tell_ref(to, "BLOCKED", "coordinator-rotate", text.clone())
                                .await
                            {
                                eprintln!("agent-fleet host: the rotation failure was not told");
                            }
                        }
                    } else {
                        eprintln!(
                            "agent-fleet host: coordinator rotation attempt {} failed, but no agent is known to report it as: {reason}",
                            recovered.attempt
                        );
                    }
                    return;
                }
                Ok(None) => return,
                Err(err) => {
                    eprintln!("agent-fleet host: recover the coordinator rotation: {err:#}");
                    return;
                }
            }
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
                Ok(new) => local = new,
                Err(err) => {
                    eprintln!("agent-fleet host: reset the stale coordinator rotation: {err:#}");
                    return;
                }
            }
        }
        let Ok(view) = self.view() else { return };
        let Some(due) = crate::rotate::due(
            &view.state,
            &self.cfg.host,
            &self.cfg.data_dir,
            &local,
            threshold,
            Utc::now(),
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

    /// The `since` a scan proof keeps on republish: only the same process attempt's first
    /// proof. A reused pid's proof starts its own evidence window.
    fn orphan_since(
        known: Option<&crate::state::Orphan>,
        started: Option<chrono::DateTime<chrono::Utc>>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> chrono::DateTime<chrono::Utc> {
        known
            .filter(|o| Some(o.started) == started)
            .map_or(now, |o| o.since)
    }

    async fn scan_once(
        self: &Arc<Self>,
        prev: &mut HashMap<String, (u64, Instant)>,
        hogwatch: &mut crate::hog::Watch,
        clones: &mut CloneScan,
        sweeps: &mut Sweeps,
    ) -> Result<()> {
        // The pane records before the list answers: a replacement meanwhile gets none of a
        // sample taken across it.
        let panes: HashMap<String, Local> = self
            .panes
            .read()
            .agents()
            .map(|(p, l)| (p.clone(), l.clone()))
            .collect();
        let list = herdr_call(&self.cfg.herdr_socket, "agent.list", json!({})).await?;
        // Two snapshots a second apart, so CPU is known from the first scan on. Both reads run
        // off the runtime (a /proc walk or lsof blocks); the second needs cwds — `table` fills
        // them from lsof where `ps` has none (macOS) — or the proofs below see nothing.
        let (before, t0) = (
            tokio::task::spawn_blocking(scan::Procs::read)
                .await
                .unwrap_or_default(),
            Instant::now(),
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        // A process started after the table read begins may be missing from it: no clear
        // below may judge it gone, and legacy proof cannot name it the scan's process.
        let read_at = Utc::now();
        let procs = scan::table_wait().await.unwrap_or_else(scan::Procs::read);
        if !scan::clear_safe(&procs) {
            anyhow::bail!(
                "process table empty or without working directories: no scan fact is safe to clear"
            );
        }
        let gap = t0.elapsed().as_millis() as u64;
        let mut repos: BTreeSet<String> = self.cfg.repos.iter().cloned().collect();
        match self.cfg.checkouts_now() {
            Ok(c) => repos.extend(c.values().map(|d| d.to_string_lossy().into_owned())),
            Err(e) => eprintln!("agent-fleet host: connected repos: {e:#}"),
        }
        let mut agent_pids: HashSet<u32> = HashSet::new();
        let mut sampled = HashSet::new();
        // Each agent's process cwds' git toplevels, for the extra-tree attribution (#424).
        let mut tops: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for a in list["agents"].as_array().into_iter().flatten() {
            let pane = a["pane_id"].as_str().unwrap_or_default();
            let cwd = a["foreground_cwd"]
                .as_str()
                .or(a["cwd"].as_str())
                .map(str::to_string);
            let target = json!({ "pane_id": pane });
            let info = match herdr_call(&self.cfg.herdr_socket, "pane.process_info", target).await {
                Ok(info) => info,
                Err(err) => {
                    bump(&self.n.herdr_errors);
                    eprintln!("agent-fleet host: processes of {pane}: {err:#}");
                    continue;
                }
            };
            let Some(shell) = info["process_info"]["shell_pid"].as_u64() else {
                continue;
            };
            let tree = procs.tree(shell as u32);
            // Every pane herdr reports is managed, whether or not the fleet knows its agent yet.
            agent_pids.extend(&tree);
            let Some(local) = panes.get(pane) else {
                continue;
            };
            if !self.panes.read().running(pane).is_some_and(|l| {
                l.epoch == local.epoch && l.agent == local.agent && l.session == local.session
            }) {
                continue;
            }
            let agent = local.agent.clone();
            for dir in tree
                .iter()
                .filter_map(|p| procs.0.get(p))
                .filter(|p| !p.deleted)
                .filter_map(|p| p.cwd.clone())
                .collect::<BTreeSet<_>>()
            {
                if let Some(t) = crate::sweep::toplevel(&dir).await {
                    tops.entry(agent.clone()).or_default().insert(t);
                }
            }
            if let Some(repo) = match &cwd {
                Some(c) => scan::repo_of(c).await,
                None => None,
            } {
                repos.insert(repo);
            }
            if tree.is_empty() {
                // No process tree: where the agent works still places it in a worktree.
                if cwd.is_some() {
                    self.publish(self.presence(Known::AgentUsage(AgentUsage {
                        agent,
                        rss_kb: None,
                        cpu_pct: None,
                        procs: None,
                        cwd,
                        session: Some(local.session.clone()),
                    })))
                    .await;
                }
                continue;
            }
            let (rss_kb, cpu_ms) = procs.sum(&tree);
            let now = Instant::now();
            // CPU over the whole interval since the last scan when there was one.
            let cpu_pct = match prev.insert(agent.clone(), (cpu_ms, now)) {
                Some((was, at)) => {
                    (cpu_ms.saturating_sub(was) * 100
                        / now.duration_since(at).as_millis().max(1) as u64)
                        as u32
                }
                None => procs.cpu_pct(&before, &tree, gap),
            };
            sampled.insert(agent.clone());
            self.publish(self.presence(Known::AgentUsage(AgentUsage {
                agent,
                rss_kb: Some(rss_kb),
                cpu_pct: Some(cpu_pct),
                procs: Some(tree.len() as u32),
                cwd,
                session: Some(local.session.clone()),
            })))
            .await;
        }
        prev.retain(|a, _| sampled.contains(a));
        // Hogs are judged by ownership, never command names: every descendant of a herdr pane
        // shell is an agent's work; a merge/build gate is the tree of the lock holder. An
        // `agent-fleet` process itself holds the merge gate lock, so its tree is owned too.
        let lock_holders: Vec<u32> = self
            .cfg
            .locks
            .iter()
            .filter_map(|(_, dir)| scan::read_lock(dir).holder)
            .map(|h| h.pid)
            .collect();
        let mut hog_owned = crate::hog::owned_pids(&procs, &agent_pids, &lock_holders);
        let view = self.scan_view().await?;
        let state = &view.state;
        let known = &state.worktrees;
        let mine = |w: &&crate::state::Worktree| w.state.host == self.cfg.host;
        repos.extend(known.values().filter(mine).map(|w| w.state.repo.clone()));
        // A gate run here over ssh leaves an agent-named linked tree of a second clone under
        // /tmp or the cache root: its clone joins, so doctor and a retire's sweep see the tree.
        repos.extend(clones.get(state, &agent_tree_roots()).await.iter().cloned());
        let repo_list: Vec<String> = repos.iter().cloned().collect();
        let mut all = Vec::new();
        // Every linked worktree of a scanned repo, for the name-claiming attribution (#442).
        let mut named: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut unanswered: HashSet<String> = HashSet::new();
        let herdr = scan::herdr_worktrees();
        for repo in repos {
            let found = scan::worktrees(&self.cfg.host, &repo, herdr.as_deref()).await;
            let ours = known
                .values()
                .filter(mine)
                .filter(|k| k.state.repo == repo)
                .map(|k| k.state.path.as_str());
            let listed: Option<Vec<&str>> = found
                .as_ref()
                .map(|f| f.iter().map(|w| w.path.as_str()).collect());
            for path in scan::gone_trees(ours, listed.as_deref()) {
                self.publish(self.presence(Known::WorktreeGone(WorktreeGone {
                    host: self.cfg.host.clone(),
                    path,
                })))
                .await;
            }
            let Some(found) = found else {
                // A repo that did not answer cannot prove its other trees gone: `gone` below
                // must not count them (a transient git error is not `rm -rf`).
                unanswered.insert(repo);
                continue;
            };
            for w in &found {
                let key = crate::state::worktree_key(&w.host, &w.path);
                if known.get(&key).map(|k| &k.state) != Some(w) {
                    self.publish(self.presence(Known::WorktreeState(w.clone())))
                        .await;
                }
            }
            all.extend(found.iter().map(worktree_ground));
            for w in &found {
                let (p, linked) = worktree_ground(w);
                if linked {
                    named.insert(p, w.branch.clone());
                }
            }
        }
        let mut groups = scan::by_worktree(&procs, &agent_pids, &all, |d| {
            Path::new(d).try_exists().ok()
        });
        // Agent programs outside every herdr pane tree: every agent runs in herdr. Managed =
        // any ancestor is `herdr`; the host's own tree (its `devin auth status` refresh) is
        // out, and so is a program's own infrastructure — an `app-server`/`daemon`
        // subcommand process and everything under it.
        let own: HashSet<u32> = procs.tree(std::process::id()).into_iter().collect();
        let infra: HashSet<u32> = procs
            .0
            .iter()
            .filter(|(_, p)| crate::kill::AGENTS.contains(&p.name.as_str()))
            .filter(|&(&pid, _)| crate::scan::daemonish(pid))
            .map(|(&pid, _)| pid)
            .collect();
        let mut seen = HashSet::new();
        for (&pid, p) in &procs.0 {
            if !crate::kill::AGENTS.contains(&p.name.as_str())
                || own.contains(&pid)
                || procs.under(pid, "herdr")
                || procs.under_any(pid, &infra)
            {
                continue;
            }
            seen.insert(pid);
            let key = format!("{}:{pid}", self.cfg.host);
            let known = state.unmanaged.get(&key);
            if known.is_none_or(|u| u.program != p.name || u.cwd != p.cwd) {
                self.publish(self.presence(Known::AgentUnmanaged(AgentUnmanaged {
                    host: self.cfg.host.clone(),
                    pid,
                    program: Some(p.name.clone()),
                    cwd: p.cwd.clone(),
                    since: Some(chrono::Utc::now()),
                })))
                .await;
            }
        }
        for u in state.unmanaged.values() {
            if u.host == self.cfg.host && !seen.contains(&u.pid) {
                self.publish(self.presence(Known::AgentUnmanaged(AgentUnmanaged {
                    host: self.cfg.host.clone(),
                    pid: u.pid,
                    program: None,
                    cwd: None,
                    since: None,
                })))
                .await;
            }
        }
        // A linked tree under herdr's worktree directory is orphan ground even when its
        // repository is not served any more. It joins only here, after `worktree.procs`:
        // an orphan proof must not make an unserved tree a reported worktree.
        if let Some(root) = &herdr {
            for path in scan::linked_worktrees_under(root) {
                if !all.iter().any(|(p, _)| *p == path) {
                    all.push((path, true));
                }
            }
        }
        // Orphans only this host can prove: a reparented device/test tool whose group
        // leader is dead (or, the older proof, whose device is gone), a lock's recorded
        // holder alive under init after its owner died, and every member of the dead
        // owner's group. A dead leader needs no device list, so a toolchain that cannot
        // answer narrows the proofs, never blocks them.
        // Device tools are the `ios` preset's: with it off, nothing is one.
        let mut proved: HashMap<u32, String> = HashMap::new();
        if self.cfg.ios() {
            let live = if procs.0.values().any(scan::may_be_stray) {
                live_devices().await
            } else {
                None
            };
            for &pid in procs.0.keys() {
                if let Some(why) = scan::stray(&procs, pid, live.as_ref(), chrono::Utc::now()) {
                    proved.insert(pid, why.to_string());
                }
            }
        }
        for (name, dir) in &self.cfg.locks {
            for pid in scan::lock_orphan(dir, &procs) {
                proved
                    .entry(pid)
                    .or_insert_with(|| format!("{name} lock owner dead"));
            }
        }
        // A worktree its agent retired, or that is gone from disk, can no longer stop what it
        // left: a reparented (or leader-dead) process rooted there, idle or ORPHAN_MIN old, is
        // an orphan the coordinator can kill. Below, the same proof in a linked worktree no
        // live agent holds is killable too; a main checkout and a live agent's tree never
        // prove one.
        let assigned: Vec<String> = state
            .assigned_worktrees(&self.cfg.host)
            .into_iter()
            .filter_map(|(_, t)| t)
            .map(|t| crate::scan::real(&t))
            .collect();
        let up: HashSet<String> = state.agents.keys().cloned().collect();
        let now = Utc::now();
        let (owners, mut claimed) =
            spawn_claims(state, &self.cfg.host, &up, &all, now, &scan::marked_agent);
        let recorded: Vec<(String, String)> = known
            .values()
            .filter(mine)
            .map(|k| &k.state)
            .filter(|w| w.path != w.repo)
            .map(|w| (crate::scan::real(&w.path), w.repo.clone()))
            .collect();
        let on_disk: HashSet<String> = all.iter().map(|(p, _)| p.clone()).collect();
        let herdr_root = herdr
            .as_ref()
            .map(|root| crate::scan::real(&root.to_string_lossy()));
        // A scratch tree a live agent here made itself (`<name>-check`) is its own (#317).
        if let Some(root) = &herdr_root {
            let names: Vec<&str> = state
                .agents
                .iter()
                .filter(|(_, a)| a.host == self.cfg.host)
                .map(|(id, _)| short(id))
                .collect();
            claimed.extend(named_claims(
                &all,
                root,
                &names,
                &owners,
                &scan::fleet_marked,
            ));
            claimed.extend(up_named_claims(
                &all,
                root,
                state,
                &owners,
                &scan::fleet_marked,
            ));
        }
        let trees = ground_trees(state, &self.cfg.host, &all, now);
        let (retired, gone, live, unheld) = {
            let ground = Ground {
                trees: &trees,
                now,
                all: &all,
                assigned: &assigned,
                owners: &owners,
                claimed: &claimed,
                up: &up,
                recorded: &recorded,
                on_disk: &on_disk,
                unanswered: &unanswered,
                marked: &crate::scan::fleet_marked,
            };
            let (retired, gone, live) = dead_worktrees(&ground);
            (
                retired,
                gone,
                live,
                unheld_worktrees(&ground, herdr_root.as_deref()),
            )
        };
        let in_deleted: HashSet<u32> = groups
            .values()
            .filter(|g| g.orphaned)
            .flat_map(|g| g.pids.iter().copied())
            .collect();
        let mut exclude = agent_pids.clone();
        exclude.extend(&own);
        // Attribution (#449): the env markers a detached process inherited, a `run --detach`
        // group record, or a cwd inside the agent's own linked tree still name its owner.
        // While the owner is up that vetoes every orphan proof below; once it is gone the
        // attribution is itself the proof. Only linked trees attribute by cwd — a shared
        // main checkout is nobody's, so an in-place agent's unattributed leftovers stay
        // "unattributed, kept", never orphans.
        let mut attrib_trees: Vec<(String, String)> = Vec::new();
        // The trees a live agent holds: their `worktree.procs` records keep their counts,
        // while a forgotten or orphaned tree's published pids drop anything a live owner
        // still claims — `doctor::killable` offers a forgotten tree's record too (#449).
        let mut held: HashSet<String> = HashSet::new();
        {
            let mut add = |path: &str, agent: &str| {
                if up.contains(agent) {
                    held.insert(path.to_string());
                }
                if !attrib_trees.iter().any(|(p, _)| p == path) {
                    attrib_trees.push((path.to_string(), agent.to_string()));
                }
            };
            for (path, agents) in &owners {
                // A spawn's worktree names the shared main checkout for an in-place agent:
                // only linked trees attribute by cwd (#449).
                if !all.iter().any(|(p, l)| *l && crate::scan::inside(path, p)) {
                    continue;
                }
                for a in agents {
                    add(path, a);
                }
            }
            for (agent, t) in state.assigned_worktrees(&self.cfg.host) {
                if let Some(t) = t {
                    let t = crate::scan::real(&t);
                    if all.iter().any(|(p, l)| *l && crate::scan::inside(&t, p)) {
                        add(&t, &agent);
                    }
                }
            }
            // A scratch tree a live agent here named for itself is its own too (#317).
            let names: Vec<(&str, &str)> = state
                .agents
                .iter()
                .filter(|(_, a)| a.host == self.cfg.host)
                .map(|(id, _)| (short(id), id.as_str()))
                .collect();
            for (path, linked) in &all {
                if !linked {
                    continue;
                }
                if let Some(a) = scan::marked_agent(path) {
                    add(path, &a);
                }
                if let Some(root) = &herdr_root
                    && crate::scan::inside(path, root)
                    && path != root
                    && let Some(n) = Path::new(path)
                        .file_name()
                        .and_then(|f| f.to_str())
                        .and_then(|d| scan::owner_name(d, names.iter().map(|(s, _)| *s)))
                    && let Some((_, id)) = names.iter().find(|(s, _)| *s == n)
                {
                    add(path, id);
                }
            }
        }
        let attrib = scan::Attrib::of(state, &self.cfg.host, &procs, attrib_trees, scan::env_mark);
        // The published `worktree.procs` record is also the kill line's source — every
        // consumer (doctor's findings and `killable`, the hub's json, the tui, `kill`'s
        // `still_orphaned` proof) reads it as "the pids the fleet may act on". A pid
        // attribution still gives to a live agent — its own detached job, however it
        // leaked into a deleted worktree — is nobody's to signal (#449).
        let group_now = chrono::Utc::now();
        // A keep's cover is kill evidence too: in a deleted-worktree group, a descendant
        // inside its tree never joins the kill line merely because the keep was written
        // after the group's scan proof. An unreadable cwd cannot disprove that cover.
        for g in groups.values_mut().filter(|g| g.orphaned) {
            g.pids.retain(|pid| {
                !scan::keep_covers_for_automation(state, &procs, &self.cfg.host, *pid, group_now)
                    && !scan::keep_cover_unknown_for_automation(
                        state,
                        &procs,
                        &self.cfg.host,
                        *pid,
                        group_now,
                    )
            });
        }
        scan::drop_live_owned(&mut groups, &procs, &attrib, &up, &held);
        for (path, g) in &groups {
            let (rss_kb, _) = procs.sum(&g.pids);
            let names: BTreeSet<&str> = g
                .pids
                .iter()
                .filter_map(|p| Some(procs.0.get(p)?.name.as_str()))
                .collect();
            self.publish(self.presence(Known::WorktreeProcs(WorktreeProcs {
                host: self.cfg.host.clone(),
                path: path.clone(),
                procs: g.pids.len() as u32,
                rss_kb,
                cpu_pct: procs.cpu_pct(&before, &g.pids, gap),
                names: names.into_iter().take(8).map(str::to_string).collect(),
                pids: g.pids.iter().take(20).copied().collect(),
                orphaned: g.orphaned,
                read_at: Some(read_at),
            })))
            .await;
        }
        for p in state.worktree_procs.values() {
            if p.procs.host == self.cfg.host && !groups.contains_key(&p.procs.path) {
                self.publish(self.presence(Known::WorktreeProcs(WorktreeProcs {
                    procs: 0,
                    rss_kb: 0,
                    cpu_pct: 0,
                    names: Vec::new(),
                    pids: Vec::new(),
                    ..p.procs.clone()
                })))
                .await;
            }
        }
        // The dead-owner half of attribution: a reparented process a marker, a `run
        // --detach` group or an own-tree cwd still names a retired agent's is proved
        // like a dead worktree's — "its agent <name> gone". Runs before `descendants`
        // so the proof carries the whole subtree under the attributed root.
        for (pid, why) in scan::attributed_strays(
            &procs,
            &before,
            &attrib,
            &up,
            &exclude,
            chrono::Utc::now(),
            scan::ORPHAN_MIN,
        ) {
            proved.entry(pid).or_insert(why);
        }
        // A live agent's attributed processes — its detached jobs' — are its own work:
        // the hog scan never blames them, just as it never blames a pane's.
        hog_owned.extend(
            procs
                .0
                .keys()
                .copied()
                .filter(|&pid| attrib.owner(&procs, pid).is_some_and(|a| up.contains(&a))),
        );
        for (pid, why) in scan::worktree_orphans(
            &procs,
            &before,
            &scan::Graves {
                retired: &retired,
                gone: &gone,
                live: &live,
                in_deleted: &in_deleted,
            },
            &exclude,
            chrono::Utc::now(),
            scan::ORPHAN_MIN,
        ) {
            proved.entry(pid).or_insert_with(|| why.to_string());
        }
        // A linked worktree under herdr's root that nothing holds — no live agent assigned, no
        // spawn in flight, no up agent or lead it is named for — can no longer clean up after
        // itself. The same proof there is killable, once a stray is `UNHELD_MIN` old,
        // idle or not.
        for (pid, why) in
            scan::unheld_strays(&procs, &before, &unheld, &exclude, chrono::Utc::now())
        {
            proved.entry(pid).or_insert_with(|| why.to_string());
        }
        // The same leak inside a tree an agent still runs: reported (`LIVE_WHY`) so it is
        // visible, but `doctor::killable` skips it — a live agent's tree is its own business.
        // Only linked trees report: the shared main checkout is nobody's ground (#449).
        let linked_assigned: Vec<String> = assigned
            .iter()
            .filter(|a| {
                all.iter()
                    .any(|(p, l)| *l && (crate::scan::inside(a, p) || crate::scan::inside(p, a)))
            })
            .cloned()
            .collect();
        for (pid, why) in scan::live_strays(
            &procs,
            &before,
            &linked_assigned,
            &exclude,
            chrono::Utc::now(),
            scan::ORPHAN_MIN,
        ) {
            proved.entry(pid).or_insert_with(|| why.to_string());
        }
        scan::descendants(&procs, &mut proved);
        scan::spare_detached(&procs, &mut proved);
        scan::spare_fleet_waits(&procs, &mut proved);
        // A service manager's own process is intentional however it reparents: it
        // carries no orphan proof, and `proc.service` names its unit for the views.
        let serviced = scan::spare_services(&procs, &mut proved);
        // A zombie has exited: nothing to prove orphaned or to kill. No live start, no
        // proof: the scan cannot name the process attempt a later kill would have to match.
        proved.retain(|p, _| {
            procs
                .0
                .get(p)
                .is_some_and(|x| !x.zombie && x.started.is_some())
        });
        let now = chrono::Utc::now();
        // What a live keep covers — or may cover while its cwd is unreadable — is no orphan:
        // the kept pid, or a descendant inside its declared cwd tree that started at or
        // after it. It carries no proof, so the
        // reports skip it, no hot-group stop can prove it killable, and a stale record
        // clears below.
        proved.retain(|pid, _| {
            // A standing keep record refuses any proof of its pid; publishing one each scan
            // would only be refused again.
            state.keep(&self.cfg.host, *pid).is_none()
                && !scan::keep_covers_for_automation(state, &procs, &self.cfg.host, *pid, now)
                && !scan::keep_cover_unknown_for_automation(
                    state,
                    &procs,
                    &self.cfg.host,
                    *pid,
                    now,
                )
        });
        // A live agent's own — by env marker, `run --detach` group, or a cwd inside its
        // tree, its own or any attributed ancestor's — is never an orphan, whatever the
        // scans above proved (#449).
        scan::spare_live(&mut proved, &procs, &attrib, &up);
        let mut seen_strays = HashSet::new();
        for (&pid, why) in &proved {
            let cwd = procs.0.get(&pid).and_then(|p| p.cwd.clone());
            let started = procs.0.get(&pid).and_then(|p| p.started);
            seen_strays.insert(pid);
            let known = state.orphan(&self.cfg.host, pid);
            if known
                .is_none_or(|o| o.why != why.as_str() || o.cwd != cwd || Some(o.started) != started)
            {
                self.publish(self.presence(Known::ProcessOrphaned(ProcessOrphaned {
                    host: self.cfg.host.clone(),
                    pid,
                    cwd,
                    why: Some(why.clone()),
                    since: Some(Self::orphan_since(known, started, now)),
                    started,
                })))
                .await;
            }
        }
        for o in state.orphans() {
            if o.host == self.cfg.host && !seen_strays.contains(&o.pid) {
                self.publish(self.presence(Known::ProcessOrphaned(ProcessOrphaned {
                    host: self.cfg.host.clone(),
                    pid: o.pid,
                    cwd: None,
                    why: None,
                    since: None,
                    started: Some(o.started),
                })))
                .await;
            }
        }
        let mut seen_services = HashSet::new();
        for (&pid, unit) in &serviced {
            let started = procs.0.get(&pid).and_then(|p| p.started);
            seen_services.insert(pid);
            // A standing keep refuses a service report of its pid: it would be refused again.
            if started.is_none() || state.keep(&self.cfg.host, pid).is_some() {
                continue;
            }
            if state
                .service(&self.cfg.host, pid)
                .is_none_or(|s| s.unit != *unit || Some(s.started) != started)
            {
                self.publish(self.presence(Known::ProcessService(ProcessService {
                    host: self.cfg.host.clone(),
                    pid,
                    unit: Some(unit.clone()),
                    started,
                })))
                .await;
            }
        }
        for s in state.services() {
            if s.host == self.cfg.host && !seen_services.contains(&s.pid) {
                self.publish(self.presence(Known::ProcessService(ProcessService {
                    host: self.cfg.host.clone(),
                    pid: s.pid,
                    unit: None,
                    started: Some(s.started),
                })))
                .await;
            }
        }
        // A keep ends when its process is gone or a zombie. Another start on its pid is
        // not proof of an end: on Linux the start is boot time plus ticks, and a stepped
        // wall clock moves boot time, so the kept process itself reads another start. A
        // reused pid stays kept (fail closed) until that process exits too. A keep written
        // just after this table was read is not judged gone.
        for k in state.kepts().filter(|k| k.host == self.cfg.host) {
            let ended = procs.0.get(&k.pid).is_none_or(|p| p.zombie);
            if ended && !scan::after_read(k.started, read_at) {
                self.publish(self.presence(Known::ProcessUnkept(ProcessUnkept {
                    host: self.cfg.host.clone(),
                    pid: k.pid,
                    started: k.started,
                })))
                .await;
            }
        }
        // A `run --detach` record outlives the job it names: the leader gone — or its pid
        // reused by another process — clears it. Only this host may write the clear; the
        // group's surviving members stay attributed by the env marker they inherited.
        for d in state.detached.values() {
            if d.host != self.cfg.host {
                continue;
            }
            let alive = procs
                .0
                .get(&d.pid)
                .is_some_and(|p| p.started == Some(d.started));
            if !alive && !scan::after_read(d.started, read_at) {
                self.publish(self.presence(Known::ProcessDetached(ProcessDetached {
                    host: self.cfg.host.clone(),
                    pid: d.pid,
                    agent: d.agent.clone(),
                    cmd: None,
                    started: None,
                    sid: None,
                })))
                .await;
            }
        }
        // A detached job's session ends when no live process holds it: from then on its number
        // may be reused, so the record must not outlive it (#470).
        for (sid, agent) in scan::ended_sessions(state, &self.cfg.host, &procs, read_at) {
            self.publish(self.presence(Known::ProcessDetached(ProcessDetached {
                host: self.cfg.host.clone(),
                pid: sid,
                agent,
                cmd: None,
                started: None,
                sid: Some(sid),
            })))
            .await;
        }
        // Only now, with the orphan proofs in hand, judge hot groups. Three scans and fifteen
        // minutes make a report; automatic stopping stays narrower than the report — every
        // member must carry a proof, then the same identity-checked TERM/KILL path as a
        // worktree sweep stops exactly those processes.
        let hot = crate::hog::hot_groups(&procs, &before, gap, &hog_owned);
        let qualified = hogwatch.scan(&hot, now);
        let mut active: HashSet<u32> = HashSet::new();
        for hog in qualified {
            active.insert(hog.pgid);
            let report = ProcessHog {
                host: self.cfg.host.clone(),
                pgid: hog.pgid,
                procs: hog.pids.len() as u32,
                pids: crate::hog::report_pids(&hog.pids),
                cpu_pct: Some(hog.cpu_pct),
                chain: hog.chain.clone(),
                started: hog.started,
                since: Some(hog.since),
                stopped: None,
                stopped_at: None,
            };
            self.publish(self.presence(Known::ProcessHog(report))).await;
            // A member still named by a `proc.kept` record is never stopped: a keep
            // lapsed only by its owner going down — the owner may return — is no
            // license to kill what it covered.
            if !crate::hog::orphan_group(&hog, &proved)
                || hog.pids.iter().any(|pid| {
                    state
                        .kepts()
                        .any(|k| k.host == self.cfg.host && k.pid == *pid)
                })
            {
                continue;
            }
            let targets: Vec<scan::Leftover> = hog
                .pids
                .iter()
                .filter_map(|pid| {
                    procs.0.get(pid).map(|p| scan::Leftover {
                        pid: *pid,
                        started: p.started,
                        command: p.args.clone().unwrap_or_else(|| p.name.clone()),
                    })
                })
                .collect();
            if targets.len() != hog.pids.len() {
                continue;
            }
            let host = self.cfg.host.clone();
            let protect = |table: &scan::Procs, pid: u32| {
                let at = Utc::now();
                scan::keep_covers_for_automation(state, table, &host, pid, at)
                    || scan::keep_cover_unknown_for_automation(state, table, &host, pid, at)
            };
            match scan::stop_identified_guarded(&targets, scan::GRACE, &protect).await {
                Ok(how) => {
                    self.publish(self.presence(Known::ProcessHog(ProcessHog {
                        host: self.cfg.host.clone(),
                        pgid: hog.pgid,
                        procs: hog.pids.len() as u32,
                        pids: crate::hog::report_pids(&hog.pids),
                        cpu_pct: Some(hog.cpu_pct),
                        chain: hog.chain.clone(),
                        started: hog.started,
                        since: Some(hog.since),
                        stopped: Some(how),
                        stopped_at: Some(Utc::now()),
                    })))
                    .await;
                }
                Err(err) => eprintln!(
                    "agent-fleet host: hog group {} not stopped: {err}",
                    hog.pgid
                ),
            }
        }
        for h in state.hogs.values() {
            if h.hog.host == self.cfg.host
                && h.hog.stopped.is_none()
                && !active.contains(&h.hog.pgid)
            {
                self.publish(self.presence(Known::ProcessHog(ProcessHog {
                    host: self.cfg.host.clone(),
                    pgid: h.hog.pgid,
                    procs: 0,
                    pids: Vec::new(),
                    cpu_pct: None,
                    chain: Vec::new(),
                    started: h.hog.started,
                    since: None,
                    stopped: None,
                    stopped_at: None,
                })))
                .await;
            }
        }
        for (id, pid) in gone_blockers(state, &self.cfg.host, &procs) {
            let note = Some(format!("pid {pid} is gone"));
            self.publish(
                self.presence(Known::BlockerResolved(BlockerResolved { note }))
                    .re(id),
            )
            .await;
        }
        self.sweep_once(sweeps, &tops, &repo_list, &named, state)
            .await;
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

    /// Rings doorbells for this host's agents. `msg.delivered` is written only after this host
    /// has itself logged the agent turning `working` after the prompt; herdr accepting the prompt
    /// proves nothing. The exception is a busy claude agent, which queues the input: that ring is
    /// logged on submission.
    async fn delivery_loop(self: Arc<Self>) {
        // Where each tell's ring is (`tell::Delivery`), and the counters beside it.
        let mut rings: HashMap<String, Ring> = load_unseen(&self.cfg.data_dir);
        let mut saved = Vec::new();
        let mut digest_cfg_warned = false;
        // No mail survives from a previous run (`Mailed` is not persisted): a doorbell a previous run left would never be taken back, and
        // could reach the pane's next agent or one already read. Pending tells are posted anew.
        let root = self.paths().mail_root();
        if let Err(err) = std::fs::remove_dir_all(&root)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("agent-fleet host: clearing {}: {err}", root.display());
        }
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
            // Recipients whose ring drew no `prompt` this pass: their further rings are not
            // waited on again, so one wedged pane holds the loop `PROMPT_WAIT` once per pass.
            let mut no_turn: HashSet<String> = HashSet::new();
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
            rings.retain(|id, r| {
                if !live(id)
                    && let Delivery::Mailed { file, .. } = &r.state
                    && let Err(err) = std::fs::remove_file(file)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    eprintln!("agent-fleet host: {id}: mailbox: {err}");
                }
                live(id)
            });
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
                        // Its doorbell leaves the mailbox: the digest stands for it now.
                        if let Delivery::Mailed { file, .. } = &ring.state
                            && let Err(err) = std::fs::remove_file(file)
                            && err.kind() != std::io::ErrorKind::NotFound
                        {
                            eprintln!("agent-fleet host: {id}: mailbox: {err}");
                        }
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
                        .map(|(p, l)| (p.clone(), l.state, l.working))
                };
                let key = self.key_of(to);
                let ring = rings.entry(id.clone()).or_default();
                // A busy agent that cannot take typed input finds its doorbell in its pane's
                // mailbox, which `hook mail` hands it at its next tool call: taken (gone from
                // there) is the delivery. Not taken while the agent is working in that pane, it
                // is taken back and rung as usual.
                let mailbox = target
                    .as_ref()
                    .filter(|(_, state, _)| {
                        *state == AgentState::Working
                            && !crate::state::queues_input(
                                view.state.agents.get(to).and_then(|a| a.kind.as_deref()),
                            )
                    })
                    .map(|(pane, ..)| self.paths().mailbox(pane, short(to)).join(id));
                // A doorbell mailed to an older attempt is withdrawn: whoever took it, it was
                // not this recipient.
                if let Delivery::Mailed {
                    key: k,
                    cycle: c,
                    file,
                    ..
                } = &ring.state
                    && (!k.same(&key) || *c != cycle)
                    && let Err(err) = std::fs::remove_file(file)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    eprintln!("agent-fleet host: {id}: mailbox: {err}");
                }
                ring.apply(
                    id,
                    Move::Aim {
                        key: key.clone(),
                        cycle,
                    },
                );
                if let Delivery::Mailed { file, at, .. } = ring.state.clone() {
                    let waits = mailbox.as_ref() == Some(&file);
                    // Only NotFound is a take: any other error (an unreadable dir) proves nothing.
                    let res = if waits {
                        file.try_exists().map(|there| !there)
                    } else {
                        match std::fs::remove_file(&file) {
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
                            r => r.map(|()| false),
                        }
                    };
                    let taken = res.unwrap_or_else(|err| {
                        eprintln!("agent-fleet host: {id}: mailbox: {err}; will retry");
                        false
                    });
                    if taken {
                        let delivered = MsgDelivered {
                            to: to.to_string(),
                            observed: AgentState::Working,
                            rung: Some(at),
                            attempts: Some(ring.attempts),
                            ack: true,
                            session: None,
                        };
                        let how = format!("{} to {} at a tool call", how(cycle), msg.to);
                        self.deliver(ring, id, key, cycle, delivered, &how).await;
                        continue;
                    }
                    if waits || file.exists() {
                        continue;
                    }
                    ring.apply(id, Move::TakeBack);
                }
                match &ring.state {
                    Delivery::Handed => continue,
                    // Said already, and the fold does not show it yet: write it again only after
                    // `RETRY_AFTER` (a lost or refused write); never type it again.
                    Delivery::Delivered { written, .. } => {
                        if written.is_none_or(|t| t.elapsed() >= RETRY_AFTER) {
                            let how = format!("{} to {}", how(cycle), msg.to);
                            self.write_ring(ring, id, &how).await;
                        }
                        continue;
                    }
                    // Typed once and not seen: acknowledged if it shows, never typed again.
                    // A retransmit's id is there already (its first ring): no proof.
                    Delivery::Unseen { cycle: Some(_), .. } => continue,
                    Delivery::Unseen { .. } => {
                        let Some((pane, ..)) = &target else {
                            continue;
                        };
                        let shown = crate::stuck::screen_of(&self, pane).await;
                        if shown.as_deref().is_some_and(|t| has_id(t, id)) && self.still(&key) {
                            self.ack_seen(ring, id, key, cycle, &msg.to).await;
                        }
                        continue;
                    }
                    _ => {}
                }
                if let Some(file) = mailbox {
                    let text =
                        doorbell(&msg.from, &msg.to, &msg.kind, &msg.reference, &msg.text, id);
                    match post_mail(&file, &text) {
                        Ok(()) => {
                            let at = chrono::Utc::now();
                            ring.apply(
                                id,
                                Move::Post {
                                    key,
                                    cycle,
                                    file,
                                    at,
                                },
                            );
                            ring.attempts += 1;
                            bump(&self.n.rings);
                            eprintln!(
                                "agent-fleet host: {id} to {}: working, left in its mailbox for its next tool call",
                                msg.to
                            );
                        }
                        Err(err) => eprintln!("agent-fleet host: {id}: mailbox: {err}; will retry"),
                    }
                    continue;
                }
                let Some((pane, state, before)) = target else {
                    continue;
                };
                // Never type into a blocked agent, or a busy one that cannot queue input; retry a
                // failed ring at most once a minute.
                let queue = state == AgentState::Working
                    && crate::state::queues_input(
                        view.state.agents.get(to).and_then(|a| a.kind.as_deref()),
                    );
                if !queue && !matches!(state, AgentState::Idle | AgentState::Done) {
                    if ring.apply(id, Move::Block) {
                        eprintln!("agent-fleet host: {id} waits: {} is {state:?}", msg.to);
                    }
                    continue;
                }
                if ring.tried.is_some_and(|t| t.elapsed() < RETRY_AFTER) {
                    continue;
                }
                ring.tried = Some(Instant::now());
                // A queued ring types into a pane that may have turned blocked since the snapshot,
                // and herdr's state lags a dialog: read the screen, and never ring over one.
                if queue {
                    if self
                        .panes
                        .read()
                        .running(&pane)
                        .is_none_or(|l| l.state != AgentState::Working)
                    {
                        continue;
                    }
                    let shown = crate::stuck::screen_of(&self, &pane).await;
                    if shown.as_deref().is_none_or(crate::stuck::dialog_open) {
                        if ring.apply(id, Move::Block) {
                            eprintln!(
                                "agent-fleet host: {id} to {}: blocked on a dialog (or screen unreadable); not rung",
                                msg.to
                            );
                        }
                        continue;
                    }
                    // Already on the screen (a retry after a missed check, or a lost
                    // `msg.delivered`): acknowledge, never type it twice.
                    if !again && shown.as_deref().is_some_and(|t| has_id(t, id)) && self.still(&key)
                    {
                        self.ack_seen(ring, id, key, cycle, &msg.to).await;
                        continue;
                    }
                }
                let devin =
                    view.state.agents.get(to).and_then(|a| a.kind.as_deref()) == Some("devin");
                let text = doorbell(&msg.from, &msg.to, &msg.kind, &msg.reference, &msg.text, id);
                // A queued ring is already `working`: there is no new turn to wait for.
                let params = if queue {
                    json!({ "target": pane, "text": text })
                } else {
                    json!({ "target": pane, "text": text, "wait": { "until": ["working"], "timeout_ms": 20000 } })
                };
                // The pane may have changed hands while the screen was read.
                let holds =
                    self.panes.read().running(&pane).is_some_and(|l| {
                        l.agent == to && (!queue || l.state == AgentState::Working)
                    });
                // As may the role.
                let role = self
                    .view()
                    .is_ok_and(|v| v.state.recipient(&msg.to) == Some(to));
                if !holds || !role || !self.still(&key) {
                    ring.tried = None;
                    continue;
                }
                // The type and its record are work a restart would cut short; in `Draining`
                // the new process rings it again, as no `msg.delivered` was written.
                let Some(_busy) = self.busy_guard(format!("doorbell {id}")) else {
                    continue;
                };
                ring.attempts += 1;
                let attempt = ring.attempts;
                bump(&self.n.rings);
                let rung = chrono::Utc::now();
                // A queued ring is written down before it is typed: a host that stops before
                // it has seen it must not type it again.
                if queue {
                    ring.apply(
                        id,
                        Move::Unsee {
                            key: key.clone(),
                            cycle,
                        },
                    );
                    if !self.save_unseen(&rings, &mut saved) {
                        if let Some(ring) = rings.get_mut(id) {
                            ring.apply(id, Move::Untyped);
                        }
                        eprintln!("agent-fleet host: {id}: not typed, it cannot be saved first");
                        continue;
                    }
                }
                let answer = herdr_call(&self.cfg.herdr_socket, "agent.prompt", params).await;
                let Some(ring) = rings.get_mut(id) else {
                    continue;
                };
                match answer {
                    // A retransmit's id is on the screen already (its first ring): seeing it proves
                    // nothing, so a retyped one counts as rung and waits for its `msg.read`.
                    Ok(_)
                        if queue
                            && !again
                            && self.queued_visible(&pane, id).await != Some(true) =>
                    {
                        bump(&self.n.ring_failures);
                        eprintln!(
                            "agent-fleet host: ALERT {id} to {}: typed into a busy pane, not seen in its input after {}s (or its screen was unreadable); left pending, not typed again",
                            msg.to,
                            QUEUE_CHECK.as_secs()
                        );
                    }
                    // herdr may keep a Devin pane `working` throughout (#310): its doorbell in
                    // the transcript is the delivery, never a second typing.
                    Ok(_)
                        if queue
                            || self.saw_working(&pane, before).await
                            || (devin && self.queued_visible(&pane, id).await == Some(true)) =>
                    {
                        // herdr's `working` after a ring may be only the typing's redraw: a
                        // wedged codex pane flips back to `done` with no turn (#349). Recorded as
                        // seen; still acked, so it stays unread and is retransmitted.
                        let kind = view.state.agents.get(to).and_then(|a| a.kind.as_deref());
                        let observed = if queue
                            || (!no_turn.contains(to) && self.took_turn(to, kind, rung).await)
                        {
                            AgentState::Working
                        } else {
                            no_turn.insert(to.to_string());
                            bump(&self.n.ring_failures);
                            eprintln!(
                                "agent-fleet host: {id} to {}: `working` seen but no `prompt` from its program in {}s; recorded as done",
                                msg.to,
                                PROMPT_WAIT.as_secs()
                            );
                            AgentState::Done
                        };
                        // Replaced while the ring was being confirmed: what was seen is
                        // the new program's, and it is rung itself.
                        if !self.still(&key) {
                            continue;
                        }
                        let delivered = MsgDelivered {
                            to: to.to_string(),
                            observed,
                            rung: Some(rung),
                            attempts: Some(attempt),
                            ack: true,
                            session: None,
                        };
                        let how = format!("{} to {}", how(cycle), msg.to);
                        self.deliver(ring, id, key, cycle, delivered, &how).await;
                        self.save_unseen(&rings, &mut saved);
                    }
                    Ok(_) => {
                        bump(&self.n.ring_failures);
                        eprintln!(
                            "agent-fleet host: {id}: prompted, but no `working` seen; will retry"
                        )
                    }
                    Err(err) => {
                        bump(&self.n.ring_failures);
                        if queue && err.downcast_ref::<NotTaken>().is_none() {
                            eprintln!(
                                "agent-fleet host: {id}: {err}; herdr may have it, not typed again"
                            );
                        } else {
                            eprintln!("agent-fleet host: {id}: {err}; will retry");
                            if queue {
                                ring.apply(id, Move::Untyped);
                                self.save_unseen(&rings, &mut saved);
                            }
                        }
                    }
                }
            }
            self.save_unseen(&rings, &mut saved);
        }
    }

    /// `agent`'s program left: every attempt made on it is an older one now.
    fn ended(&self, agent: &str) {
        let mut inc = self.incarnations.lock().unwrap();
        *inc.life.entry(agent.to_string()).or_default() += 1;
        // What herdr was asked before this is about the program that left.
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
        }
    }

    /// herdr says `agent` runs `session`. Another one than it said before is another program.
    /// The first one said names the attempts made before it, on disk at once: the loop may be
    /// waiting on another ring, and the host may stop before it passes again.
    ///
    /// `asked`: when herdr was asked. `false`: a later answer, or a later end of the program,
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
                    for (key, _, _) in saved.values_mut() {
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

    /// Writes the attempts not to be typed again (`Unseen`, `Delivered`), if they differ from
    /// `saved`, the last bytes written. `false`: they are not on disk.
    fn save_unseen(&self, rings: &HashMap<String, Ring>, saved: &mut Vec<u8>) -> bool {
        // Held over the write: `heard_session` writes the same file.
        let inc = self.incarnations.lock().unwrap();
        let unseen: BTreeMap<String, Saved> = rings
            .iter()
            .filter_map(|(id, r)| match &r.state {
                Delivery::Unseen { key, cycle } | Delivery::Delivered { key, cycle, .. } => {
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
                    Some((id.clone(), (key, *cycle, report)))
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
        let mut owed = owed.clone();
        // The log still has the session before the change: a stamp from it would mislead.
        if self.owes_up(&owed.to) {
            return;
        }
        owed.session = self.view().ok().and_then(|v| {
            let a = v.state.agents.get(&owed.to)?;
            Some(a.session.clone()).filter(|s| !s.is_empty())
        });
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

    /// A doorbell already on the agent's screen: acknowledged, not retyped.
    async fn ack_seen(&self, ring: &mut Ring, id: &str, key: Key, cycle: Option<u32>, to: &str) {
        let delivered = MsgDelivered {
            to: key.to.clone(),
            observed: AgentState::Working,
            rung: None,
            attempts: Some(ring.attempts.max(1)),
            ack: true,
            session: None,
        };
        let how = format!("delivered to {to} (seen queued)");
        self.deliver(ring, id, key, cycle, delivered, &how).await;
    }

    /// After a queued ring: whether the doorbell's event id shows on the agent's screen (its
    /// input or queue area) `QUEUE_CHECK` later. Whitespace is dropped: the screen wraps lines.
    /// This host's data dir.
    fn paths(&self) -> crate::client::Paths {
        crate::client::Paths {
            dir: self.cfg.data_dir.clone(),
        }
    }

    async fn queued_visible(&self, pane: &str, id: &str) -> Option<bool> {
        tokio::time::sleep(QUEUE_CHECK).await;
        crate::stuck::screen_of(self, pane)
            .await
            .map(|t| has_id(&t, id))
    }
}

/// One tell's ring on this host: the state, written by `apply` alone, and its counters.
#[derive(Default)]
struct Ring {
    state: Delivery,
    /// Ring attempts so far, for `msg.delivered.attempts`.
    attempts: u32,
    /// The last typing tried: one per `RETRY_AFTER`.
    tried: Option<Instant>,
}

impl Ring {
    /// Moves, or changes nothing: a move `tell::next_delivery` does not list is refused.
    fn apply(&mut self, id: &str, event: Move) -> bool {
        let next = next_delivery(&self.state, &event);
        if let Some(state) = next {
            self.state = state;
            return true;
        }
        // `Aim` at the attempt under way, and a second `Block`, are no-ops by design.
        if !matches!(event, Move::Aim { .. } | Move::Block) {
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

/// What a restart must not forget: the tells in a pane's input, seen or not. Typing one again
/// would show it twice. Each loads as `Delivery::Unseen`, or as `Delivery::Delivered` while its
/// report is owed.
const UNSEEN: &str = "unseen-rings.json";

fn load_unseen(dir: &Path) -> HashMap<String, Ring> {
    let text = match std::fs::read_to_string(dir.join(UNSEEN)) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return HashMap::new(),
        Err(e) => {
            eprintln!("agent-fleet host: {UNSEEN}: {e}");
            return HashMap::new();
        }
    };
    let saved: HashMap<String, Saved> = serde_json::from_str(&text).unwrap_or_else(|e| {
        eprintln!("agent-fleet host: {UNSEEN}: {e}");
        HashMap::new()
    });
    saved
        .into_iter()
        .map(|(id, (key, cycle, report))| {
            let ring = Ring {
                state: match report {
                    Some(ring) => Delivery::Delivered {
                        key,
                        cycle,
                        ring,
                        written: None,
                    },
                    None => Delivery::Unseen { key, cycle },
                },
                ..Ring::default()
            };
            (id, ring)
        })
        .collect()
}

/// An attempt on disk: its key, the fold's ring count it answers, and the report owed.
type Saved = (Key, Option<u32>, Option<MsgDelivered>);

fn write_unseen(dir: &Path, unseen: &BTreeMap<String, Saved>) -> std::io::Result<()> {
    let tmp = dir.join(format!(".{UNSEEN}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec(unseen)?)?;
    std::fs::rename(&tmp, dir.join(UNSEEN))
}

/// What the host knows of which program each agent is, for `tell::Key`.
#[derive(Default)]
struct Incarnations {
    /// How many times the agent left its pane or changed session while this host ran.
    life: HashMap<String, u64>,
    /// (agent, life) → the herdr session said for it.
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

/// Leaves a doorbell at `file` in a pane's mailbox, whole or not at all: written aside, then renamed.
fn post_mail(file: &Path, text: &str) -> std::io::Result<()> {
    let (Some(dir), Some(name)) = (file.parent(), file.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    std::fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(".{}.tmp", name.to_string_lossy()));
    std::fs::write(&tmp, text)?;
    std::fs::rename(&tmp, file)
}

/// `hook mail`: takes every doorbell in `mailbox`, oldest first (ids are ULIDs), as the text the
/// agent is given; `None` with none. Each is renamed before it is read, so this and the host taking
/// it back (`remove_file`) never both have it: whichever moves it first does.
pub(crate) fn take_mail(mailbox: &Path) -> Option<String> {
    let mut names: Vec<String> = std::fs::read_dir(mailbox)
        .ok()?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| !n.starts_with('.'))
        .collect();
    names.sort();
    let rings: Vec<String> = names
        .iter()
        .filter_map(|n| {
            let (file, taken) = (mailbox.join(n), mailbox.join(format!(".{n}.taken")));
            std::fs::rename(&file, &taken).ok()?;
            match std::fs::read_to_string(&taken) {
                Ok(text) => {
                    let _ = std::fs::remove_file(&taken);
                    Some(text)
                }
                // Put back: the host sees it still there and does not count it delivered.
                Err(err) => {
                    eprintln!("agent-fleet: mailbox {n}: {err}");
                    let _ = std::fs::rename(&taken, &file);
                    None
                }
            }
        })
        .collect();
    (!rings.is_empty()).then(|| {
        format!(
            "agent-fleet: tells sent to you while you worked. Run `agent-fleet read` now and act on them:\n{}",
            rings.join("\n")
        )
    })
}

/// `hook mail`'s output, the JSON line for the harness, from the environment `var` reads: only in a
/// herdr pane, and never under Claude Code (`CLAUDECODE`), which no mailbox is for (a `claude -p`
/// a busy Devin runs inherits its pane). herdr is asked for the pane's agent only when the pane
/// has mail, within a second, so a tool call without mail costs two directory reads.
pub(crate) async fn mail_hook(
    paths: &crate::client::Paths,
    var: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if var("HERDR_ENV").as_deref() != Some("1") || var("CLAUDECODE").is_some_and(|v| !v.is_empty())
    {
        return None;
    }
    let pane = var("HERDR_PANE_ID")?;
    let any = paths.mailbox(&pane, "x");
    let has_mail = std::fs::read_dir(any.parent()?).ok()?.flatten().any(|d| {
        std::fs::read_dir(d.path()).is_ok_and(|mut f| {
            f.any(|e| e.is_ok_and(|e| !e.file_name().to_string_lossy().starts_with('.')))
        })
    });
    if !has_mail {
        return None;
    }
    let sock = var("HERDR_SOCKET_PATH")?;
    let got = tokio::time::timeout(
        Duration::from_secs(1),
        herdr_call(sock.as_ref(), "agent.get", json!({ "target": pane })),
    )
    .await
    .ok()?
    .ok()?;
    // Named as the host names it (`agent_up`): herdr's name, else the pane id.
    let name = got["agent"]["name"].as_str().unwrap_or(&pane);
    let text = take_mail(&paths.mailbox(&pane, name))?;
    let out = json!({ "hookSpecificOutput": {
        "hookEventName": "PostToolUse", "additionalContext": text } });
    Some(out.to_string())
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

/// Whether the doorbell's event `id` shows in `screen`; whitespace is dropped, the screen wraps.
fn has_id(screen: &str, id: &str) -> bool {
    screen.split_whitespace().collect::<String>().contains(id)
}

impl Host {
    /// herdr's status for some programs does not follow their screen: a Devin pane stays
    /// `working` (or turns `done`) after a rate-limit notice (#310), a Codex pane turns `done` at
    /// its usage-limit notice (#335). Each pass reads every pane whose program has a screen
    /// classifier (`stuck::screen_reader`) and records what the screen shows: `blocked` while
    /// the notice stands before its reset (with the `agent.signal` it stands for, `rate_limit`
    /// or `quota`, naming the reset, once per episode), `idle` at the box, `working` while it
    /// works. A pane with a dialog open is left to herdr.
    pub(crate) async fn program_screens(&self, s: &State) {
        let now = chrono::Utc::now();
        let tz = *chrono::Local::now().offset();
        let panes: Vec<(String, String, u64, AgentState, String)> = self
            .panes
            .read()
            .agents()
            .filter_map(|(p, l)| {
                let kind = s.agents.get(&l.agent)?.kind.clone()?;
                crate::stuck::screen_reader(&kind)?;
                Some((p.clone(), l.agent.clone(), l.epoch, l.state, kind))
            })
            .collect();
        for (pane, agent, epoch, was, kind) in panes {
            let Some(reader) = crate::stuck::screen_reader(&kind) else {
                continue;
            };
            let worked = s.agents.get(&agent).and_then(|a| a.worked);
            let read = crate::stuck::screen_of(self, &pane)
                .await
                .filter(|t| !crate::stuck::dialog_open(t));
            let screen = read.as_deref().and_then(|t| reader(t, now, tz));
            // This episode's signalled stop and reset, fixed when first seen: a countdown
            // re-read each pass would move with the clock and never lift.
            let episode = |signal: &str| {
                let kind = match signal {
                    "rate_limit" => StuckCause::RateLimit,
                    _ => StuckCause::Quota,
                };
                s.episodes
                    .get(&agent)
                    .and_then(|e| e.program.as_ref())
                    .filter(|g| g.cause.kind() == kind && worked.is_none_or(|w| g.since >= w))
            };
            let Some(crate::stuck::Screen {
                mut state,
                until,
                fixed,
                signal,
            }) = screen
            else {
                // Unreadable or unclassified: a block this loop set ends at its own reset.
                let recorded = ["rate_limit", "quota"]
                    .iter()
                    .find_map(|g| episode(g))
                    .map(crate::stuck::recorded_reset);
                if was == AgentState::Blocked && recorded.is_some_and(|r| now >= r) {
                    eprintln!("agent-fleet host: {agent}: limit over, screen unread; idle");
                    self.observe_from(&pane, epoch, Some(was), AgentState::Idle)
                        .await;
                }
                continue;
            };
            if state == AgentState::Blocked {
                let mine = episode(signal);
                let recorded = mine.map(crate::stuck::recorded_reset);
                // The same limit as recorded keeps the recorded reset; only a clock time past
                // it, and not that reset again a day on, proves a new one.
                let new = mine.is_none()
                    || (fixed
                        && until.zip(recorded).is_some_and(|(u, r)| {
                            u > r + chrono::Duration::minutes(1) && !crate::stuck::same_reset(u, r)
                        }));
                if new {
                    let what = if signal == "quota" {
                        "usage limit"
                    } else {
                        "rate limit"
                    };
                    let detail = match until {
                        Some(until) => {
                            let mins = ((until - now).num_seconds() + 59) / 60;
                            format!(
                                "{what} resets in {mins} minutes (at {} UTC)",
                                until.format("%H:%M")
                            )
                        }
                        None => format!("{what} reached; no reset time on screen"),
                    };
                    let signal = AgentSignal {
                        agent: agent.clone(),
                        program: kind.clone(),
                        signal: signal.into(),
                        detail: Some(detail),
                    };
                    // Blocked without its signal would read as a permission prompt: next pass.
                    if !self
                        .publish(self.presence(Known::AgentSignal(signal)))
                        .await
                    {
                        eprintln!(
                            "agent-fleet host: {agent}: {what} signal not written; will retry"
                        );
                        continue;
                    }
                } else if recorded.is_some_and(|r| now >= r) {
                    state = AgentState::Idle;
                }
            }
            if state != was {
                eprintln!("agent-fleet host: {agent}: herdr says {was:?}, its screen {state:?}");
                self.observe_from(&pane, epoch, Some(was), state).await;
            }
        }
    }

    /// After a ring at `rung`: whether `to`'s program (`kind`) reported the turn it started
    /// (`prompt`), waiting up to `PROMPT_WAIT`. Only an agent whose program has reported a
    /// `prompt` under that name before is asked — a pane's name outlives a program swapped in
    /// it; for any other, herdr's `working` stays the proof.
    async fn took_turn(&self, to: &str, kind: Option<&str>, rung: DateTime<Utc>) -> bool {
        let Some(kind) = kind else {
            return true;
        };
        let prompt = |e: &Event| {
            matches!(&e.body, Body::Known(Known::AgentSignal(d))
                if d.agent == to && d.signal == "prompt" && d.program == kind)
        };
        let seen = |after: bool| {
            self.view().is_ok_and(|v| {
                v.events
                    .iter()
                    .rev()
                    .any(|e| prompt(e) && (e.ts >= rung) == after)
            })
        };
        if !seen(false) {
            return true;
        }
        let deadline = Instant::now() + PROMPT_WAIT;
        loop {
            if seen(true) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Waits up to 20 s for this host to log the agent in `pane` turning `working` again.
    async fn saw_working(&self, pane: &str, before: u64) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let next = self.seen.notified();
            let now = self.panes.read().running(pane).map(|l| l.working);
            if now.is_some_and(|n| n > before) {
                return true;
            }
            if tokio::time::timeout_at(deadline, next).await.is_err() {
                return false;
            }
        }
    }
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

/// The agy log `spawn` gives the program and `stuck::agy_logs` watches. One file per agent name
/// under the host's data dir, truncated at spawn so its contents belong to that agent's run.
pub(crate) fn agy_log_path(data_dir: &Path, name: &str) -> PathBuf {
    let clean: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut hash = 0xcbf29ce484222325u64;
    for b in name.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let file = if clean == name {
        clean
    } else {
        format!("{clean}-{hash:x}")
    };
    data_dir.join("agy").join(format!("{file}.log"))
}

/// The text typed into the agent. The `[agent-fleet …]` prefix marks it as machine-sent, never a human turn.
pub fn doorbell(from: &str, to: &str, kind: &str, reference: &str, text: &str, id: &str) -> String {
    format!(
        "[agent-fleet {}→{}] {kind} {reference}: {text} (event {id}; ack: agent-fleet read)",
        short(from),
        short(to)
    )
}

/// Runs until one of its loops stops. They are meant to run forever, so any stop (a panic, a
/// poisoned lock) ends the process, for a supervisor to restart, instead of leaving a host that
/// looks healthy and no longer syncs or delivers.
pub async fn run(cfg: Config, client: Client) -> Result<()> {
    // Every hook this host spawns (ready, retire, the merge gate) inherits this PATH, so one place
    // covers them all (#353). Runs before any task is spawned below.
    let path = path_with_system_dirs(&std::env::var_os("PATH").unwrap_or_default());
    // SAFETY: called once at the top of the host run, before the sync, scan and spawn tasks start,
    // so no other thread reads or writes the environment concurrently.
    unsafe { std::env::set_var("PATH", path) };
    let replica = Store::open(&cfg.replica)?;
    eprintln!(
        "agent-fleet host: host={} session={} herdr={} replica={} ({} events)",
        cfg.host,
        cfg.session,
        cfg.herdr_socket.display(),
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
    /// Roots beyond the fleet roots where fleet worktrees grew (#443): herdr's
    /// worktree dir and the parents of every recorded spawn tree.
    transcript_roots: Vec<PathBuf>,
    /// Folder names a live agent's tree still claims — never leftovers (#443).
    transcript_claimed: HashSet<String>,
    /// The fleet's filesystems under the floor when the sweep was claimed (#515).
    short: Vec<String>,
    /// The fleet's filesystems under `sweep::floor_line` (#577): the floor pass runs.
    floor_short: Vec<String>,
    /// The scratch dirs of this host's retired agents: the floor pass takes them (#577).
    retired_tmp: Vec<PathBuf>,
    /// herdr's worktree dir: no tree under it is an orphan (#226).
    not_orphans: Option<String>,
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

/// Whether `tree` is herdr's own (under its worktree directory) or some spawn's worktree.
fn is_herdr_tree(tree: &str, herdr_root: Option<&str>, spawned: &HashSet<String>) -> bool {
    herdr_root.is_some_and(|r| Path::new(tree).starts_with(r)) || spawned.contains(tree)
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
    use tokio::net::UnixListener;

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
    fn the_kill_scan_and_retirement_agree_on_a_spawn_whose_agent_went_down() {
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
            "the kill scan no longer claims what retirement calls dead"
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
    fn the_kill_scan_claims_a_tree_only_for_a_live_spawn() {
        let a = "agent:h/s/a";
        let all = vec![("/w/a".to_string(), true), ("/w/m".to_string(), true)];
        let up = HashSet::new();
        let none = |_: &str| None;
        let marked = |p: &str| (p == "/w/m").then(|| a.to_string());
        let fresh = Utc::now() + chrono::Duration::minutes(5);
        let stale = Utc::now() + crate::tree::DEAD_AFTER + chrono::Duration::minutes(5);
        let claimed = |s: &State, now, marks: &dyn Fn(&str) -> Option<String>| {
            let mut c: Vec<String> = spawn_claims(s, "h", &up, &all, now, marks)
                .1
                .into_iter()
                .collect();
            c.sort();
            c
        };
        let booting = answered_state(true, vec![]);
        assert_eq!(
            claimed(&booting, fresh, &none),
            ["/w/a"],
            "booting holds its tree"
        );
        assert!(
            claimed(&booting, stale, &none).is_empty(),
            "a stale boot holds nothing"
        );
        let (owners, _) = spawn_claims(&booting, "h", &up, &all, stale, &none);
        assert_eq!(owners["/w/a"], [a], "a stale boot still owns its tree");
        let failed = answered_state(false, vec![]);
        assert!(
            claimed(&failed, fresh, &marked).is_empty(),
            "a failed spawn holds nothing"
        );
        let asked = asked_state(Some("/w/a"));
        assert_eq!(
            claimed(&asked, fresh, &none),
            ["/w/a"],
            "a fresh claim holds its tree"
        );
        assert!(
            claimed(&asked, stale, &none).is_empty(),
            "a stale claim holds nothing"
        );
        let fresh_tree = asked_state(None);
        assert_eq!(
            claimed(&fresh_tree, fresh, &marked),
            ["/w/m"],
            "its marker claims"
        );
        assert!(
            claimed(&fresh_tree, stale, &marked).is_empty(),
            "a stale marker claims nothing"
        );
    }

    #[test]
    fn a_failed_spawns_tree_is_a_grave_only_once_it_has_been_dead_as_long_as_a_retire_waits() {
        let s = answered_state(false, vec![]);
        let answered = s.spawns.values().next().unwrap().answered().unwrap();
        let all = vec![("/w/a".to_string(), true)];
        let trees = ground_trees(&s, "h", &all, answered + chrono::Duration::minutes(10));
        assert_eq!(
            trees["/w/a"],
            crate::tree::Tree::Dead { since: answered },
            "dead since the answer, not since the epoch"
        );
        let owners = HashMap::new();
        let (claimed, up, on_disk, unanswered) = (
            HashSet::new(),
            HashSet::new(),
            HashSet::new(),
            HashSet::new(),
        );
        let recorded = vec![];
        let assigned: Vec<String> = vec![];
        let split = |now: DateTime<Utc>| {
            let trees = ground_trees(&s, "h", &all, now);
            dead_worktrees(&Ground {
                all: &all,
                assigned: &assigned,
                owners: &owners,
                claimed: &claimed,
                up: &up,
                recorded: &recorded,
                on_disk: &on_disk,
                unanswered: &unanswered,
                marked: &|_, _| true,
                trees: &trees,
                now,
            })
            .0
        };
        assert!(split(answered + chrono::Duration::minutes(10)).is_empty());
        assert_eq!(split(answered + chrono::Duration::hours(2)), ["/w/a"]);
    }

    #[test]
    fn a_tree_a_retire_owns_is_not_kill_ground() {
        let s = answered_state(false, vec![retiring()]);
        let answered = s.spawns.values().next().unwrap().answered().unwrap();
        let now = answered + chrono::Duration::hours(2);
        let all = vec![("/w/a".to_string(), true)];
        let trees = ground_trees(&s, "h", &all, now);
        assert!(matches!(trees["/w/a"], crate::tree::Tree::Retiring { .. }));
        let owners = HashMap::new();
        let (claimed, up, on_disk, unanswered) = (
            HashSet::new(),
            HashSet::new(),
            HashSet::new(),
            HashSet::new(),
        );
        let (recorded, assigned): (Vec<(String, String)>, Vec<String>) = (vec![], vec![]);
        let kill_ground = |trees: &HashMap<String, crate::tree::Tree>| {
            dead_worktrees(&Ground {
                all: &all,
                assigned: &assigned,
                owners: &owners,
                claimed: &claimed,
                up: &up,
                recorded: &recorded,
                on_disk: &on_disk,
                unanswered: &unanswered,
                marked: &|_, _| true,
                trees,
                now,
            })
            .0
        };
        assert!(
            kill_ground(&trees).is_empty(),
            "a retire's tree is kill ground"
        );
        let dead = HashMap::from([(
            "/w/a".to_string(),
            crate::tree::Tree::Dead {
                since: now - chrono::Duration::hours(2),
            },
        )]);
        assert_eq!(kill_ground(&dead), ["/w/a"], "control: the dead tree is");
    }

    #[test]
    fn an_orphan_since_belongs_to_its_process_attempt() {
        let t0 = "2026-01-01T00:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        let first = crate::state::Orphan {
            host: "h".into(),
            pid: 42,
            cwd: None,
            why: "worktree gone".into(),
            since: t0,
            started: t0,
        };
        let now = t0 + chrono::Duration::minutes(10);
        assert_eq!(Host::orphan_since(Some(&first), Some(t0), now), t0);
        assert_eq!(
            Host::orphan_since(Some(&first), Some(t0 + chrono::Duration::minutes(1)), now),
            now,
            "a reused pid starts a new evidence window"
        );
        assert_eq!(Host::orphan_since(Some(&first), None, now), now);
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
        // Only herdr's worktrees and the declared caches are ever handed to dust.
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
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
            ".herdr/worktrees/repo/w1",
            ".herdr/worktrees/repo/w2",
            ".herdr/worktrees/flat/src",
            "Library/Application Support/Google/Chrome-headless",
            "Library/Application Support/AddressBook",
            "code/app/.claude/worktrees/sub",
            "code/bare",
            "code/linked/.claude",
        ] {
            mk(d);
        }
        let wt = home.join(".herdr/worktrees");
        std::fs::write(wt.join("loose.txt"), b"x").unwrap();
        std::fs::write(wt.join("repo/stray.txt"), b"x").unwrap();
        // A worktree made straight in the worktrees dir is one root, not one per folder.
        std::fs::write(wt.join("flat/.git"), b"gitdir: x").unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(home.join("Music"), wt.join("repo/tunes")).unwrap();
            std::os::unix::fs::symlink(home.join("Documents"), home.join(".maestro")).unwrap();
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
        let (_, caches) = disk_roots(home, &wt, &checkouts, &mounts, false);
        assert_eq!(caches, vec![home.join(".cache")]);
        let (trees, caches) = disk_roots(home, &wt, &checkouts, &mounts, true);
        assert_eq!(
            trees,
            vec![
                wt.join("flat"),
                wt.join("repo/w1"),
                wt.join("repo/w2"),
                home.join("code/app/.claude/worktrees"),
            ]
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
        let off: HashSet<PathBuf> = [wt.clone()].into();
        assert!(disk_roots(home, &wt, &[], &off, true).0.is_empty());
        // A mount that holds home itself (the root fs, a data volume) is not foreign.
        let up: HashSet<PathBuf> = [home.parent().unwrap().to_path_buf()].into();
        assert_eq!(disk_roots(home, &wt, &[], &up, true).0.len(), 3);
        // No home at all: nothing.
        let gone = home.join("gone");
        assert_eq!(
            disk_roots(&gone, &gone.join("wt"), &[], &HashSet::new(), true),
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

    /// herdr 0.9.5's `agent.get` for a named pane back at its shell, verbatim from #402 (paths
    /// and titles elided).
    pub(crate) const AT_SHELL: &str = r#"{"agent":{"agent_status":"idle","cwd":"…","focused":false,"foreground_cwd":"…","name":"coordinator","pane_id":"w51:p1","revision":9,"terminal_title":"…","workspace_id":"w51"},"type":"agent_info"}"#;

    /// A herdr stand-in: one pane `w:1` with one agent `a`, speaking the same NDJSON socket API.
    #[derive(Default)]
    struct FakeHerdr {
        status: Mutex<String>,
        prompts: Mutex<Vec<String>>,
        /// The `target` of each `agent.read`.
        reads: Mutex<Vec<String>>,
        /// How long `agent.read` and `pane.process_info` take to answer, in ms.
        delay: Mutex<u64>,
        /// `agent.prompt` takes the text and hangs up without answering.
        hangup: Mutex<bool>,
        /// `agent.prompt` answers with an error.
        refuse: Mutex<bool>,
        /// What `agent.read` shows; a prompt is appended to it when `echo` is set.
        screen: Mutex<String>,
        echo: Mutex<bool>,
        subs: tokio::sync::Mutex<Vec<OwnedWriteHalf>>,
        /// The `(target, name)` of each `agent.rename`.
        renames: Mutex<Vec<(String, String)>>,
        /// What `agent.list` lists.
        list: Mutex<Vec<Value>>,
        /// How long `agent.list` takes to answer, in ms; its rows are already chosen.
        list_delay: Mutex<u64>,
        /// How many `agent.list` calls arrived.
        list_calls: Mutex<usize>,
        /// The agent left: `agent.get` describes the named pane at its shell, as herdr 0.9.5
        /// does (#402).
        left: Mutex<bool>,
        /// `agent.get` fails, as when herdr cannot read the pane.
        blind: Mutex<bool>,
        /// pane → `shell_pid` for `pane.process_info`.
        shell_pids: Mutex<HashMap<String, u64>>,
        /// What `worktree.list` lists.
        worktrees: Mutex<Vec<Value>>,
        /// Each `pane.close` target.
        closed: Mutex<Vec<String>>,
    }

    impl FakeHerdr {
        async fn set(&self, status: &str) {
            *self.status.lock().unwrap() = status.into();
            let ev = json!({ "event": "pane.agent_status_changed", "data": {
                "agent": "claude", "agent_status": status, "pane_id": "w:1", "workspace_id": "w" } });
            for w in self.subs.lock().await.iter_mut() {
                let _ = w.write_all(format!("{ev}\n").as_bytes()).await;
            }
        }

        async fn serve(self: Arc<Self>, listener: UnixListener) {
            loop {
                let (s, _) = listener.accept().await.unwrap();
                let fake = self.clone();
                tokio::spawn(async move {
                    let (rd, mut wr) = s.into_split();
                    let Ok(Some(line)) = BufReader::new(rd).lines().next_line().await else {
                        return;
                    };
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let reply =
                        |result: Value| format!("{}\n", json!({ "id": "fleet", "result": result }));
                    match req["method"].as_str().unwrap() {
                        "events.subscribe" => {
                            wr.write_all(
                                reply(json!({ "type": "subscription_started" })).as_bytes(),
                            )
                            .await
                            .unwrap();
                            fake.subs.lock().await.push(wr);
                        }
                        "agent.get" if *fake.blind.lock().unwrap() => {
                            wr.write_all(
                                format!(
                                    "{}\n",
                                    json!({ "id": "fleet", "error": {
                                        "code": "unreadable", "message": "the pane cannot be read" } })
                                )
                                .as_bytes(),
                            )
                            .await
                            .unwrap();
                        }
                        "agent.get" if *fake.left.lock().unwrap() => {
                            wr.write_all(reply(serde_json::from_str(AT_SHELL).unwrap()).as_bytes())
                                .await
                                .unwrap();
                        }
                        "agent.get" => {
                            let status = fake.status.lock().unwrap().clone();
                            let agent = json!({ "name": "a", "agent": "claude", "agent_status": status, "pane_id": "w:1" });
                            wr.write_all(reply(json!({ "agent": agent })).as_bytes())
                                .await
                                .unwrap();
                        }
                        "agent.read" => {
                            fake.reads
                                .lock()
                                .unwrap()
                                .push(req["params"]["target"].as_str().unwrap().into());
                            let text = fake.screen.lock().unwrap().clone();
                            let delay = *fake.delay.lock().unwrap();
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            wr.write_all(
                                reply(json!({ "type": "pane_read", "read": { "text": text } }))
                                    .as_bytes(),
                            )
                            .await
                            .unwrap();
                        }
                        "agent.prompt" => {
                            let text: String = req["params"]["text"].as_str().unwrap().into();
                            if *fake.echo.lock().unwrap() {
                                fake.screen.lock().unwrap().push_str(&format!("\n> {text}"));
                            }
                            fake.prompts.lock().unwrap().push(text);
                            if *fake.hangup.lock().unwrap() {
                                return;
                            }
                            let answer = if *fake.refuse.lock().unwrap() {
                                format!(
                                    "{}\n",
                                    json!({ "id": req["id"], "error": { "code": "x", "message": "no" } })
                                )
                            } else {
                                reply(json!({ "agent": { "agent_status": "working" } }))
                            };
                            wr.write_all(answer.as_bytes()).await.unwrap();
                        }
                        "agent.rename" => {
                            let p = &req["params"];
                            fake.renames.lock().unwrap().push((
                                p["target"].as_str().unwrap().into(),
                                p["name"].as_str().unwrap().into(),
                            ));
                            wr.write_all(reply(json!({ "type": "ok" })).as_bytes())
                                .await
                                .unwrap();
                        }
                        "agent.list" => {
                            *fake.list_calls.lock().unwrap() += 1;
                            let agents = fake.list.lock().unwrap().clone();
                            let delay = *fake.list_delay.lock().unwrap();
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            let list = json!({ "type": "agent_list", "agents": agents });
                            wr.write_all(reply(list).as_bytes()).await.unwrap();
                        }
                        "pane.process_info" => {
                            let pane = req["params"]["pane_id"].as_str().unwrap_or_default();
                            let pid = fake.shell_pids.lock().unwrap().get(pane).copied();
                            let delay = *fake.delay.lock().unwrap();
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            wr.write_all(
                                reply(json!({ "type": "pane_process_info",
                                        "process_info": { "shell_pid": pid } }))
                                .as_bytes(),
                            )
                            .await
                            .unwrap();
                        }
                        "pane.close" => {
                            let pane = req["params"]["pane_id"].as_str().unwrap_or_default();
                            fake.closed.lock().unwrap().push(pane.into());
                            wr.write_all(reply(json!({ "type": "ok" })).as_bytes())
                                .await
                                .unwrap();
                        }
                        "worktree.list" => {
                            let wts = fake.worktrees.lock().unwrap().clone();
                            wr.write_all(
                                reply(json!({ "type": "worktree_list", "worktrees": wts }))
                                    .as_bytes(),
                            )
                            .await
                            .unwrap();
                        }
                        m => panic!("unexpected herdr call {m}"),
                    }
                });
            }
        }
    }

    /// A host on a fake herdr, with a hub that is down: its writes go to the spool and replica.
    async fn host_on_fake(dir: &Path, status: &str) -> (Arc<Host>, Arc<FakeHerdr>, u64) {
        host_on_fake_msg(dir, status, "FYI", 0).await
    }
    /// As `host_on_fake`, the one queued message being a `kind` sent `age_h` hours ago.
    async fn host_on_fake_msg(
        dir: &Path,
        status: &str,
        kind: &str,
        age_h: i64,
    ) -> (Arc<Host>, Arc<FakeHerdr>, u64) {
        host_on_fake_prog(dir, status, kind, age_h, "claude", ("> ", true)).await
    }
    /// As `host_on_fake_msg`, the agent being a `program` (`claude`, `devin`).
    async fn host_on_fake_prog(
        dir: &Path,
        status: &str,
        kind: &str,
        age_h: i64,
        program: &str,
        (screen, echo): (&str, bool),
    ) -> (Arc<Host>, Arc<FakeHerdr>, u64) {
        let (host, fake, epoch) = fake_host(dir, status, program, (screen, echo)).await;
        let mut msg = tell(kind).into_event();
        msg.ts -= chrono::Duration::hours(age_h);
        host.replica.lock().unwrap().append(&msg).unwrap();
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        (host, fake, epoch)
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

    /// A host on a fake herdr whose one pane `w:1` holds agent `a`, a `program`; no delivery loop yet.
    async fn fake_host(
        dir: &Path,
        status: &str,
        program: &str,
        screen_echo: (&str, bool),
    ) -> (Arc<Host>, Arc<FakeHerdr>, u64) {
        fake_host_cfg(dir, status, program, screen_echo, None).await
    }

    /// As `fake_host`, with a machine config dir for fleet.toml-driven host behavior.
    async fn fake_host_cfg(
        dir: &Path,
        status: &str,
        program: &str,
        (screen, echo): (&str, bool),
        config_dir: Option<PathBuf>,
    ) -> (Arc<Host>, Arc<FakeHerdr>, u64) {
        let sock = dir.join("herdr.sock");
        let fake = Arc::new(FakeHerdr::default());
        *fake.status.lock().unwrap() = status.into();
        *fake.screen.lock().unwrap() = screen.into();
        *fake.echo.lock().unwrap() = echo;
        tokio::spawn(fake.clone().serve(UnixListener::bind(&sock).unwrap()));
        let cfg = Config {
            host: "h".into(),
            session: "s".into(),
            herdr_socket: sock,
            replica: dir.join("replica.db"),
            data_dir: dir.to_path_buf(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir,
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
        let info = json!({ "name": "a", "agent": program, "agent_status": status });
        let epoch = host.agent_up("w:1", &info).await;
        host.watch_pane("w:1".into(), epoch);
        for _ in 0..100 {
            if !fake.subs.lock().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (host, fake, epoch)
    }

    /// A host whose replica holds a tell sent 1 h ago and delivered `ago_min` minutes ago after
    /// `rings` deliveries, then `read` by `a` if set; the delivery loop runs.
    async fn host_with_delivered(
        dir: &Path,
        status: &str,
        ago_min: i64,
        rings: u32,
        read: bool,
    ) -> (Arc<Host>, Arc<FakeHerdr>) {
        host_with_delivered_prog(dir, status, ago_min, rings, read, "claude", true).await
    }
    /// As `host_with_delivered`, the agent being a `program`; `managed` gives it a role
    /// chained to a root (without one the pane is outside the fleet tree).
    async fn host_with_delivered_prog(
        dir: &Path,
        status: &str,
        ago_min: i64,
        rings: u32,
        read: bool,
        program: &str,
        managed: bool,
    ) -> (Arc<Host>, Arc<FakeHerdr>) {
        let (host, fake, _) = fake_host(dir, status, program, ("> ", true)).await;
        let now = chrono::Utc::now();
        let mut sent = tell("ASK").into_event();
        sent.ts = now - chrono::Duration::hours(1);
        // The first ring is still in the scrollback: that is no proof it was read.
        *fake.screen.lock().unwrap() = format!("{} (event {})\n> ", "old ring", sent.id);
        let mut log = vec![sent.clone()];
        let actor = |id: &str, kind| Actor {
            kind,
            id: id.into(),
        };
        if managed {
            for (agent, level, lead) in [
                ("agent:h/s/a", Level::Implementer, Some("agent:h/s/lead")),
                ("agent:h/s/lead", Level::RootCoordinator, None),
            ] {
                log.push(
                    Envelope::new(
                        actor(agent, ActorKind::Agent),
                        "p",
                        Known::AgentRole(AgentRole {
                            agent: agent.into(),
                            level: Some(level),
                            lead: lead.map(Into::into),
                            domain: None,
                        }),
                    )
                    .into_event(),
                );
            }
        }
        for _ in 0..rings {
            let mut d = Envelope::new(
                actor("host:h", ActorKind::Host),
                "p",
                Known::MsgDelivered(MsgDelivered {
                    to: "agent:h/s/a".into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: None,
                }),
            )
            .re(&sent.id)
            .into_event();
            d.ts = now - chrono::Duration::minutes(ago_min);
            log.push(d);
        }
        if read {
            let mut r = Envelope::new(
                actor("agent:h/s/a", ActorKind::Agent),
                "p",
                Known::MsgRead(MsgRead {}),
            )
            .re(&sent.id)
            .into_event();
            r.ts = now - chrono::Duration::minutes(ago_min - 1);
            log.push(r);
        }
        for e in &log {
            host.replica.lock().unwrap().append(e).unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        (host, fake)
    }

    /// #504: a tell typed once into an agent that then restarts is rung to the new one.
    #[tokio::test]
    async fn an_unseen_ring_is_typed_again_to_a_restarted_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", false)).await;
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
        host.agent_down("w:1", "agent left the pane").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        fake.set("idle").await;
        host.agent_up("w:1", &info).await;
        assert!(until(|| fake.prompts.lock().unwrap().len() == 2).await);
    }

    /// #504: a host restart does not type an unseen ring a second time.
    #[tokio::test]
    async fn an_unseen_ring_is_not_typed_again_after_a_host_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
        first.abort();
        let _ = first.await;
        fake.set("idle").await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed twice");
    }

    /// #504: a host that stops between herdr taking a queued ring and seeing it on the screen
    /// does not type it again.
    #[tokio::test]
    async fn a_restart_during_the_queued_check_does_not_type_the_ring_twice() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        first.abort();
        let _ = first.await;
        fake.set("idle").await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed twice");
    }

    /// #504: a refused queued ring is not left on disk as typed: a restart would never ring it.
    #[tokio::test]
    async fn a_refused_queued_ring_is_not_saved_as_typed() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        *fake.refuse.lock().unwrap() = true;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let saved = std::fs::read_to_string(dir.path().join(UNSEEN)).unwrap();
        assert_eq!(saved, "{}");
    }

    fn agent_info(name: &str, status: &str, session: &str) -> Value {
        json!({ "name": name, "agent": "claude", "agent_status": status,
            "agent_session": { "value": session } })
    }

    /// A fake host and its delivery loop with one tell to `a`; `echo`: the screen shows it.
    async fn ringing(dir: &Path, echo: bool) -> (Arc<Host>, Arc<FakeHerdr>) {
        let (host, fake, _) = fake_host(dir, "working", "claude", ("> ", echo)).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        (host, fake)
    }

    /// #504: the pane changes hands while the screen is read: nothing is typed into it.
    #[tokio::test]
    async fn a_queued_ring_is_not_typed_into_the_panes_next_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = ringing(dir.path(), true).await;
        *fake.delay.lock().unwrap() = 1000;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| !fake.reads.lock().unwrap().is_empty()).await);
        host.agent_down("w:1", "agent left the pane").await;
        let other = json!({ "name": "b", "agent": "claude", "agent_status": "working" });
        host.agent_up("w:1", &other).await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    /// #504: a ring seen but not reported is still not typed again after a restart.
    #[tokio::test]
    async fn an_unreported_delivery_is_not_typed_again_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = ringing(dir.path(), true).await;
        // Neither the hub nor the spool takes a write.
        let _ = std::fs::remove_file(dir.path().join("spool.jsonl"));
        std::fs::create_dir(dir.path().join("spool.jsonl")).unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(3000)).await;
        // One more pass, which saves what the loop holds now.
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(500)).await;
        first.abort();
        let _ = first.await;
        assert!(observed(&host).is_empty(), "the report was written");
        *fake.screen.lock().unwrap() = "> ".into();
        fake.set("idle").await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed twice");
    }

    /// #504: a pane seen back at its shell ends the program its ring was typed into.
    #[tokio::test]
    async fn a_program_started_after_the_inventory_saw_a_shell_is_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = ringing(dir.path(), false).await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(3000)).await;
        *fake.list.lock().unwrap() = vec![json!({ "pane_id": "w:1", "name": "a", "agent": null })];
        host.inventory().await.unwrap();
        fake.set("idle").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        assert!(until(|| fake.prompts.lock().unwrap().len() == 2).await);
    }

    /// #504: a row of an older `agent.list` does not bring an older session back.
    #[tokio::test]
    async fn a_stale_list_row_does_not_change_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        host.agent_up("w:2", &agent_info("b", "idle", "1")).await;
        let row = |pane: &str, name: &str| {
            let mut info = agent_info(name, "idle", "1");
            info["pane_id"] = json!(pane);
            info
        };
        *fake.list.lock().unwrap() = vec![row("w:1", "a"), row("w:2", "b")];
        *fake.delay.lock().unwrap() = 500;
        let h = host.clone();
        let scan = tokio::spawn(async move { h.pane_shells().await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        host.agent_up("w:2", &agent_info("b", "idle", "2")).await;
        scan.await.unwrap().unwrap();
        assert_eq!(host.key_of("agent:h/s/b").session, "2");
    }

    /// #504: a new session in place (`/clear`) is a new `agent.up`, so a report sent for the
    /// old one is refused.
    #[tokio::test]
    async fn a_changed_session_opens_a_new_agent_up() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        host.agent_up("w:1", &agent_info("a", "idle", "1")).await;
        let session = || {
            host.view().unwrap().state.agents["agent:h/s/a"]
                .session
                .clone()
        };
        let before = session();
        let mut row = agent_info("a", "idle", "2");
        row["pane_id"] = json!("w:1");
        *fake.list.lock().unwrap() = vec![row];
        host.pane_shells().await.unwrap();
        assert_ne!(session(), before);
        // The fold hears it too: what was rung to the old conversation starts over.
        let log = std::fs::read_to_string(dir.path().join("spool.jsonl")).unwrap();
        assert!(log.contains("\"agent.cleared\""), "{log}");
        // The pane holds the new session too: its close is accepted.
        host.agent_down("w:1", "pane closed").await;
        let view = host.view().unwrap();
        assert!(!view.state.agents.contains_key("agent:h/s/a"));
    }

    /// Makes every write of this host fail (no hub, no spool), or stops doing so.
    fn break_writes(dir: &Path, broken: bool) {
        let spool = dir.join("spool.jsonl");
        if broken {
            let _ = std::fs::remove_file(&spool);
            std::fs::create_dir(&spool).unwrap();
        } else {
            std::fs::remove_dir(&spool).unwrap();
        }
    }

    /// #548: an `agent.up` that could not be written after a session change is written later.
    #[tokio::test]
    async fn a_session_change_is_published_even_if_the_first_write_fails() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        host.agent_up("w:1", &agent_info("a", "idle", "1")).await;
        let session = || {
            host.view().unwrap().state.agents["agent:h/s/a"]
                .session
                .clone()
        };
        let before = session();
        let mut row = agent_info("a", "idle", "2");
        row["pane_id"] = json!("w:1");
        *fake.list.lock().unwrap() = vec![row];
        break_writes(dir.path(), true);
        host.pane_shells().await.unwrap();
        break_writes(dir.path(), false);
        host.pane_shells().await.unwrap();
        assert_ne!(session(), before);
    }

    /// #548: the coordinator role moves while the screen is read: the old holder is not typed to.
    #[tokio::test]
    async fn a_queued_ring_is_not_typed_to_a_holder_that_handed_the_role_over() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", true)).await;
        let other = json!({ "name": "b", "agent": "claude", "agent_status": "blocked" });
        host.agent_up("w:2", &other).await;
        let mut told = tell("OK");
        let Known::MsgSent(m) = &mut told.body else {
            unreachable!()
        };
        m.to = COORDINATOR.into();
        for e in [coordinator_role("agent:h/s/a"), told] {
            host.replica
                .lock()
                .unwrap()
                .append(&e.into_event())
                .unwrap();
        }
        *fake.delay.lock().unwrap() = 1000;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| !fake.reads.lock().unwrap().is_empty()).await);
        let mut moved = coordinator_role("agent:h/s/b").into_event();
        moved.ts += chrono::Duration::seconds(1);
        host.replica.lock().unwrap().append(&moved).unwrap();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    /// #548: a queued retransmit is written down before it is typed, like a first ring.
    #[tokio::test]
    async fn a_queued_retransmit_is_saved_before_it_is_typed() {
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake) = host_with_delivered(dir.path(), "working", 30, 1, false).await;
        *fake.hangup.lock().unwrap() = true;
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let saved = std::fs::read_to_string(dir.path().join(UNSEEN)).unwrap();
        assert_ne!(saved, "{}");
    }

    /// #548: a report owed at a restart is still written.
    #[tokio::test]
    async fn an_owed_report_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = ringing(dir.path(), true).await;
        break_writes(dir.path(), true);
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(3000)).await;
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(500)).await;
        first.abort();
        let _ = first.await;
        break_writes(dir.path(), false);
        *fake.screen.lock().unwrap() = "> ".into();
        fake.set("idle").await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| !observed(&host).is_empty()).await);
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
    }

    /// #548: a list read before a sessionless replacement does not name the replacement.
    #[tokio::test]
    async fn a_row_older_than_a_restart_does_not_name_the_new_program() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        let asked = Instant::now();
        host.agent_down("w:1", "agent left the pane").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        let row = agent_info("a", "idle", "1");
        host.note_session("agent:h/s/a", "w:1", &row, asked);
        assert_eq!(host.key_of("agent:h/s/a").session, "");
    }

    /// #504: what was typed to the old holder of a role says nothing about the new one, whose
    /// report the fold alone accepts.
    #[tokio::test]
    async fn a_new_role_holder_is_rung_after_a_ring_to_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        let other = json!({ "name": "b", "agent": "claude", "agent_status": "blocked" });
        host.agent_up("w:2", &other).await;
        let mut told = tell("OK");
        let Known::MsgSent(m) = &mut told.body else {
            unreachable!()
        };
        m.to = COORDINATOR.into();
        for e in [coordinator_role("agent:h/s/a"), told] {
            host.replica
                .lock()
                .unwrap()
                .append(&e.into_event())
                .unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(3000)).await;
        fake.set("idle").await;
        host.agent_up(
            "w:2",
            &json!({ "name": "b", "agent": "claude", "agent_status": "idle" }),
        )
        .await;
        let mut moved = coordinator_role("agent:h/s/b").into_event();
        moved.ts += chrono::Duration::seconds(1);
        host.replica.lock().unwrap().append(&moved).unwrap();
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 2).await);
    }

    /// #548: an old report rung to the last holder still rings the next one, which no digest
    /// would tell.
    #[tokio::test]
    async fn a_stale_report_rings_the_next_holder_of_the_role() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", true)).await;
        let other = json!({ "name": "b", "agent": "claude", "agent_status": "working" });
        host.agent_up("w:2", &other).await;
        let mut told = tell("MERGED");
        told.ts -= chrono::Duration::hours(7);
        let Known::MsgSent(m) = &mut told.body else {
            unreachable!()
        };
        m.to = COORDINATOR.into();
        let id = told.id.clone();
        let mut rung = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::MsgDelivered(MsgDelivered {
                to: "agent:h/s/a".into(),
                observed: AgentState::Working,
                rung: None,
                attempts: Some(1),
                ack: true,
                session: None,
            }),
        )
        .re(&id);
        rung.ts = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut moved = coordinator_role("agent:h/s/b").into_event();
        moved.ts += chrono::Duration::seconds(1);
        for e in [
            coordinator_role("agent:h/s/a").into_event(),
            told.into_event(),
            rung.into_event(),
            moved,
        ] {
            host.replica.lock().unwrap().append(&e).unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
    }

    /// A queued ring herdr took without answering, on a host whose loop then runs `idle`.
    #[tokio::test]
    async fn a_ring_herdr_did_not_answer_for_is_not_typed_again() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        *fake.hangup.lock().unwrap() = true;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        first.abort();
        let _ = first.await;
        *fake.hangup.lock().unwrap() = false;
        fake.set("idle").await;
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed twice");
    }

    /// #504: a queued ring that cannot be written down first is not typed.
    #[tokio::test]
    async fn a_queued_ring_that_cannot_be_saved_is_not_typed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(format!(".{UNSEEN}.tmp"))).unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", true)).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 0);
        drop(host);
    }

    /// #504: a report owed for one program is not published as its replacement's.
    #[tokio::test]
    async fn an_owed_ring_is_not_written_for_a_replaced_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        let a = "agent:h/s/a";
        let mut ring = Ring {
            state: Delivery::Delivered {
                key: host.key_of(a),
                cycle: None,
                ring: MsgDelivered {
                    to: a.into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: None,
                },
                written: None,
            },
            ..Ring::default()
        };
        host.agent_down("w:1", "agent left the pane").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        host.write_ring(&mut ring, "t", "test").await;
        assert!(observed(&host).is_empty());
    }

    /// #504: a watcher of an older generation that finds its pane empty takes nobody down.
    #[tokio::test]
    async fn an_old_watch_does_not_take_a_newer_agent_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, old) = fake_host(dir.path(), "idle", "claude", ("> ", true)).await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        *fake.left.lock().unwrap() = true;
        host.watch("w:1", old).await.unwrap();
        assert!(host.panes.lock().unwrap().contains_key("w:1"));
    }

    /// Rings `a`, whose session herdr has not said, unseen; then herdr says `1`, then `2` (a
    /// replacement), before the loop passes again. `restart`: the host restarts in between.
    async fn unidentified_then_replaced(restart: bool) {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", false)).await;
        host.replica
            .lock()
            .unwrap()
            .append(&tell("OK").into_event())
            .unwrap();
        let first = tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        tokio::time::sleep(Duration::from_millis(3000)).await;
        if restart {
            first.abort();
            let _ = first.await;
        }
        fake.set("idle").await;
        for session in ["1", "2"] {
            let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle",
                "agent_session": { "value": session } });
            host.agent_up("w:1", &info).await;
        }
        if restart {
            tokio::spawn(host.clone().delivery_loop());
        }
        host.wake.notify_one();
        assert!(until(|| fake.prompts.lock().unwrap().len() == 2).await);
    }

    #[tokio::test]
    async fn an_unidentified_attempt_is_not_taken_over_by_a_later_session() {
        unidentified_then_replaced(false).await;
    }

    #[tokio::test]
    async fn an_unidentified_attempt_keeps_its_first_session_across_a_restart() {
        unidentified_then_replaced(true).await;
    }

    /// #504: the program is replaced while its ring is being confirmed: the old ring proves
    /// nothing about the new one, which is rung itself.
    #[tokio::test]
    async fn a_ring_confirmed_after_the_agent_restarted_is_not_its_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", true)).await;
        assert!(until(|| fake.prompts.lock().unwrap().len() == 1).await);
        host.agent_down("w:1", "agent left the pane").await;
        fake.set("idle").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        *fake.echo.lock().unwrap() = false;
        host.agent_up("w:1", &info).await;
        tokio::time::sleep(Duration::from_millis(3000)).await;
        assert!(observed(&host).is_empty(), "{:?}", observed(&host));
    }

    /// #504: the old coordinator's hook took the doorbell; the new holder never saw it.
    #[tokio::test]
    async fn a_mailbox_take_by_the_old_role_holder_is_not_a_delivery_to_the_new_one() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = fake_host(dir.path(), "working", "devin", ("> ", true)).await;
        let other = json!({ "name": "b", "agent": "devin", "agent_status": "working" });
        host.agent_up("w:2", &other).await;
        for e in [
            coordinator_role("agent:h/s/a").into_event(),
            relay_to_coordinator("ASK", "hi", chrono::Utc::now()),
        ] {
            host.replica.lock().unwrap().append(&e).unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(until(|| has_mail(dir.path())).await);
        let mailbox = crate::client::Paths {
            dir: dir.path().into(),
        }
        .mailbox("w:1", "a");
        assert!(take_mail(&mailbox).is_some(), "a's hook takes it");
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role("agent:h/s/b").into_event())
            .unwrap();
        host.wake.notify_one();
        let to_b = crate::client::Paths {
            dir: dir.path().into(),
        }
        .mailbox("w:2", "b");
        assert!(
            until(|| std::fs::read_dir(&to_b).is_ok_and(|d| d.count() > 0)).await,
            "posted to the new holder"
        );
        assert_eq!(delivered_count(&host), 0);
    }

    fn delivered_count(host: &Host) -> usize {
        types(host).iter().filter(|t| *t == "msg.delivered").count()
    }

    #[tokio::test]
    async fn an_unread_tell_is_retransmitted_after_its_backoff_and_a_read_one_never_is() {
        // Delivered 6 min ago, once: past the 5 min first backoff. Idle, so rung as a new turn.
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = host_with_delivered(dir.path(), "idle", 6, 1, false).await;
        for _ in 0..200 {
            if !fake.prompts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        fake.set("working").await;
        for _ in 0..200 {
            if delivered_count(&host) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let prompts = fake.prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        assert!(prompts[0].contains("agent-fleet read"), "{prompts:?}");
        assert_eq!(
            delivered_count(&host),
            2,
            "the retransmit is a second msg.delivered"
        );

        // Read: never retransmitted, however long ago it was delivered, busy or not.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake) = host_with_delivered(dir.path(), "working", 50, 1, true).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());

        // Rung MAX_RINGS times: left unread, never typed again.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake) = host_with_delivered(dir.path(), "idle", 120, MAX_RINGS, false).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());

        // Twice delivered, the last 6 min ago: the backoff is now 10 min, so not yet.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake) = host_with_delivered(dir.path(), "idle", 6, 2, false).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    /// #460: an agent stopped on its account cannot read; its unread tell is not typed again
    /// until it works.
    #[tokio::test]
    async fn an_agent_stopped_on_its_account_is_not_rung_again() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = host_with_delivered(dir.path(), "idle", 6, 1, false).await;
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
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_unmanaged_pane_is_never_re_rung() {
        // a is `agent.up` only — no spawn record, no role: its tell's first ring was the
        // named delivery; the fleet never re-rings it on its own.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake) =
            host_with_delivered_prog(dir.path(), "idle", 6, 1, false, "claude", false).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_busy_claude_agent_gets_an_unread_tell_retyped_though_its_old_ring_is_on_screen() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) = host_with_delivered(dir.path(), "working", 6, 1, false).await;
        for _ in 0..200 {
            if delivered_count(&host) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
        assert_eq!(delivered_count(&host), 2);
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
        let (host, fake, _) = host_on_fake(dir.path(), "idle").await;
        let delivered = || types(&host).contains(&"msg.delivered".to_string());
        for _ in 0..200 {
            if !fake.prompts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Prompted, but the agent has not turned working: no delivery may be claimed yet.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!delivered(), "delivered before working was observed");
        fake.set("working").await;
        for _ in 0..200 {
            if delivered() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let t = types(&host);
        let working = t
            .iter()
            .position(|t| t == "agent.state")
            .expect("working logged");
        let delivered = t
            .iter()
            .position(|t| t == "msg.delivered")
            .expect("delivered");
        assert!(working < delivered, "{t:?}");
        let prompts = fake.prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 1);
        assert!(
            prompts[0].starts_with("[agent-fleet lead→a] FYI x: hi"),
            "{prompts:?}"
        );
    }

    #[tokio::test]
    async fn a_status_report_that_waited_out_a_reconnect_goes_to_the_coordinator_in_a_digest() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake_msg(dir.path(), "idle", "MERGED", 20).await;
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
        assert!(
            fake.prompts.lock().unwrap().is_empty(),
            "a 20 h old MERGED rang"
        );
        assert!(
            !types(&host).contains(&"msg.delivered".to_string()),
            "nothing is closed unrung"
        );
    }

    #[tokio::test]
    async fn an_expired_tell_goes_to_the_coordinator_once_and_is_never_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake_msg(dir.path(), "idle", "ASK", 25).await;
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
        assert!(
            fake.prompts.lock().unwrap().is_empty(),
            "an expired tell is never rung"
        );
        let view = host.view().unwrap();
        assert!(
            view.state.msgs().values().all(|m| m.kind == "DEADLETTER"),
            "the original is closed"
        );
        // A replay of the same hand-over is the same event: the hub keeps one.
        let orig = got[0].re.clone().unwrap();
        assert_eq!(dead_letter_id(&[orig]), got[0].id);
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

    /// Rings a `done` codex pane whose hook has reported a prompt before; the ring draws a
    /// `working` blip, then `prompted` says whether codex reports the turn. The recorded
    /// `observed` state of the delivery.
    async fn ring_codex(dir: &Path, prompted: bool) -> (Arc<Host>, Vec<AgentState>) {
        let (host, fake, _) = fake_host(dir, "done", "codex", ("> ", false)).await;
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
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        for _ in 0..200 {
            if !fake.prompts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        fake.set("working").await;
        if prompted {
            host.replica
                .lock()
                .unwrap()
                .append(&codex_signal("prompt", chrono::Duration::zero()))
                .unwrap();
        }
        fake.set("done").await;
        for _ in 0..200 {
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let got = observed(&host);
        (host, got)
    }

    #[tokio::test]
    async fn a_codex_ring_without_its_prompt_signal_is_recorded_as_seen_done() {
        // #349: a wedged codex pane flips `working` for a second at each ring and takes no
        // turn. Its hook's `prompt` is the proof; without it the record says what was seen.
        let dir = tempfile::tempdir().unwrap();
        let (host, got) = ring_codex(dir.path(), false).await;
        assert_eq!(got, vec![AgentState::Done]);
        assert_eq!(host.n.ring_failures.load(Ordering::Relaxed), 1);
        // Still an acked delivery: unread, retransmitted on the usual backoff.
        assert_eq!(host.view().unwrap().state.unread().len(), 1);
        let dir = tempfile::tempdir().unwrap();
        let (host, got) = ring_codex(dir.path(), true).await;
        assert_eq!(got, vec![AgentState::Working]);
        assert_eq!(host.n.ring_failures.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn another_programs_old_prompt_proves_no_hook_for_the_agent_now_in_the_pane() {
        // A pane's name outlives a program swapped in it: claude's prompts under the name say
        // nothing of the codex now there, so herdr's `working` stays the proof.
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "done", "codex", ("> ", false)).await;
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
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        for _ in 0..200 {
            if !fake.prompts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        fake.set("working").await;
        for _ in 0..200 {
            if delivered_count(&host) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(observed(&host), vec![AgentState::Working]);
        assert_eq!(host.n.ring_failures.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_busy_claude_agent_gets_the_tell_queued() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake_msg(dir.path(), "working", "OK", 0).await;
        for _ in 0..200 {
            if types(&host).contains(&"msg.delivered".to_string()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
        assert!(types(&host).contains(&"msg.delivered".to_string()));
    }

    const DIALOG: &str = "Bash command\n  rm -rf build\n\nDo you want to proceed?\n❯ 1. Yes\n  2. No, and tell Claude what to do differently\n\nEsc to cancel";

    #[test]
    fn dialog_open_sees_a_permission_menu_and_not_prose() {
        assert!(crate::stuck::dialog_open(DIALOG));
        assert!(crate::stuck::dialog_open("Which?\n❯ 1. A\n  2. B"));
        assert!(!crate::stuck::dialog_open(
            "⏺ I will ask: Do you want to proceed? later\n\n────────────\n❯ \n────────────"
        ));
        let old = format!("{DIALOG}{}", "\nfiller".repeat(40));
        assert!(
            !crate::stuck::dialog_open(&old),
            "a dialog scrolled far up is history"
        );
    }

    #[tokio::test]
    async fn a_busy_claude_agents_screen_is_read_by_pane_not_by_name() {
        // A name can be missing or shared across herdr sessions; the pane is the one agent.
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", true)).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        let reads = fake.reads.lock().unwrap().clone();
        assert!(!reads.is_empty(), "the screen was read");
        assert!(reads.iter().all(|t| t == "w:1"), "{reads:?}");
    }

    #[tokio::test]
    async fn a_busy_claude_agent_on_a_dialog_is_not_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", (DIALOG, true)).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(
            fake.prompts.lock().unwrap().is_empty(),
            "typed over a dialog"
        );
        assert!(!types(&host).contains(&"msg.delivered".to_string()));
    }

    #[tokio::test]
    async fn a_queued_ring_that_never_shows_in_the_input_is_left_undelivered() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", false)).await;
        tokio::time::sleep(Duration::from_millis(3000)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "it was typed once");
        assert!(!types(&host).contains(&"msg.delivered".to_string()));
    }

    #[tokio::test]
    async fn an_unseen_queued_ring_is_never_typed_twice_and_is_acked_once_seen() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", false)).await;
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed once");
        assert!(!types(&host).contains(&"msg.delivered".to_string()));
        // Past RETRY_AFTER, still unseen: no second typing.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "never typed twice");
        // The text turns up on the screen (a slow redraw): acknowledged without typing again.
        let typed = fake.prompts.lock().unwrap()[0].clone();
        *fake.screen.lock().unwrap() = format!("> {typed}");
        for _ in 0..200 {
            if types(&host).contains(&"msg.delivered".to_string()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(types(&host).contains(&"msg.delivered".to_string()));
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_unseen_queued_ring_is_not_typed_again_when_the_agent_turns_idle() {
        let dir = tempfile::tempdir().unwrap();
        let (_host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "claude", ("> ", false)).await;
        tokio::time::sleep(Duration::from_millis(3000)).await;
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
        fake.set("idle").await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(
            fake.prompts.lock().unwrap().len(),
            1,
            "typed again after idle"
        );
    }

    #[tokio::test]
    async fn a_screen_verdict_from_a_state_herdr_has_left_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", ("", false)).await;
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

    /// A Devin screen with `above` over its input box holding `input`.
    fn devin_screen(above: &str, input: &str) -> String {
        let r = "─".repeat(60);
        format!(
            "{above}\n{r}\n❭ {input}\n{r}\nSWE-2.1 Medium · bypass   Context: 1k / 262k tokens (1%)\n"
        )
    }

    #[tokio::test]
    async fn a_devin_herdr_calls_working_is_blocked_at_a_rate_limit_then_rung_at_its_prompt() {
        // #310: herdr keeps a Devin pane `working` after a rate-limit notice. The screen decides.
        let dir = tempfile::tempdir().unwrap();
        let reset = (chrono::Utc::now() + chrono::Duration::minutes(10)).format("%H:%M");
        let limited = devin_screen(
            &format!(
                " ▲ Something went wrong\n   Reached free model rate limit. Your limit will reset in 10 minutes (at {reset} UTC). Send a message to retry\n"
            ),
            "Ask Devin to build features",
        );
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", (&limited, false)).await;
        let state = |h: &Arc<Host>| h.view().unwrap().state.agents["agent:h/s/a"].state;
        host.program_screens(&host.view().unwrap().state).await;
        assert_eq!(state(&host), AgentState::Blocked);
        let v = host.view().unwrap();
        let sig = &v.state.episodes["agent:h/s/a"];
        assert!(matches!(
            sig.cause,
            crate::state::EpisodeCause::RateLimit { .. }
        ));
        assert!(sig.detail.contains(&format!("at {reset} UTC")), "{sig:?}");
        // Once per episode: the next pass adds no second signal.
        host.program_screens(&host.view().unwrap().state).await;
        let n = |h: &Arc<Host>| types(h).iter().filter(|t| *t == "agent.signal").count();
        assert_eq!(n(&host), 1);
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            fake.prompts.lock().unwrap().is_empty(),
            "not typed while limited"
        );
        // The limit lifted: the pane waits at its prompt, herdr still says working.
        *fake.screen.lock().unwrap() = devin_screen(" ✓ Ran a.sh", "Ask Devin to build features");
        host.program_screens(&host.view().unwrap().state).await;
        assert_eq!(state(&host), AgentState::Idle);
        host.wake.notify_one();
        assert!(
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "rung at its prompt"
        );
    }

    #[tokio::test]
    async fn a_codex_herdr_calls_done_is_blocked_on_quota_at_its_usage_limit() {
        // #335: herdr calls a Codex pane at its usage-limit notice `done`. The screen decides.
        let dir = tempfile::tempdir().unwrap();
        // A clock time drops the seconds: 5 minutes past 2 h keeps the countdown in 12x minutes
        // wherever in the minute the test runs and however long it takes (#387).
        let at = (chrono::Local::now() + chrono::Duration::minutes(125)).format("%-I:%M %p");
        let limited = format!(
            "› TASK 7: go\n\n\n■ You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again at {at}.\n\n\n› Ask Codex to do anything\n\n  gpt medium · ~/w/x-1 · Ready · 5h 0% left\n  ← for agents · ? for shortcuts\n"
        );
        let (host, fake, _) = fake_host(dir.path(), "done", "codex", (&limited, false)).await;
        let state = |h: &Arc<Host>| h.view().unwrap().state.agents["agent:h/s/a"].state;
        host.program_screens(&host.view().unwrap().state).await;
        assert_eq!(state(&host), AgentState::Blocked);
        let v = host.view().unwrap();
        let sig = &v.state.episodes["agent:h/s/a"];
        assert_eq!(
            (
                sig.cause.kind(),
                sig.program.as_ref().map(|p| p.name.as_str())
            ),
            (crate::event::StuckCause::Quota, Some("codex"))
        );
        let detail = sig.detail.as_str();
        assert!(detail.starts_with("usage limit resets in 12"), "{detail}");
        assert_eq!(
            crate::stuck::retry_in(detail).map(|d| d.num_minutes() / 10),
            Some(12),
            "the quota cause reads its reset back: {detail}"
        );
        // Once per episode.
        host.program_screens(&host.view().unwrap().state).await;
        let n = types(&host).iter().filter(|t| *t == "agent.signal").count();
        assert_eq!(n, 1);
        // A tell that arrives now waits: the pane is blocked, not idle.
        host.replica
            .lock()
            .unwrap()
            .append(&tell("TASK").into_event())
            .unwrap();
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            fake.prompts.lock().unwrap().is_empty(),
            "not typed at its limit"
        );
    }

    #[tokio::test]
    async fn a_devin_countdown_without_a_clock_time_lifts_at_the_recorded_reset() {
        // A countdown re-read each pass moves with the clock: the episode's signal fixes it.
        let dir = tempfile::tempdir().unwrap();
        let screen = devin_screen(
            " ▲ Something went wrong\n   Reached free model rate limit. Your limit will reset in 10 minutes. Send a message to retry\n",
            "Ask Devin to build features",
        );
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", (&screen, false)).await;
        let mut s = host.view().unwrap().state.clone();
        let ago = |m| chrono::Utc::now() - chrono::Duration::minutes(m);
        s.agents.get_mut("agent:h/s/a").unwrap().worked = Some(ago(20));
        s.episodes.insert(
            "agent:h/s/a".into(),
            crate::state::signalled(
                "rate_limit",
                Some("rate limit resets in 10 minutes"),
                "devin",
                ago(11),
            )
            .unwrap(),
        );
        host.program_screens(&s).await;
        let v = host.view().unwrap();
        assert_eq!(v.state.agents["agent:h/s/a"].state, AgentState::Idle);
        assert_eq!(
            types(&host).iter().filter(|t| *t == "agent.signal").count(),
            0 // the recorded one stands
        );
        host.wake.notify_one();
        assert!(
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "rung at its prompt"
        );
    }

    #[tokio::test]
    async fn a_doorbell_in_a_devin_transcript_is_delivered_once_with_no_working_seen() {
        // herdr stays `working`, so no state change ever proves the ring: the screen does.
        let dir = tempfile::tempdir().unwrap();
        let idle = devin_screen(" ✓ Ran a.sh", "Ask Devin to build features");
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", (&idle, true)).await;
        host.program_screens(&host.view().unwrap().state).await;
        host.wake.notify_one();
        let delivered = || types(&host).contains(&"msg.delivered".to_string());
        let mut ok = false;
        for _ in 0..300 {
            if delivered() {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ok, "delivered off the transcript");
        assert_eq!(fake.prompts.lock().unwrap().len(), 1, "typed once");
    }

    #[tokio::test]
    async fn a_busy_agent_is_not_rung() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 1, "devin", ("> ", true)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(fake.prompts.lock().unwrap().is_empty());
        assert!(!types(&host).contains(&"msg.delivered".to_string()));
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
    async fn a_busy_agent_that_cannot_queue_gets_the_tell_at_its_next_tool_call() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", ("> ", true)).await;
        let mailbox = crate::client::Paths {
            dir: dir.path().into(),
        }
        .mailbox("w:1", "a");
        let posted = || std::fs::read_dir(&mailbox).is_ok_and(|d| d.count() > 0);
        assert!(until(posted).await, "posted to the pane's mailbox");
        assert!(fake.prompts.lock().unwrap().is_empty(), "never typed");
        assert_eq!(delivered_count(&host), 0, "not delivered until taken");
        // `hook mail` at the agent's next tool call takes it: that is the delivery.
        let got = take_mail(&mailbox).unwrap();
        assert!(
            got.contains("[agent-fleet lead→a] OK x: hi") && got.contains("ack: agent-fleet read"),
            "{got}"
        );
        assert!(take_mail(&mailbox).is_none(), "taken once");
        host.wake.notify_one();
        assert!(until(|| delivered_count(&host) == 1).await);
        tokio::time::sleep(Duration::from_millis(100)).await;
        host.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(delivered_count(&host), 1, "delivered once");
        assert!(take_mail(&mailbox).is_none(), "never posted again");
        assert!(fake.prompts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_mailbox_tell_not_taken_is_rung_once_the_agent_turns_idle() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", ("> ", true)).await;
        let mailbox = crate::client::Paths {
            dir: dir.path().into(),
        }
        .mailbox("w:1", "a");
        assert!(until(|| std::fs::read_dir(&mailbox).is_ok_and(|d| d.count() > 0)).await);
        fake.set("idle").await;
        host.wake.notify_one();
        assert!(
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "rung"
        );
        assert!(take_mail(&mailbox).is_none(), "taken back from the mailbox");
        assert_eq!(fake.prompts.lock().unwrap().len(), 1);
    }

    fn mail_of(dir: &Path) -> PathBuf {
        crate::client::Paths { dir: dir.into() }.mailbox("w:1", "a")
    }
    fn has_mail(dir: &Path) -> bool {
        std::fs::read_dir(mail_of(dir)).is_ok_and(|d| d.count() > 0)
    }

    #[tokio::test]
    async fn a_retransmit_to_a_working_devin_goes_through_its_mailbox_once_per_step() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake) =
            host_with_delivered_prog(dir.path(), "working", 6, 1, false, "devin", true).await;
        assert!(
            until(|| has_mail(dir.path())).await,
            "the retransmit is posted"
        );
        assert!(take_mail(&mail_of(dir.path())).is_some());
        host.wake.notify_one();
        assert!(until(|| delivered_count(&host) == 2).await);
        for _ in 0..2 {
            host.wake.notify_one();
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        assert_eq!(delivered_count(&host), 2, "one delivery for the step");
        assert!(take_mail(&mail_of(dir.path())).is_none(), "posted once");
        assert!(fake.prompts.lock().unwrap().is_empty(), "never typed");
    }

    #[tokio::test]
    async fn a_mailbox_tell_is_taken_back_when_the_agent_blocks_or_reads_it() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) =
            host_on_fake_prog(dir.path(), "working", "OK", 0, "devin", ("> ", true)).await;
        assert!(until(|| has_mail(dir.path())).await);
        // Blocked on a dialog: taken back, nothing typed; working again, posted again.
        fake.set("blocked").await;
        host.wake.notify_one();
        assert!(until(|| !has_mail(dir.path())).await, "taken back");
        assert!(fake.prompts.lock().unwrap().is_empty() && delivered_count(&host) == 0);
        fake.set("working").await;
        host.wake.notify_one();
        assert!(until(|| has_mail(dir.path())).await, "posted again");
        // Read meanwhile (`agent-fleet read`): gone from the mailbox, never handed over.
        let id = host
            .view()
            .unwrap()
            .state
            .msgs()
            .keys()
            .next()
            .unwrap()
            .clone();
        let read = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::MsgRead(MsgRead {}),
        )
        .re(&id)
        .into_event();
        host.replica.lock().unwrap().append(&read).unwrap();
        host.wake.notify_one();
        assert!(until(|| !has_mail(dir.path())).await, "removed once read");
        assert_eq!(delivered_count(&host), 0);
    }

    #[tokio::test]
    async fn a_doorbell_a_previous_run_left_is_cleared_at_start() {
        let dir = tempfile::tempdir().unwrap();
        let stale = crate::client::Paths {
            dir: dir.path().into(),
        }
        .mailbox("w:9", "gone");
        std::fs::create_dir_all(&stale).unwrap();
        std::fs::write(stale.join("01OLD"), "old ring").unwrap();
        let (_host, _fake, _) =
            host_on_fake_prog(dir.path(), "idle", "OK", 0, "devin", ("> ", true)).await;
        assert!(until(|| !stale.join("01OLD").exists()).await);
    }

    #[tokio::test]
    async fn an_unread_tell_goes_back_to_its_sender_once_and_stays_queued() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = fake_host(dir.path(), "idle", "devin", ("> ", true)).await;
        let lead = json!({ "name": "lead", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:2", &lead).await;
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
                session: None,
            }))
            .re(&msg.id)
            .into_event();
        delivered.ts -= chrono::Duration::minutes(11);
        host.replica.lock().unwrap().append(&delivered).unwrap();
        tokio::spawn(host.clone().delivery_loop());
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
    }

    #[tokio::test]
    async fn hook_mail_hands_its_own_agent_its_mail_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let (_host, _fake, _) = fake_host(dir.path(), "working", "devin", ("> ", true)).await;
        let paths = crate::client::Paths {
            dir: dir.path().into(),
        };
        let post = |name: &str, id: &str| {
            post_mail(
                &paths.mailbox("w:1", name).join(id),
                &format!("ring for {name}"),
            )
            .unwrap()
        };
        let sock = dir.path().join("herdr.sock").to_string_lossy().to_string();
        let env = |extra: &'static [(&'static str, &'static str)]| {
            let sock = sock.clone();
            move |k: &str| {
                let base = [("HERDR_ENV", "1"), ("HERDR_PANE_ID", "w:1")];
                if k == "HERDR_SOCKET_PATH" {
                    return Some(sock.clone());
                }
                base.iter()
                    .chain(extra)
                    .rev()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        assert!(mail_hook(&paths, env(&[])).await.is_none(), "no mail");
        // The pane's previous agent's mail is not this one's (herdr names it `a`).
        post("b", "01B");
        assert!(mail_hook(&paths, env(&[])).await.is_none());
        post("a", "01A");
        assert!(
            mail_hook(&paths, env(&[("HERDR_ENV", "0")]))
                .await
                .is_none()
        );
        assert!(
            mail_hook(&paths, env(&[("CLAUDECODE", "1")]))
                .await
                .is_none()
        );
        let out: Value = serde_json::from_str(&mail_hook(&paths, env(&[])).await.unwrap()).unwrap();
        assert_eq!(out["hookSpecificOutput"]["hookEventName"], "PostToolUse");
        let text = out["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap();
        assert!(
            text.contains("ring for a") && !text.contains("ring for b"),
            "{text}"
        );
        assert!(paths.mailbox("w:1", "b").join("01B").exists());
    }

    #[test]
    fn take_mail_hands_over_each_doorbell_once_oldest_first() {
        let dir = tempfile::tempdir().unwrap();
        let mailbox = dir.path().join("w_1");
        assert!(take_mail(&mailbox).is_none(), "no mailbox, no mail");
        std::fs::create_dir_all(&mailbox).unwrap();
        std::fs::write(mailbox.join("01B"), "second").unwrap();
        std::fs::write(mailbox.join("01A"), "first").unwrap();
        std::fs::write(mailbox.join(".01C.tmp"), "half written").unwrap();
        let got = take_mail(&mailbox).unwrap();
        assert!(got.contains("agent-fleet read"), "{got}");
        assert!(got.find("first").unwrap() < got.find("second").unwrap());
        assert!(!got.contains("half written"));
        assert!(take_mail(&mailbox).is_none());
    }

    #[test]
    fn this_repository_wires_the_agent_hooks_for_an_agent_working_in_it() {
        // Devin CLI and Claude Code read hooks from the project's .claude/settings.json:
        // without these, a devin here gets no tell until its turn ends (#561), a claude none
        // mid-turn, and neither has the kill and herdr guard (#583). docs/GUIDE.md's strings.
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/.claude/settings.json");
        let text = std::fs::read_to_string(path).expect(path);
        let v: Value = serde_json::from_str(&text).expect(path);
        for (event, matcher, command) in [
            ("PostToolUse", None, "agent-fleet hook mail || true"),
            ("PostToolUse", None, "agent-fleet hook unread || true"),
            (
                "PreToolUse",
                Some("Bash|exec"),
                "command -v agent-fleet >/dev/null 2>&1 || exit 0; agent-fleet hook bash",
            ),
        ] {
            let wired = v["hooks"][event]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|m| m["matcher"].as_str() == matcher)
                .flat_map(|m| m["hooks"].as_array().into_iter().flatten())
                .any(|h| h["type"] == "command" && h["command"] == command);
            assert!(wired, "{path}: no {event} {matcher:?} `{command}`");
            // A hook this binary cannot parse exits 2, and a PreToolUse exit 2 blocks the tool.
            let call = command
                .split([';', '|'])
                .find(|c| c.contains("agent-fleet hook"));
            let argv = call.expect(command).split_whitespace();
            assert!(
                <crate::Cli as clap::Parser>::try_parse_from(argv).is_ok(),
                "`{command}` does not parse"
            );
        }
    }

    #[tokio::test]
    async fn a_newer_agent_in_the_pane_retires_the_old_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, old) = host_on_fake(dir.path(), "working").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "working" });
        let new = host.agent_up("w:1", &info).await;
        assert!(new > old);
        assert!(!host.current("w:1", old) && host.current("w:1", new));
    }

    /// #455: the sweep's orphan step publishes the ORPHAN tell from the replica, once.
    #[tokio::test]
    async fn the_orphan_step_tells_the_coordinator_once() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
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
                herdr: true,
            }),
        )
        .into_event();
        tree.ts = now - chrono::Duration::hours(25);
        host.replica.lock().unwrap().append(&tree).unwrap();
        let orphans = |host: &Host| {
            host.view()
                .unwrap()
                .events
                .iter()
                .filter(|e| matches!(&e.body, Body::Known(Known::MsgSent(m)) if m.kind == "ORPHAN"))
                .count()
        };
        crate::watch::tell_orphans(&host, now).await;
        assert_eq!(orphans(&host), 1);
        crate::watch::tell_orphans(&host, now).await;
        assert_eq!(orphans(&host), 1, "told once");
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
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let session = host.view().unwrap().state.agents["agent:h/s/a"]
            .session
            .clone();
        assert!(!session.is_empty());
        let last = |host: &Host| host.replica.lock().unwrap().all().unwrap().pop().unwrap();
        let epoch = host.panes.lock().unwrap()["w:1"].epoch();
        host.observe("w:1", epoch, AgentState::Working).await;
        match last(&host).body {
            Body::Known(Known::AgentState(d)) => assert_eq!(d.session.as_deref(), Some(&*session)),
            b => panic!("{b:?}"),
        }
        host.agent_down("w:1", "agent left the pane").await;
        match last(&host).body {
            Body::Known(Known::AgentDown(d)) => assert_eq!(d.session.as_deref(), Some(&*session)),
            b => panic!("{b:?}"),
        }
    }

    /// #455: an agent this host let go of in the pane is born again, even while the hub has
    /// it up there (its `agent.down` still in flight).
    #[tokio::test]
    async fn an_agent_back_in_a_pane_this_host_let_go_is_born_again() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let hub = host.view().unwrap().state.clone();
        host.panes.lock().unwrap().remove("w:1");
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "working" });
        host.agent_listed("w:1", &info, Some(&hub), Instant::now())
            .await;
        assert_eq!(types(&host).last().unwrap(), "agent.up");
    }

    /// #455: a re-listing is the heartbeat of the session the hub itself has for the agent in
    /// that pane. The hub lacking the agent (its log replaced, an `agent.up` refused) or its
    /// session, an unknown hub, another program, another pane, or a detection: a birth.
    #[tokio::test]
    async fn a_relisted_agent_is_seen_in_the_hubs_session_not_born_again() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let hub = host.view().unwrap().state.clone();
        let session = hub.agents["agent:h/s/a"].session.clone();
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "working" });
        host.agent_listed("w:1", &info, Some(&hub), Instant::now())
            .await;
        assert_eq!(types(&host).last().unwrap(), "agent.seen");
        let s = host.view().unwrap().state.clone();
        assert_eq!(s.agents["agent:h/s/a"].session, session);
        assert_eq!(s.agents["agent:h/s/a"].state, AgentState::Working);
        let mut no_session = hub.clone();
        no_session
            .agents
            .get_mut("agent:h/s/a")
            .unwrap()
            .session
            .clear();
        let codex = json!({ "name": "a", "agent": "codex", "agent_status": "idle" });
        for (why, pane, info, hub) in [
            ("the hub lost it", "w:1", &info, Some(&State::default())),
            ("an older build's state", "w:1", &info, Some(&no_session)),
            ("no word from the hub", "w:1", &info, None),
            ("another program", "w:1", &codex, Some(&hub)),
            ("another pane", "w:2", &info, Some(&hub)),
        ] {
            let before = types(&host).len();
            host.agent_listed(pane, info, hub, Instant::now()).await;
            let t = types(&host);
            assert_eq!(t[before..], ["agent.up"], "{why}");
        }
        // A detection (`agent_up`) is always a birth.
        host.agent_up("w:1", &info).await;
        assert_eq!(types(&host).last().unwrap(), "agent.up");
    }

    /// An `agent.up` of `a` this host did not write, newer than any it will.
    fn replacement(host: &Host, pane: &str) -> Event {
        let mut e = host
            .presence(Known::AgentUp(AgentUp {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some(pane.into()),
            }))
            .into_event();
        e.id = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ".into();
        e
    }

    fn up_session(host: &Host) -> Option<String> {
        host.view()
            .unwrap()
            .state
            .agents
            .get("agent:h/s/a")
            .map(|a| a.session.clone())
    }

    /// #502: a clock stepped back would mint an `agent.up` older than the session the id has. The
    /// birth is numbered after it, so the fold takes it and the pane speaks for it.
    #[tokio::test]
    async fn a_birth_under_a_stepped_back_clock_still_takes_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let mut ahead = replacement(&host, "w:1");
        ahead.id = ulid::Ulid::from_parts((1 << 48) - 1, 1).to_string();
        host.replica.lock().unwrap().append(&ahead).unwrap();
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.born_again("w:1", &info).await;
        let session = up_session(&host).unwrap();
        assert!(older(&ahead.id, &session), "{session}");
        assert_eq!(host.panes.read().running("w:1").unwrap().session, session);
    }

    /// A pane that vanishes is taken down for its own incarnation only:
    /// never for the replacement the fold has up elsewhere.
    #[tokio::test]
    async fn a_gone_pane_does_not_take_the_replacement_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "idle").await;
        let newer = replacement(&host, "w:8");
        host.replica.lock().unwrap().append(&newer).unwrap();
        fake.list.lock().unwrap().clear();
        host.inventory().await.unwrap();
        assert_eq!(up_session(&host).as_deref(), Some(newer.id.as_str()));
    }

    /// A birth that could not be written leaves the pane speaking for the session it had.
    #[tokio::test]
    async fn an_unwritten_birth_keeps_the_panes_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let before = up_session(&host).unwrap();
        host.panes.lock().unwrap().remove("w:1");
        let spool = dir.path().join("spool.jsonl");
        let _ = std::fs::remove_file(&spool);
        std::fs::create_dir(&spool).unwrap();
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        assert_eq!(host.panes.read().running("w:1").unwrap().session, before);
    }

    /// The sample names the pane's session: the hub folds it, and a late sample of an older
    /// session is refused (#502).
    #[tokio::test]
    async fn a_usage_sample_names_the_panes_session() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "idle").await;
        *fake.list.lock().unwrap() = vec![json!({ "pane_id": "w:1", "agent": "claude",
            "agent_status": "idle", "cwd": "/w/old" })];
        fake.shell_pids
            .lock()
            .unwrap()
            .insert("w:1".into(), u64::from(u32::MAX));
        let session = host.panes.read().running("w:1").unwrap().session.clone();
        host.scan_once(
            &mut HashMap::new(),
            &mut Default::default(),
            &mut Default::default(),
            &mut Sweeps::load(dir.path()),
        )
        .await
        .unwrap();
        let events = host.replica.lock().unwrap().all().unwrap();
        let usage = events
            .iter()
            .rev()
            .find_map(|e| match &e.body {
                Body::Known(Known::AgentUsage(u)) => Some(u),
                _ => None,
            })
            .expect("a usage sample");
        assert_eq!(usage.session.as_deref(), Some(session.as_str()));
    }

    #[tokio::test]
    async fn a_replacement_during_a_scan_gets_none_of_the_old_sample() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "idle").await;
        *fake.list.lock().unwrap() = vec![json!({ "pane_id": "w:1", "agent": "claude",
            "agent_status": "idle", "cwd": "/w/old" })];
        fake.shell_pids
            .lock()
            .unwrap()
            .insert("w:1".into(), u64::from(u32::MAX));
        let h = host.clone();
        let path = dir.path().to_path_buf();
        let scan = tokio::spawn(async move {
            h.scan_once(
                &mut HashMap::new(),
                &mut Default::default(),
                &mut Default::default(),
                &mut Sweeps::load(&path),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        scan.await.unwrap().unwrap();
        let events = host.replica.lock().unwrap().all().unwrap();
        assert!(
            !events
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::AgentUsage(_)))),
            "a sample across the replacement is nobody's"
        );
    }

    /// What the pane reports after a sighting is of the hub's session, so the fold takes it.
    #[tokio::test]
    async fn a_relisted_panes_reports_land() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let hub = host.view().unwrap().state.clone();
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        let epoch = host
            .agent_listed("w:1", &info, Some(&hub), Instant::now())
            .await;
        host.observe("w:1", epoch, AgentState::Working).await;
        let state = host.view().unwrap().state.agents["agent:h/s/a"].state;
        assert_eq!(state, AgentState::Working);
        host.agent_down("w:1", "pane closed").await;
        assert_eq!(up_session(&host), None);
    }

    /// A rename in one pane takes down that pane's incarnation of the old name, not a newer one.
    #[tokio::test]
    async fn a_rename_does_not_down_a_newer_incarnation_of_the_old_name() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "idle").await;
        let newer = replacement(&host, "w:8");
        host.replica.lock().unwrap().append(&newer).unwrap();
        let info = json!({ "name": "b", "agent": "claude", "agent_status": "idle" });
        host.adopted("w:1", &info).await;
        assert_eq!(up_session(&host).as_deref(), Some(newer.id.as_str()));
    }

    /// #455: a re-listing is the heartbeat of the session the hub itself has for the agent in
    /// that pane. The hub lacking the agent (its log replaced, an `agent.up` refused) or its
    /// session, an unknown hub, another program, another pane, or a detection: a birth.
    #[tokio::test]
    async fn closing_an_old_pane_does_not_down_the_agent_alive_in_a_new_one() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:2", &info).await; // the same agent, now in another pane
        host.agent_down("w:1", "gone from herdr").await;
        assert!(
            !types(&host).contains(&"agent.down".to_string()),
            "{:?}",
            types(&host)
        );
        host.agent_down("w:2", "pane closed").await;
        assert!(types(&host).contains(&"agent.down".to_string()));
    }

    /// #402: the agent left before the watch subscribed; the catch-up read finds the named pane
    /// at its shell, which is no idle agent.
    #[tokio::test]
    async fn a_watch_that_finds_the_pane_at_its_shell_takes_the_agent_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, epoch) = host_on_fake(dir.path(), "idle").await;
        *fake.left.lock().unwrap() = true;
        // Bounded: without the fix the watch waits on its subscription forever.
        tokio::time::timeout(Duration::from_secs(5), host.watch("w:1", epoch))
            .await
            .expect("the watch returns once it finds the pane at its shell")
            .unwrap();
        assert!(types(&host).contains(&"agent.down".to_string()));
        assert!(
            matches!(
                host.panes.lock().unwrap().get("w:1"),
                Some(Pane::Left { .. })
            ),
            "the shell stays known, with no agent running in it"
        );
    }

    /// #201: herdr drops an agent's name when the agent restarts in its pane; the host used to
    /// log the next one as the pane id (`agent:h/s/w:1`), a different agent with no record.
    #[tokio::test]
    async fn a_restart_in_the_pane_keeps_the_agents_name_and_logs_the_rule() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        host.agent_down("w:1", "agent left the pane").await;
        let nameless = json!({ "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &nameless).await;
        assert!(
            host.panes
                .lock()
                .unwrap()
                .get("w:1")
                .is_some_and(|l| l.agent() == "agent:h/s/a")
        );
        let renamed: Vec<_> = host
            .replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::AgentRenamed(r)) => Some(r),
                _ => None,
            })
            .collect();
        assert_eq!(renamed.len(), 1, "{renamed:?}");
        assert_eq!(
            (renamed[0].agent.as_str(), renamed[0].rule.as_str()),
            ("agent:h/s/a", "pane-name-memory")
        );
        // herdr gets its name back, so `herdr agent list` and the fleet agree
        assert_eq!(*fake.renames.lock().unwrap(), [("w:1".into(), "a".into())]);
    }

    #[tokio::test]
    async fn a_closed_pane_forgets_its_name_and_an_unnamed_pane_never_had_one() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        host.agent_down("w:1", "pane closed").await;
        let nameless = json!({ "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &nameless).await;
        host.agent_up("w:9", &nameless).await;
        let panes = host.panes.lock().unwrap();
        assert_eq!(panes["w:1"].agent(), "agent:h/s/w:1");
        assert_eq!(panes["w:9"].agent(), "agent:h/s/w:9");
        assert!(fake.renames.lock().unwrap().is_empty());
        assert!(!types(&host).contains(&"agent.renamed".to_string()));
    }

    /// herdr 0.9.5's `agent.list` entry for a claude it restored after a restart: running, with
    /// its session, and no `name` (#404). Verbatim but for the paths, titles and ids.
    const RESTORED: &str = r#"{"agent":"claude","agent_session":{"agent":"claude","kind":"id","source":"herdr:claude","value":"00000000-0000-4000-8000-000000000404"},"agent_status":"idle","cwd":"…","focused":false,"foreground_cwd":"…","pane_id":"w:7","revision":3,"state_change_seq":12,"tab_id":"w:t7","terminal_id":"term_0","terminal_title":"…","terminal_title_stripped":"…","workspace_id":"w"}"#;
    /// The same pane back at its shell: no `agent` key, the last session kept (herdr 0.9.5).
    const RESTORED_AT_SHELL: &str = r#"{"agent_session":{"agent":"claude","kind":"id","source":"herdr:claude","value":"00000000-0000-4000-8000-000000000404"},"agent_status":"unknown","cwd":"…","focused":false,"foreground_cwd":"…","interactive_ready":true,"pane_id":"w:7","revision":0,"state_change_seq":5,"tab_id":"w:t7","terminal_id":"term_0","terminal_title":"…","terminal_title_stripped":"…","workspace_id":"w"}"#;
    /// herdr 0.9.5's `agent.get` for a named pane back at its shell, verbatim from #402.
    const AT_SHELL_402: &str = r#"{"agent":{"agent_status":"idle","cwd":"…","focused":false,"foreground_cwd":"…","name":"coordinator","pane_id":"w51:p1","revision":9,"terminal_title":"…","workspace_id":"w51"},"type":"agent_info"}"#;

    fn role_of(agent: &str, level: Level, lead: Option<&str>) -> Event {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: agent.into(),
            },
            "p",
            Known::AgentRole(AgentRole {
                agent: agent.into(),
                level: Some(level),
                lead: lead.map(str::to_string),
                domain: None,
            }),
        )
        .into_event()
    }

    fn told(host: &Host) -> Vec<(String, String)> {
        host.replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::MsgSent(m)) if m.text.contains("at its shell") => {
                    Some((m.to, m.text))
                }
                _ => None,
            })
            .collect()
    }

    /// `c` ran in `w:5` with the session of `RESTORED`, then herdr went away with it.
    async fn known_and_down(host: &Arc<Host>, name: &str) {
        let mut info: Value = serde_json::from_str(RESTORED).unwrap();
        info["name"] = json!(name);
        host.agent_up("w:5", &info).await;
        host.agent_down("w:5", "gone from herdr").await;
    }

    /// #535: a shell report that could not be written is owed, though nothing says "was up" then.
    #[tokio::test]
    async fn an_unwritten_shell_report_is_told_by_the_next_inventory_once() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let shell: Value = serde_json::from_str(RESTORED_AT_SHELL).unwrap();
        known_and_down(&host, "w").await;
        break_writes(dir.path(), true);
        host.at_shell("w:7", &shell, &HashSet::from(["agent:h/s/w".into()]))
            .await;
        assert!(told(&host).is_empty());
        break_writes(dir.path(), false);
        host.at_shell("w:7", &shell, &HashSet::new()).await;
        host.at_shell("w:7", &shell, &HashSet::new()).await;
        assert_eq!(told(&host).len(), 1);
    }

    /// #404: herdr restores a claude in its pane with its session but without its name. The pane
    /// is that agent again: renamed in herdr, up under its name, and its role holds.
    #[tokio::test]
    async fn a_restored_pane_running_a_known_session_is_re_adopted_and_keeps_its_role() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        let c = "agent:h/s/c";
        host.replica
            .lock()
            .unwrap()
            .append(&role_of(c, Level::RootCoordinator, None))
            .unwrap();
        known_and_down(&host, "c").await;
        assert_eq!(host.view().unwrap().state.coordinator(), None);
        host.agent_up("w:7", &serde_json::from_str(RESTORED).unwrap())
            .await;
        assert_eq!(host.panes.lock().unwrap()["w:7"].agent(), c);
        assert!(
            fake.renames
                .lock()
                .unwrap()
                .contains(&("w:7".into(), "c".into()))
        );
        let rules: Vec<_> = host
            .replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::AgentRenamed(r)) => Some((r.agent, r.from, r.rule)),
                _ => None,
            })
            .collect();
        assert_eq!(
            rules,
            [(c.into(), Some("agent:h/s/w:7".into()), "session".into())]
        );
        assert_eq!(host.view().unwrap().state.coordinator(), Some(c));
    }

    #[tokio::test]
    async fn a_session_is_remembered_across_a_host_restart_and_never_matches_a_live_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let mut info: Value = serde_json::from_str(RESTORED).unwrap();
        info["name"] = json!("c");
        host.agent_up("w:5", &info).await;
        // `c` is still up in w:5: a second pane on its session is not `c`
        host.agent_up("w:7", &serde_json::from_str(RESTORED).unwrap())
            .await;
        assert_eq!(host.panes.lock().unwrap()["w:7"].agent(), "agent:h/s/w:7");
        // what the next host start reads
        let s = load_sessions(dir.path());
        assert_eq!(
            s.get("agent:h/s/c").map(|s| s.id.as_str()),
            Some("00000000-0000-4000-8000-000000000404")
        );
    }

    /// `name` up in `pane` with the session of `RESTORED`.
    async fn known_up(host: &Arc<Host>, name: &str, pane: &str) {
        let mut info: Value = serde_json::from_str(RESTORED).unwrap();
        info["name"] = json!(name);
        host.agent_up(pane, &info).await;
    }

    /// The fixture's agent `a`, still running in `w:1`, as `agent.list` lists it.
    fn a_listed() -> Value {
        json!({ "name": "a", "agent": "claude", "agent_status": "working", "pane_id": "w:1" })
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

    /// herdr restarted under a running host: `c` was up in `w:5`, its pane came back as `w:7` at
    /// its shell. Its lead hears once, with the command that resumes it; nothing is started and
    /// the bare shell is no agent.
    #[tokio::test]
    async fn a_known_agent_back_at_its_shell_is_reported_once_to_its_lead() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        host.replica
            .lock()
            .unwrap()
            .append(&role_of(
                "agent:h/s/c",
                Level::Implementer,
                Some("agent:h/s/lead"),
            ))
            .unwrap();
        known_up(&host, "c", "w:5").await;
        let before = host.key_of("agent:h/s/c");
        *fake.list.lock().unwrap() =
            vec![a_listed(), serde_json::from_str(RESTORED_AT_SHELL).unwrap()];
        host.inventory().await.unwrap();
        host.inventory().await.unwrap();
        let got = told(&host);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, "agent:h/s/lead");
        assert!(
            got[0].1.contains(
                "herdr pane run w:7 'claude --resume 00000000-0000-4000-8000-000000000404'"
            ),
            "{}",
            got[0].1
        );
        assert!(
            !host.key_of("agent:h/s/c").same(&before),
            "an attempt at the old program is over"
        );
        // The program ended, so the fold starts its tells' rings over.
        let log = std::fs::read_to_string(dir.path().join("spool.jsonl")).unwrap();
        assert!(log.contains("\"agent.cleared\""), "{log}");
        // the fake panics on any other call, a `pane.run` included
        assert!(
            !fake
                .prompts
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.contains("--resume")),
            "nothing is started"
        );
        let panes = host.panes.lock().unwrap();
        assert!(!panes.contains_key("w:5"));
        assert!(
            matches!(panes.get("w:7"), Some(Pane::AtShell { reported: true, .. })),
            "the shell stays known after its report: {:?}",
            panes.keys().collect::<Vec<_>>()
        );
    }

    /// An agent the hub already had down (it left its pane on purpose) is not reported.
    #[tokio::test]
    async fn an_agent_already_down_is_not_reported_at_its_shell() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        known_and_down(&host, "c").await;
        *fake.list.lock().unwrap() =
            vec![a_listed(), serde_json::from_str(RESTORED_AT_SHELL).unwrap()];
        host.inventory().await.unwrap();
        assert!(told(&host).is_empty(), "{:?}", told(&host));
    }

    /// The coordinator back at its shell (#402's reply: named, no agent, no session) is told to
    /// every domain lead that is up, and does not hold the role from a bare shell.
    #[tokio::test]
    async fn the_coordinator_back_at_its_shell_is_reported_to_every_up_domain_lead() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        for e in [
            role_of("agent:h/s/coordinator", Level::RootCoordinator, None),
            role_of("agent:h/s/a", Level::DomainLead, None),
            role_of("agent:h/s/gone", Level::DomainLead, None),
        ] {
            host.replica.lock().unwrap().append(&e).unwrap();
        }
        known_up(&host, "coordinator", "w51:p1").await;
        let got: Value = serde_json::from_str(AT_SHELL_402).unwrap();
        *fake.list.lock().unwrap() = vec![a_listed(), got["agent"].clone()];
        host.inventory().await.unwrap();
        let got = told(&host);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, "agent:h/s/a");
        assert!(
            got[0].1.contains("herdr pane run w51:p1 'claude --resume "),
            "{}",
            got[0].1
        );
        assert_eq!(host.view().unwrap().state.coordinator(), None);
    }

    /// The #404 case end to end: a new host process on the same data dir re-adopts the pane.
    #[tokio::test]
    async fn a_new_host_on_the_same_data_dir_re_adopts_the_restored_pane() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
            known_and_down(&host, "c").await;
        }
        std::fs::remove_file(dir.path().join("herdr.sock")).unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        host.agent_up("w:7", &serde_json::from_str(RESTORED).unwrap())
            .await;
        assert_eq!(host.panes.lock().unwrap()["w:7"].agent(), "agent:h/s/c");
        assert!(
            fake.renames
                .lock()
                .unwrap()
                .contains(&("w:7".into(), "c".into()))
        );
    }

    /// With no domain lead up yet, the coordinator's report stays owed; a later inventory with
    /// one up makes it, once.
    #[tokio::test]
    async fn the_coordinators_report_waits_for_a_domain_lead_to_be_up() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        for e in [
            role_of("agent:h/s/coordinator", Level::RootCoordinator, None),
            role_of("agent:h/s/dl", Level::DomainLead, None),
        ] {
            host.replica.lock().unwrap().append(&e).unwrap();
        }
        known_up(&host, "coordinator", "w:5").await;
        let shell: Value = serde_json::from_str(RESTORED_AT_SHELL).unwrap();
        *fake.list.lock().unwrap() = vec![shell.clone()];
        host.inventory().await.unwrap();
        assert!(told(&host).is_empty(), "no domain lead is up");
        let lead =
            json!({ "name": "dl", "agent": "claude", "agent_status": "idle", "pane_id": "w:8" });
        *fake.list.lock().unwrap() = vec![shell, lead];
        host.inventory().await.unwrap();
        host.inventory().await.unwrap();
        let got = told(&host);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, "agent:h/s/dl");
    }

    /// A spawned worker at its shell is reported to its spawn's lead; an agent with no spawn
    /// and no role to the coordinator.
    #[tokio::test]
    async fn a_spawned_worker_at_its_shell_is_reported_to_its_spawns_lead() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "w", "agent": "agent:h/s/w", "host": "h", "session": "s", "repo": "owner/repo",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "lead": "agent:h/s/lead"
        }))
        .unwrap();
        let ask = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/coord".into(),
            },
            "p",
            Known::SpawnRequested(Box::new(req)),
        );
        host.replica
            .lock()
            .unwrap()
            .append(&ask.into_event())
            .unwrap();
        let shell: Value = serde_json::from_str(RESTORED_AT_SHELL).unwrap();
        known_and_down(&host, "w").await;
        host.at_shell("w:7", &shell, &HashSet::from(["agent:h/s/w".into()]))
            .await;
        assert_eq!(told(&host)[0].0, "agent:h/s/lead");
        known_and_down(&host, "x").await; // the same session, now x's
        host.at_shell("w:9", &shell, &HashSet::from(["agent:h/s/x".into()]))
            .await;
        assert_eq!(told(&host)[1].0, COORDINATOR);
    }

    /// #535: an inventory's `agent.list` is a snapshot of when herdr was asked. An adoption
    /// that lands while that answer is in flight is newer than the snapshot: reconciliation
    /// must not remove it or publish its down.
    #[tokio::test]
    async fn a_stale_inventory_does_not_take_down_a_just_adopted_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        *fake.list.lock().unwrap() = Vec::new();
        *fake.list_delay.lock().unwrap() = 150;
        let h = host.clone();
        let inventory = tokio::spawn(async move { h.inventory().await });
        for _ in 0..100 {
            if *fake.list_calls.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            *fake.list_calls.lock().unwrap(),
            1,
            "the inventory did not ask herdr"
        );
        let adopted = json!({ "name": "b", "agent": "claude", "agent_status": "idle" });
        host.adopted("w:1", &adopted).await;
        inventory.await.unwrap().unwrap();
        let agent = host
            .panes
            .lock()
            .unwrap()
            .get("w:1")
            .map(|l| l.agent().to_string());
        assert_eq!(agent.as_deref(), Some("agent:h/s/b"));
        let downs_b = host
            .replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::AgentDown(d)) if d.agent == "agent:h/s/b" => Some(d.reason),
                _ => None,
            })
            .count();
        assert_eq!(downs_b, 0, "the stale list downed the adoption");
    }

    /// #535: two panes under one name. Closing the one the hub holds the agent in passes its
    /// session to the other, so the other's close still ends the agent.
    #[tokio::test]
    async fn a_same_name_pane_takes_over_the_session_and_can_end_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:2", &info).await;
        let up = |host: &Host| {
            let view = host.view().unwrap();
            view.state.agents.contains_key("agent:h/s/a")
        };
        host.agent_down("w:2", "pane closed").await;
        assert!(up(&host), "w:1 still runs it");
        host.agent_down("w:1", "pane closed").await;
        assert!(!up(&host), "the last pane's close ends it");
    }

    /// #535: a pane that closes while `agent.list` is in flight stays closed.
    #[tokio::test]
    async fn a_stale_inventory_does_not_bring_back_a_closed_pane() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
        let row =
            json!({ "name": "a", "agent": "claude", "agent_status": "idle", "pane_id": "w:1" });
        *fake.list.lock().unwrap() = vec![row];
        *fake.list_delay.lock().unwrap() = 150;
        let h = host.clone();
        let inventory = tokio::spawn(async move { h.inventory().await });
        for _ in 0..100 {
            if *fake.list_calls.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        host.agent_down("w:1", "pane closed").await;
        inventory.await.unwrap().unwrap();
        assert!(!host.panes.lock().unwrap().contains_key("w:1"));
        let view = host.view().unwrap();
        assert!(!view.state.agents.contains_key("agent:h/s/a"));
    }

    /// #535: closing the pane that does not hold the session must not push its stale one on
    /// the pane that does.
    #[tokio::test]
    async fn closing_the_older_same_name_pane_leaves_the_newer_session_able_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:2", &info).await;
        host.agent_down("w:1", "pane closed").await;
        host.agent_down("w:2", "pane closed").await;
        let view = host.view().unwrap();
        assert!(!view.state.agents.contains_key("agent:h/s/a"));
    }

    #[tokio::test]
    async fn an_adopted_pane_is_up_under_its_new_name_and_the_old_record_goes_down() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let info = json!({ "name": "b", "agent": "claude", "agent_status": "idle" });
        host.adopted("w:1", &info).await;
        assert_eq!(host.panes.lock().unwrap()["w:1"].agent(), "agent:h/s/b");
        let downs: Vec<_> = host
            .replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.body {
                Body::Known(Known::AgentDown(d)) => Some((d.agent, d.reason)),
                _ => None,
            })
            .collect();
        assert_eq!(
            downs,
            [("agent:h/s/a".to_string(), Some("adopted as b".to_string()))]
        );
    }

    #[tokio::test]
    async fn adopting_a_pane_with_no_agent_in_it_registers_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        host.adopted("w:9", &json!({ "name": "b", "agent_status": "idle" }))
            .await;
        assert!(!host.panes.lock().unwrap().contains_key("w:9"));
    }

    #[tokio::test]
    async fn a_closed_pane_takes_its_agents_scratch_dir_and_a_left_one_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let scratch = crate::tmpdir::dir("agent:h/s/a").unwrap();
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::write(scratch.join("x"), "x").unwrap();
        host.agent_down("w:1", "agent left the pane").await;
        assert!(scratch.exists(), "a live shell may still use it");
        let info = json!({ "name": "a", "agent": "claude", "agent_status": "idle" });
        host.agent_up("w:1", &info).await;
        host.agent_down("w:1", "pane closed").await;
        assert!(!scratch.exists());
    }

    #[tokio::test]
    async fn relayed_tells_to_a_busy_coordinator_are_rung_as_one_digest() {
        let dir = tempfile::tempdir().unwrap();
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", true)).await;
        let root = "agent:h/s/a";
        let role = coordinator_role(root).into_event();
        host.replica.lock().unwrap().append(&role).unwrap();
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
            host.replica.lock().unwrap().append(&tell).unwrap();
        }
        tokio::spawn(host.clone().delivery_loop());
        host.wake.notify_one();
        assert!(
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "the digest was rung"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        let prompts = fake.prompts.lock().unwrap().clone();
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
            .replica
            .lock()
            .unwrap()
            .all()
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
        let (host, _fake, _) =
            fake_host_cfg(dir.path(), "working", "claude", ("> ", true), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": "sess-1",
                "context_window": { "current_usage": { "cache_read_input_tokens": 149000 } }
            }),
        );
        let mut warned = false;
        host.rotate_once(&mut warned).await;
        assert!(rotate_nudges(&host).is_empty(), "under the threshold");
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": "sess-1",
                "context_window": { "current_usage": { "cache_read_input_tokens": 151000 } }
            }),
        );
        host.rotate_once(&mut warned).await;
        let nudges = rotate_nudges(&host);
        assert_eq!(nudges.len(), 1, "{nudges:?}");
        assert_eq!(nudges[0].to, root);
        host.rotate_once(&mut warned).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            1,
            "the same session is not nudged twice"
        );
        // The rotation: the old session leaves the pane, the fresh one comes up under the name.
        let by_host = |body| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        for e in [
            by_host(Known::AgentDown(crate::event::AgentDown {
                agent: root.into(),
                reason: Some("agent left the pane".into()),
                session: None,
            })),
            by_host(Known::AgentUp(crate::event::AgentUp {
                agent: root.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Working,
                pane: Some("w:1".into()),
            })),
            coordinator_role(root).into_event(),
        ] {
            host.replica.lock().unwrap().append(&e).unwrap();
        }
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": "sess-2",
                "context_window": { "current_usage": { "cache_read_input_tokens": 152000 } }
            }),
        );
        host.rotate_once(&mut warned).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            2,
            "the rotated session may trigger anew"
        );
    }

    /// #414: a session that rotated on its own, never nudged, leaves its snapshot over the
    /// threshold behind; the host must not nudge the fresh session from it.
    #[tokio::test]
    async fn a_rotated_session_is_never_nudged_from_its_leftover_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(
            cfgdir.join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        let (host, _fake, _) =
            fake_host_cfg(dir.path(), "working", "claude", ("> ", true), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let at = |session: &str, pct: f64| {
            crate::rotate::store_context(
                dir.path(),
                root,
                &json!({
                    "session_id": session,
                    "context_window": { "current_usage": { "cache_read_input_tokens": (pct * 2000.0) as u64 } }
                }),
            )
        };
        at("sess-old", 85.0);
        crate::rotate::retire_session(dir.path(), root);
        let mut warned = false;
        host.rotate_once(&mut warned).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "the rotated session's snapshot"
        );
        at("sess-new", 76.0);
        host.rotate_once(&mut warned).await;
        assert_eq!(
            rotate_nudges(&host).len(),
            1,
            "the fresh session may trigger"
        );
    }

    /// A nudge belongs to the incarnation it named. When a fresh coordinator is already up,
    /// the host moves the stale local nudge through `NewIncarnation` before it ever acts on it.
    #[tokio::test]
    async fn a_new_incarnation_resets_a_stale_rotation_nudge() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Nudge {
                session: "the-old-incarnation".into(),
                at: Utc::now(),
                why: "context".into(),
            },
        )
        .await
        .unwrap();
        host.rotate_once(&mut false).await;
        assert_eq!(
            crate::rotate::read_rotation(&cfgdir).await.unwrap(),
            crate::rotate::Rotation::Idle { last_attempt: 0 }
        );
    }

    /// The rotation file is machine-local. A coordinator now up on another host is not the new
    /// incarnation of this machine's nudge or swap, however new its fleet session is.
    #[tokio::test]
    async fn a_remote_coordinator_never_completes_this_machines_rotation_file() {
        for rotating in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let cfgdir = dir.path().join("cfg");
            std::fs::create_dir_all(&cfgdir).unwrap();
            std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
            let (host, _fake, _) = fake_host_cfg(
                dir.path(),
                "working",
                "claude",
                ("> ", true),
                Some(cfgdir.clone()),
            )
            .await;
            let remote = "agent:remote/s/coordinator";
            host.replica
                .lock()
                .unwrap()
                .append(
                    &Envelope::new(
                        Actor {
                            kind: ActorKind::Host,
                            id: "host:remote".into(),
                        },
                        "p",
                        Known::AgentUp(crate::event::AgentUp {
                            agent: remote.into(),
                            host: "remote".into(),
                            kind: Some("claude".into()),
                            state: crate::event::AgentState::Idle,
                            pane: Some("w:1".into()),
                        }),
                    )
                    .into_event(),
                )
                .unwrap();
            host.replica
                .lock()
                .unwrap()
                .append(&coordinator_role(remote).into_event())
                .unwrap();
            let old = "the-old-local-incarnation";
            if rotating {
                let pid = std::process::id();
                crate::rotate::update_rotation(
                    &cfgdir,
                    &crate::rotate::RotationEvent::Start {
                        session: old.into(),
                        attempt: 1,
                        agent: "agent:h/s/a".into(),
                        pid,
                        pid_started: crate::rotate::process_started(pid),
                        started: Utc::now(),
                        handover: "handover".into(),
                        pane: "w:1".into(),
                    },
                )
                .await
                .unwrap();
                for step in [
                    crate::rotate::Step::ExitSent {
                        dialog_answered: false,
                    },
                    crate::rotate::Step::OldGone,
                ] {
                    crate::rotate::update_rotation(
                        &cfgdir,
                        &crate::rotate::RotationEvent::Step {
                            attempt: 1,
                            session: old.into(),
                            step,
                        },
                    )
                    .await
                    .unwrap();
                }
            } else {
                crate::rotate::update_rotation(
                    &cfgdir,
                    &crate::rotate::RotationEvent::Nudge {
                        session: old.into(),
                        at: Utc::now(),
                        why: "context".into(),
                    },
                )
                .await
                .unwrap();
            }
            host.rotate_once(&mut false).await;
            let file = crate::rotate::read_rotation(&cfgdir).await.unwrap();
            assert!(
                matches!(
                    file,
                    crate::rotate::Rotation::Nudged { .. } if !rotating
                ) || matches!(
                    file,
                    crate::rotate::Rotation::Rotating { .. } if rotating
                ),
                "the remote incarnation changed the local file: {file:?}"
            );
        }
    }

    /// The host's `agent.down` of `agent`'s session `session`: the old incarnation left.
    fn down_of(agent: &str, session: &str) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentDown(crate::event::AgentDown {
                agent: agent.into(),
                reason: Some("agent left the pane".into()),
                session: Some(session.into()),
            }),
        )
    }

    /// The recovery that proves a dead finish child did its work: a fresh local incarnation
    /// after `OldGone` completes the attempt instead of publishing a false failure.
    #[tokio::test]
    async fn a_local_new_incarnation_completes_a_dead_childs_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let old_session = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: old_session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            crate::rotate::Step::ExitSent {
                dialog_answered: false,
            },
            crate::rotate::Step::OldGone,
        ] {
            crate::rotate::update_rotation(
                &cfgdir,
                &crate::rotate::RotationEvent::Step {
                    attempt: 1,
                    session: old_session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        let up = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(crate::event::AgentUp {
                agent: root.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: crate::event::AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        )
        .into_event();
        let new_session = up.id.clone();
        // No `agent.down` of the old session first: a lost down must not wedge the rotation.
        host.replica.lock().unwrap().append(&up).unwrap();
        std::fs::write(crate::rotate::rotating_path(&cfgdir), "handover").unwrap();
        host.rotate_once(&mut false).await;
        assert!(
            matches!(
                crate::rotate::read_rotation(&cfgdir).await.unwrap(),
                crate::rotate::Rotation::Done {
                    attempt: 1,
                    new_session: Some(got),
                    ..
                } if got == new_session
            ),
            "the local incarnation completes the rotation"
        );
        assert!(
            !crate::rotate::rotating_path(&cfgdir).exists()
                && cfgdir.join("coordinator-handover.md.used").exists(),
            "the dead child's handover is marked used"
        );
        assert!(
            !host
                .replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_)))),
            "no false rotate.failed"
        );
    }

    /// `OldGone` is proof the agent now in the pane is not the session being rotated away. A
    /// dead child whose replacement herdr already sees is a success even before that agent's
    /// `agent.up` has folded into the fleet replica.
    #[tokio::test]
    async fn a_dead_childs_agent_in_the_pane_completes_without_waiting_for_fleet_up() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        let old_session = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: old_session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            crate::rotate::Step::ExitSent {
                dialog_answered: false,
            },
            crate::rotate::Step::OldGone,
        ] {
            crate::rotate::update_rotation(
                &cfgdir,
                &crate::rotate::RotationEvent::Step {
                    attempt: 1,
                    session: old_session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        std::fs::write(crate::rotate::rotating_path(&cfgdir), "handover").unwrap();
        host.rotate_once(&mut false).await;
        assert!(
            matches!(
                crate::rotate::read_rotation(&cfgdir).await.unwrap(),
                crate::rotate::Rotation::Done {
                    attempt: 1,
                    new_session: None,
                    ..
                }
            ),
            "herdr's agent in the pane is the success proof"
        );
        assert!(
            !crate::rotate::rotating_path(&cfgdir).exists()
                && cfgdir.join("coordinator-handover.md.used").exists(),
            "the dead child's handover is marked used"
        );
        assert!(
            !host
                .replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_)))),
            "no false rotate.failed"
        );
    }

    /// A dead finish child is not a silent lock: the host fails the attempt through the file,
    /// puts the session-and-attempt failure on the fleet record, and tells the coordinator.
    #[tokio::test]
    async fn a_dead_finish_child_is_recovered_and_reported() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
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
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(
                &Envelope::new(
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
                )
                .into_event(),
            )
            .unwrap();
        host.rotate_once(&mut false).await;
        assert!(matches!(
            crate::rotate::read_rotation(&cfgdir).await.unwrap(),
            crate::rotate::Rotation::Failed { attempt: 1, .. }
        ));
        let events = host.replica.lock().unwrap().all().unwrap();
        let failed = events.iter().find_map(|e| match &e.body {
            Body::Known(Known::RotateFailed(f)) => Some(f),
            _ => None,
        });
        let failed = failed.expect("rotate.failed is on the record");
        assert_eq!(failed.agent, root);
        assert_eq!(failed.session.as_deref(), Some(session.as_str()));
        assert_eq!(failed.attempt, Some(1));
        assert_eq!(failed.at_shell, Some(false));
        assert!(
            events.iter().any(|e| matches!(
                &e.body,
                Body::Known(Known::MsgSent(m))
                    if m.kind == "BLOCKED" && m.text.contains("attempt 1") && m.to == COORDINATOR
            )),
            "the coordinator is told"
        );
        assert!(
            matches!(
                crate::state::State::fold(&events).rotations[root],
                crate::state::Rotation::Failed { attempt: 1, .. }
            ),
            "the host-written failure folds"
        );
    }

    /// The file failed an attempt whose `rotate.failed` never reached the record (refused,
    /// lost, or a crash between the write and the report): the record still says `Rotating`
    /// and would drop every later rotation fact. The host says the failure again, once.
    #[tokio::test]
    async fn a_failure_the_record_never_heard_is_published_again_once() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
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
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: std::process::id(),
                pid_started: crate::rotate::process_started(std::process::id()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        crate::rotate::fail_rotation(
            &cfgdir,
            1,
            &session,
            "the prompt did not write".into(),
            false,
        )
        .await
        .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(
                &Envelope::new(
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
                )
                .into_event(),
            )
            .unwrap();
        let failures = |host: &Host| {
            host.replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .filter(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_))))
                .count()
        };
        host.rotate_once(&mut false).await;
        assert_eq!(failures(&host), 1, "the lost failure is published again");
        let events = host.replica.lock().unwrap().all().unwrap();
        assert!(
            matches!(
                crate::state::State::fold(&events).rotations[root],
                crate::state::Rotation::Failed { attempt: 1, .. }
            ),
            "the record now knows the failure"
        );
        host.rotate_once(&mut false).await;
        assert_eq!(
            failures(&host),
            1,
            "once the record knows, it is not said again"
        );
        let tells = host
            .replica
            .lock()
            .unwrap()
            .all()
            .unwrap()
            .iter()
            .filter(|e| {
                matches!(&e.body, Body::Known(Known::MsgSent(m))
                if m.kind == "BLOCKED" && m.reference == "coordinator-rotate")
            })
            .count();
        assert_eq!(
            tells, 1,
            "the coordinator is told once with the republished failure"
        );
    }

    /// The swap's step is the witness of how far a dead finish child got. Past the old
    /// session's exit with the pane unreadable, the new session may be starting in it:
    /// the host waits for the new incarnation instead of punishing a success. At a proved
    /// shell the seat is empty and the failure is real.
    #[tokio::test]
    async fn a_dead_finish_past_the_exit_is_failed_only_at_a_shell() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        *fake.blind.lock().unwrap() = true;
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
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            crate::rotate::Step::ExitSent {
                dialog_answered: false,
            },
            crate::rotate::Step::OldGone,
            crate::rotate::Step::Starting { tries: 1 },
        ] {
            crate::rotate::update_rotation(
                &cfgdir,
                &crate::rotate::RotationEvent::Step {
                    attempt: 1,
                    session: session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        host.rotate_once(&mut false).await;
        assert!(
            matches!(
                crate::rotate::read_rotation(&cfgdir).await.unwrap(),
                crate::rotate::Rotation::Rotating { attempt: 1, .. }
            ),
            "the pane is busy past the exit: the new session may be starting, no failure yet"
        );
        assert!(
            !host
                .replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_)))),
            "no rotate.failed for a rotation that may have succeeded"
        );
        *fake.left.lock().unwrap() = true;
        *fake.blind.lock().unwrap() = false;
        host.rotate_once(&mut false).await;
        assert!(
            matches!(
                crate::rotate::read_rotation(&cfgdir).await.unwrap(),
                crate::rotate::Rotation::Failed { attempt: 1, .. }
            ),
            "at a proved shell the seat is empty: the failure is real"
        );
        assert!(
            host.replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|e| matches!(
                    &e.body,
                    Body::Known(Known::MsgSent(m))
                        if m.kind == "BLOCKED"
                            && m.to == COORDINATOR
                            && m.text.contains("agent-fleet coordinator claude --pane w:1")
                )),
            "the coordinator copy carries the start command and waits for the next holder"
        );
    }

    /// A dead finish child past the exit with an unreadable pane gets a bounded grace for
    /// the new incarnation to appear. Past it the silence is a failed rotation recovery,
    /// not a wedge.
    #[tokio::test]
    async fn a_dead_finish_unreadable_past_the_exit_is_failed_after_the_incarnation_grace() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        *fake.blind.lock().unwrap() = true;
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
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            crate::rotate::Step::ExitSent {
                dialog_answered: false,
            },
            crate::rotate::Step::OldGone,
            crate::rotate::Step::Starting { tries: 1 },
        ] {
            crate::rotate::update_rotation(
                &cfgdir,
                &crate::rotate::RotationEvent::Step {
                    attempt: 1,
                    session: session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(crate::rotate::rotation_path(&cfgdir))
            .unwrap();
        file.set_times(std::fs::FileTimes::new().set_modified(
            std::time::SystemTime::now()
                - crate::rotate::INCARNATION_GRACE
                - Duration::from_secs(1),
        ))
        .unwrap();
        host.rotate_once(&mut false).await;
        assert!(
            matches!(
                crate::rotate::read_rotation(&cfgdir).await.unwrap(),
                crate::rotate::Rotation::Failed { attempt: 1, .. }
            ),
            "past the grace a dead child is recovered even though the pane is unreadable"
        );
        assert!(
            host.replica
                .lock()
                .unwrap()
                .all()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::RotateFailed(_)))),
            "the recovery is on the fleet record"
        );
    }

    /// Recovery reports the agent whose attempt died, not whoever holds the coordinator role
    /// when the host notices. Even a role move in between does not lose the failure's fold:
    /// the already accepted start is the proof that attempt was the coordinator's.
    #[tokio::test]
    async fn a_dead_finish_is_reported_for_the_rotating_agent_after_a_role_move() {
        let dir = tempfile::tempdir().unwrap();
        let cfgdir = dir.path().join("cfg");
        std::fs::create_dir_all(&cfgdir).unwrap();
        std::fs::write(cfgdir.join("fleet.toml"), "").unwrap();
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
        let root = "agent:h/s/a";
        let other = "agent:h/s/other";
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
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 4242,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(
                &Envelope::new(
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
                )
                .into_event(),
            )
            .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(other).into_event())
            .unwrap();
        host.rotate_once(&mut false).await;
        let events = host.replica.lock().unwrap().all().unwrap();
        let failed = events.iter().find_map(|e| match &e.body {
            Body::Known(Known::RotateFailed(f)) => Some(f),
            _ => None,
        });
        let failed = failed.expect("rotate.failed is on the record");
        assert_eq!(
            failed.agent, root,
            "the attempt's agent, not the new holder"
        );
        assert!(
            matches!(
                crate::state::State::fold(&events).rotations[root],
                crate::state::Rotation::Failed { attempt: 1, .. }
            ),
            "the correct attribution also folds after the role move"
        );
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
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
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
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": session.clone(),
                "context_window": { "current_usage": { "cache_read_input_tokens": 190000 } }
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

        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: root.into(),
                pid: 1,
                pid_started: None,
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Fail {
                attempt: 1,
                session: session.clone(),
                reason: "the old session stayed".into(),
                at_shell: false,
                at: Utc::now() - chrono::Duration::minutes(1),
            },
        )
        .await
        .unwrap();
        crate::rotate::retire_session(dir.path(), root);
        host.rotate_once(&mut false).await;
        assert!(
            rotate_nudges(&host).is_empty(),
            "the file's failed state holds the same session back until a compaction or 6 h"
        );
        host.replica
            .lock()
            .unwrap()
            .append(
                &Envelope::new(
                    Actor {
                        kind: ActorKind::Agent,
                        id: root.into(),
                    },
                    "p",
                    Known::AgentSignal(AgentSignal {
                        agent: root.into(),
                        program: "claude".into(),
                        signal: "compacting".into(),
                        detail: None,
                    }),
                )
                .into_event(),
            )
            .unwrap();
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
        let (host, _fake, _) = fake_host_cfg(
            dir.path(),
            "working",
            "claude",
            ("> ", true),
            Some(cfgdir.clone()),
        )
        .await;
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
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": session,
                "context_window": { "current_usage": { "cache_read_input_tokens": 190000 } }
            }),
        );
        let pid = std::process::id();
        let start = crate::rotate::RotationEvent::Start {
            session: session.clone(),
            attempt: 1,
            agent: root.into(),
            pid,
            pid_started: crate::rotate::process_started(pid),
            started: Utc::now(),
            handover: "handover".into(),
            pane: "w:1".into(),
        };
        crate::rotate::update_rotation(&cfgdir, &start)
            .await
            .unwrap();
        host.rotate_once(&mut false).await;
        assert!(rotate_nudges(&host).is_empty(), "a rotation is in flight");
        for step in [
            crate::rotate::Step::ExitSent {
                dialog_answered: false,
            },
            crate::rotate::Step::OldGone,
        ] {
            crate::rotate::update_rotation(
                &cfgdir,
                &crate::rotate::RotationEvent::Step {
                    attempt: 1,
                    session: session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        crate::rotate::update_rotation(
            &cfgdir,
            &crate::rotate::RotationEvent::Finish {
                attempt: 1,
                session: session.clone(),
                new_session: Some("sess-2".into()),
            },
        )
        .await
        .unwrap();
        host.replica
            .lock()
            .unwrap()
            .append(&down_of(root, &session).into_event())
            .unwrap();
        host.agent_up(
            "w:1",
            &json!({ "name": "a", "agent": "claude", "agent_status": "working" }),
        )
        .await;
        let fresh = host
            .view()
            .unwrap()
            .state
            .session_of(root)
            .unwrap()
            .to_string();
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": fresh,
                "context_window": { "current_usage": { "cache_read_input_tokens": 190000 } }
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
        let (host, _fake, _) =
            fake_host_cfg(dir.path(), "working", "claude", ("> ", true), Some(cfgdir)).await;
        let root = "agent:h/s/a";
        host.replica
            .lock()
            .unwrap()
            .append(&coordinator_role(root).into_event())
            .unwrap();
        crate::rotate::store_context(
            dir.path(),
            root,
            &json!({
                "session_id": "sess-1",
                "context_window": { "current_usage": { "cache_read_input_tokens": 190000 } }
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
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", true)).await;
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
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "READY flushed the digest"
        );
        let prompts = fake.prompts.lock().unwrap().clone();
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
        let (host, fake, _) = fake_host(dir.path(), "working", "claude", ("> ", true)).await;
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
            until(|| !fake.prompts.lock().unwrap().is_empty()).await,
            "the forced tell was rung"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let prompts = fake.prompts.lock().unwrap().clone();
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
            herdr_socket: dir.path().join("none.sock"),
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
            herdr_socket: dir.path().join("none.sock"),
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
            herdr_socket: dir.path().join("none.sock"),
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
            herdr_socket: dir.path().join("none.sock"),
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
            herdr_socket: dir.path().join("none.sock"),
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
            herdr: false,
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

    #[test]
    fn a_linked_tree_outside_herdr_worktrees_is_never_unheld_kill_ground() {
        let now = Utc::now();
        let stray = scan::Proc {
            ppid: 1,
            cpu_ms: 0,
            rss_kb: 10,
            name: "node".into(),
            cwd: Some("/repo/main/.claude/worktrees/x/x".into()),
            deleted: false,
            args: None,
            started: Some(now - chrono::Duration::hours(1)),
            pgid: Some(41),
            sid: None,
            zombie: false,
            service: None,
        };
        let procs = scan::Procs(HashMap::from([(41, stray.clone())]));
        let before = scan::Procs(HashMap::from([(41, stray)]));
        let all = vec![
            ("/herdr/repo/free".to_string(), true),
            ("/repo/main/.claude/worktrees/x".to_string(), true),
        ];
        let owners = HashMap::new();
        let claimed = HashSet::new();
        let up = HashSet::new();
        let assigned = Vec::new();
        let recorded = Vec::new();
        let on_disk: HashSet<String> = all.iter().map(|(p, _)| p.clone()).collect();
        let unanswered = HashSet::new();
        let marked = |_: &str, _: Option<&str>| false;
        let ground = Ground {
            trees: &HashMap::new(),
            now: Utc::now(),
            all: &all,
            assigned: &assigned,
            owners: &owners,
            claimed: &claimed,
            up: &up,
            recorded: &recorded,
            on_disk: &on_disk,
            unanswered: &unanswered,
            marked: &marked,
        };
        let unheld = unheld_worktrees(&ground, Some("/herdr"));
        assert_eq!(unheld, vec!["/herdr/repo/free"]);
        assert!(
            scan::unheld_strays(&procs, &before, &unheld, &HashSet::new(), now).is_empty(),
            "a person's own tree outside herdr's root is never kill ground"
        );
        assert!(
            unheld_worktrees(&ground, None).is_empty(),
            "without herdr's root there is no unheld ground"
        );
    }

    #[test]
    fn a_scratch_worktree_named_for_a_live_agent_is_held_until_it_is_gone() {
        // #317: `<agent>-check`, made by the agent itself, not by spawn.
        let now = Utc::now();
        let stray = scan::Proc {
            ppid: 1,
            cpu_ms: 0,
            rss_kb: 10,
            name: "cargo".into(),
            cwd: Some("/herdr/repo/dv-3976-check/gen".into()),
            deleted: false,
            args: None,
            started: Some(now - chrono::Duration::hours(1)),
            pgid: Some(41),
            sid: None,
            zombie: false,
            service: None,
        };
        let procs = scan::Procs(HashMap::from([(41, stray.clone())]));
        let before = scan::Procs(HashMap::from([(41, stray)]));
        let all = vec![("/herdr/repo/dv-3976-check".to_string(), true)];
        let proved = |names: &[&str]| {
            let (owners, up, assigned, recorded) =
                (HashMap::new(), HashSet::new(), Vec::new(), Vec::new());
            let no_marker = |_: &str, _: Option<&str>| false;
            let claimed: HashSet<String> = named_claims(&all, "/herdr", names, &owners, &no_marker)
                .into_iter()
                .collect();
            let on_disk: HashSet<String> = all.iter().map(|(p, _)| p.clone()).collect();
            let unanswered = HashSet::new();
            let marked = |_: &str, _: Option<&str>| false;
            let ground = Ground {
                trees: &HashMap::new(),
                now: Utc::now(),
                all: &all,
                assigned: &assigned,
                owners: &owners,
                claimed: &claimed,
                up: &up,
                recorded: &recorded,
                on_disk: &on_disk,
                unanswered: &unanswered,
                marked: &marked,
            };
            let unheld = unheld_worktrees(&ground, Some("/herdr"));
            scan::unheld_strays(&procs, &before, &unheld, &HashSet::new(), now)
        };
        assert!(proved(&["dv-3976", "s-1"]).is_empty(), "held by dv-3976");
        assert!(!proved(&["dv-39761"]).is_empty(), "dv-39761 is no claimant");
        assert_eq!(
            proved(&[]),
            HashMap::from([(41, scan::UNHELD_WHY)]),
            "its agent gone: an orphan"
        );
        // A tree the fleet spawned keeps its recorded owner: no name match claims it.
        let owners = HashMap::from([(all[0].0.clone(), vec!["agent:h/s/gone".to_string()])]);
        let no_marker = |_: &str, _: Option<&str>| false;
        assert!(named_claims(&all, "/herdr", &["dv-3976"], &owners, &no_marker).is_empty());
        let marker = |_: &str, _: Option<&str>| true;
        assert!(named_claims(&all, "/herdr", &["dv-3976"], &HashMap::new(), &marker).is_empty());
    }

    #[test]
    fn a_tree_named_for_an_up_agent_or_its_up_lead_is_held_on_any_host() {
        // #366: a worker on host a made `book-<lead>` over ssh on host h: no spawn record.
        let all = vec![
            ("/herdr/repo/af-lead-review".to_string(), true), // fleet-made, recorded owner gone
            ("/herdr/repo/book-af-lead".to_string(), true),
            ("/herdr/repo/s-366-check".to_string(), true),
            ("/herdr/repo/s-366-marked".to_string(), true), // fleet-made, marker only
        ];
        let ev = |known: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:a".into(),
                },
                "p",
                known,
            )
            .into_event()
        };
        let up = |agent: &str| {
            ev(Known::AgentUp(AgentUp {
                agent: agent.into(),
                host: "a".into(),
                kind: Some("claude".into()),
                state: AgentState::Working,
                pane: Some("w:1".into()),
            }))
        };
        let down = |agent: &str| {
            ev(Known::AgentDown(AgentDown {
                agent: agent.into(),
                reason: None,
                session: None,
            }))
        };
        let role = |agent: &str, level: Level, lead: Option<&str>| {
            ev(Known::AgentRole(AgentRole {
                agent: agent.into(),
                level: Some(level),
                lead: lead.map(Into::into),
                domain: None,
            }))
        };
        let (coord, lead, worker) = ("agent:a/s/coord", "agent:a/s/af-lead", "agent:a/s/s-366");
        let roles = [
            role(coord, Level::RootCoordinator, None),
            role(lead, Level::ImplementationLead, Some(coord)),
            role(worker, Level::Implementer, Some(lead)),
        ];
        let owners = HashMap::from([(
            "/herdr/repo/af-lead-review".to_string(),
            vec!["agent:a/s/gone".to_string()],
        )]);
        let marker = |p: &str, _: Option<&str>| p.ends_with("-marked");
        let held = |events: &[Event]| {
            let mut s = State::default();
            for e in roles.iter().chain(events) {
                s.apply(e);
            }
            up_named_claims(&all, "/herdr", &s, &owners, &marker)
        };
        let both = vec!["/herdr/repo/book-af-lead", "/herdr/repo/s-366-check"];
        // a tree the fleet made keeps its recorded owner: no name match claims it
        assert_eq!(held(&[up(coord), up(lead), up(worker)]), both);
        // the worker down, its direct lead up: the worker's tree is still held
        assert_eq!(held(&[up(coord), up(lead), up(worker), down(worker)]), both);
        // its lead down too: the root coordinator above them holds nothing, or every
        // hand-made tree of every worker it ever spawned would stay held while it runs
        assert_eq!(
            held(&[up(coord), up(lead), up(worker), down(worker), down(lead)]),
            Vec::<String>::new()
        );
        // and a worker the root coordinator leads directly holds nothing once it is down
        let direct = role(worker, Level::Implementer, Some(coord));
        assert!(held(&[up(coord), up(worker), direct, down(worker)]).is_empty());
    }

    #[test]
    fn an_unheld_worktree_stray_is_proved_until_a_live_agent_holds_it() {
        let now = Utc::now();
        let stray = scan::Proc {
            ppid: 1,
            cpu_ms: 0,
            rss_kb: 10,
            name: "node".into(),
            cwd: Some("/wt/free/x".into()),
            deleted: false,
            args: None,
            started: Some(now - chrono::Duration::hours(1)),
            pgid: Some(40),
            sid: None,
            zombie: false,
            service: None,
        };
        let procs = scan::Procs(HashMap::from([(40, stray.clone())]));
        let before = scan::Procs(HashMap::from([(40, stray.clone())]));
        let all = vec![
            ("/wt/free".to_string(), true),
            ("/wt/main".to_string(), false),
        ];
        let owners = HashMap::new();
        let claimed = HashSet::new();
        let up = HashSet::new();
        let recorded = Vec::new();
        let on_disk: HashSet<String> = all.iter().map(|(p, _)| p.clone()).collect();
        let unanswered = HashSet::new();
        let marked = |_: &str, _: Option<&str>| false;
        let no_one = State::default();
        let assigned: Vec<String> = no_one
            .assigned_worktrees("h")
            .into_iter()
            .filter_map(|(_, t)| t)
            .collect();
        let ground = Ground {
            trees: &HashMap::new(),
            now: Utc::now(),
            all: &all,
            assigned: &assigned,
            owners: &owners,
            claimed: &claimed,
            up: &up,
            recorded: &recorded,
            on_disk: &on_disk,
            unanswered: &unanswered,
            marked: &marked,
        };
        let unheld = unheld_worktrees(&ground, Some("/wt"));
        assert_eq!(unheld, vec!["/wt/free"], "a main checkout is never unheld");
        let claimed_one: HashSet<String> = ["/wt/free".to_string()].into_iter().collect();
        let ground = Ground {
            trees: &HashMap::new(),
            now: Utc::now(),
            claimed: &claimed_one,
            ..ground
        };
        assert!(
            unheld_worktrees(&ground, Some("/wt")).is_empty(),
            "a spawn in flight claims the tree"
        );
        let exclude = HashSet::new();
        assert_eq!(
            scan::unheld_strays(&procs, &before, &unheld, &exclude, now),
            HashMap::from([(40, scan::UNHELD_WHY)]),
            "a folded state with no agent for the tree proves the stray"
        );

        // The same process once a live agent's answered spawn assigns the tree: visible, not
        // killable, as `LIVE_WHY`.
        let agent = "agent:h/s/a";
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "a", "agent": agent, "host": "h", "session": "s", "repo": "owner/repo",
            "branch": "b", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let ask = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/coord".into(),
            },
            "p",
            Known::SpawnRequested(Box::new(req)),
        );
        let answer = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::SpawnResult(SpawnResult {
                agent: agent.into(),
                ok: true,
                pane: Some("w:1".into()),
                worktree: Some("/wt/free".into()),
                error: None,
            }),
        )
        .re(ask.id.clone());
        let up_event = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(AgentUp {
                agent: agent.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Working,
                pane: Some("w:1".into()),
            }),
        );
        let mut state = State::default();
        for e in [ask, answer, up_event] {
            state.apply(&e.into_event());
        }
        let assigned: Vec<String> = state
            .assigned_worktrees("h")
            .into_iter()
            .filter_map(|(_, t)| t)
            .collect();
        let ground = Ground {
            trees: &HashMap::new(),
            now: Utc::now(),
            all: &all,
            assigned: &assigned,
            owners: &owners,
            claimed: &claimed,
            up: &up,
            recorded: &recorded,
            on_disk: &on_disk,
            unanswered: &unanswered,
            marked: &marked,
        };
        assert!(unheld_worktrees(&ground, Some("/wt")).is_empty());
        assert_eq!(
            scan::live_strays(&procs, &before, &assigned, &exclude, now, scan::ORPHAN_MIN),
            HashMap::from([(40, scan::LIVE_WHY)])
        );
    }

    #[test]
    fn dead_worktrees_split_the_fleets_graves_from_live_ground() {
        let all = vec![
            ("/r/main".to_string(), false),      // a main checkout: live always
            ("/hd/w/a".to_string(), true),       // record, owner down: retired
            ("/hd/w/b".to_string(), true),       // record, but assigned: live
            ("/else/c".to_string(), true),       // record, owner down: retired
            ("/else/d".to_string(), true),       // record, owner up: live
            ("/else/h".to_string(), true),       // human's herdr tree, no record: live
            ("/hd/w/a/inner".to_string(), true), // live nested inside a retired root
            ("/hd/w/next".to_string(), true),    // a pending spawn's claim: live
            ("/hd/w/marked".to_string(), true),  // no record, spawn's marker: retired
        ];
        // first cwd inside the tree claims it; an assigned cwd also claims an off-disk record
        let assigned = vec!["/hd/w/b/sub".to_string(), "/hd/w/assigned/x".to_string()];
        let owners = HashMap::from([
            ("/hd/w/a".to_string(), vec!["gone-agent".to_string()]),
            ("/hd/w/b".to_string(), vec!["up-agent".to_string()]),
            ("/else/c".to_string(), vec!["gone-agent".to_string()]),
            ("/else/d".to_string(), vec!["up-agent".to_string()]),
            ("/hd/w/a/inner".to_string(), vec!["up-agent".to_string()]),
        ]);
        let claimed = HashSet::from(["/hd/w/next".to_string()]);
        let up = HashSet::from(["up-agent".to_string()]);
        let recorded = vec![
            ("/hd/w/old".to_string(), "/r/main".to_string()), // gone, unmarked: live ground
            ("/hd/w/old-f".to_string(), "/r/main".to_string()), // gone, marked: a grave
            ("/hd/w/b".to_string(), "/r/main".to_string()),   // on disk: not gone
            ("/hd/w/assigned".to_string(), "/r/main".to_string()), // off disk, assigned
            ("/hd/w/silent".to_string(), "/r/mum".to_string()), // repo did not answer: never gone
        ];
        let on_disk: HashSet<String> = all.iter().map(|(p, _)| p.clone()).collect();
        let unanswered: HashSet<String> = ["/r/mum".to_string()].into_iter().collect();
        let marked = |p: &str, _repo: Option<&str>| matches!(p, "/hd/w/marked" | "/hd/w/old-f");
        let (retired, gone, live) = dead_worktrees(&Ground {
            trees: &HashMap::new(),
            now: Utc::now(),
            all: &all,
            assigned: &assigned,
            owners: &owners,
            claimed: &claimed,
            up: &up,
            recorded: &recorded,
            on_disk: &on_disk,
            unanswered: &unanswered,
            marked: &marked,
        });
        assert_eq!(retired, vec!["/hd/w/a", "/else/c", "/hd/w/marked"]);
        assert_eq!(gone, vec!["/hd/w/old-f"]);
        assert!(live.contains(&"/hd/w/a/inner".to_string()));
        assert!(live.contains(&"/else/h".to_string()));
        assert!(live.contains(&"/r/main".to_string()));
        assert!(!live.iter().any(|p| retired.contains(p) || gone.contains(p)));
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

    /// A spawn request of `agent:h/s/b` naming tree `/w/b`, made at `ts`, unanswered; returns
    /// its id.
    fn spawn_b(host: &Host, ts: DateTime<Utc>) -> String {
        let req: SpawnRequested = serde_json::from_value(json!({
            "name": "b", "agent": "agent:h/s/b", "host": "h", "session": "s", "repo": "r",
            "branch": "b", "profile": "p", "brief": "x", "why": "t", "worktree": "/w/b"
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

    /// #505 review T1, D: a retire takes a dead tree. Its claim is written, the stale spawn claim
    /// on the tree is resolved failed, no end is written while it runs, and the tree is live
    /// here until the guard is dropped. The resolution restarts the owner's dead clock; the
    /// claim does not judge the tree again, so that does not refuse it.
    #[tokio::test]
    async fn a_retire_claims_a_dead_tree_and_resolves_its_stale_spawn() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let attempt = Utc::now();
        let id = spawn_b(&host, attempt - chrono::Duration::hours(3));
        let os = ["agent:h/s/b".to_string()];
        let live = host
            .claim_tree("/w/b", attempt, None, &os, HOUR)
            .await
            .expect("the tree is taken");
        let claims = logged(&host, |e| match &e.body {
            Body::Known(Known::WorktreeRetiring(d)) => Some(d.at),
            _ => None,
        });
        assert_eq!(claims, [attempt], "one claim, of this attempt");
        let resolved = logged(&host, |e| match &e.body {
            Body::Known(Known::SpawnResult(r)) => Some((e.re.clone(), r.ok)),
            _ => None,
        });
        assert_eq!(resolved, [(Some(id), false)], "the stale claim is resolved");
        assert!(retire_ends(&host).is_empty(), "no end while it runs");
        let key = (crate::state::worktree_key("h", "/w/b"), attempt);
        assert!(host.retiring_live.lock().unwrap().contains(&key));
        drop(live);
        assert!(host.retiring_live.lock().unwrap().is_empty());
    }

    /// #505 review T1: a spawn still in flight on the tree refuses the retire after its claim:
    /// the claim is ended, not done, and nothing stays live.
    #[tokio::test]
    async fn a_retire_ends_its_claim_when_a_spawn_claims_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let attempt = Utc::now();
        spawn_b(&host, attempt - chrono::Duration::minutes(1));
        let os = ["agent:h/s/b".to_string()];
        let got = host.claim_tree("/w/b", attempt, None, &os, HOUR).await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
        let ends = retire_ends(&host);
        assert_eq!(ends.len(), 1);
        assert!(ends[0].at == attempt && !ends[0].done);
        let v = host.view().unwrap();
        assert!(
            !v.state
                .retiring
                .contains_key(&crate::state::worktree_key("h", "/w/b"))
        );
        assert!(host.retiring_live.lock().unwrap().is_empty());
    }

    /// #617 review: a pending spawn in a checkout nested inside the tree is a claim on the
    /// outer tree too: removing the outer tree would remove its workplace with it.
    #[tokio::test]
    async fn a_retire_ends_its_claim_when_a_spawn_claims_a_tree_inside_it() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        spawn_of_agent(&host, "agent:h/s/rv", Some("/w/b/src/platform"));
        let got = host.claim_tree("/w/b", Utc::now(), None, &[], HOUR).await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
        let ends = retire_ends(&host);
        assert_eq!(ends.len(), 1);
        assert!(!ends[0].done);
    }

    /// #505 review T1: a tree another attempt holds is not taken, and that attempt keeps it.
    #[tokio::test]
    async fn a_retire_does_not_take_a_tree_another_attempt_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let first = Utc::now();
        let host_actor = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let claim = |at| {
            Known::WorktreeRetiring(WorktreeRetiring {
                host: "h".into(),
                path: "/w/b".into(),
                by: "h".into(),
                at,
                agent: None,
            })
        };
        put(&host, host_actor, claim(first));
        let attempt = first + chrono::Duration::minutes(1);
        let got = host.claim_tree("/w/b", attempt, None, &[], HOUR).await;
        assert!(got.is_err_and(|why| why.contains("not taken")));
        let v = host.view().unwrap();
        let key = crate::state::worktree_key("h", "/w/b");
        assert_eq!(v.state.retiring.get(&key).map(|r| r.at), Some(first));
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
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        spawn_of_agent(&host, "agent:h/s/m", None);
        let got = host
            .claim_tree("/w/m", Utc::now(), Some("agent:h/s/m"), &[], HOUR)
            .await;
        assert!(got.is_err_and(|why| why.contains("a spawn claims it")));
    }

    /// #505 review: a spawn answered into the tree whose agent is not up yet is booting there;
    /// only its result names the tree, and it refuses the retire.
    #[tokio::test]
    async fn a_retire_is_refused_by_a_spawn_booting_into_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let id = spawn_of_agent(&host, "agent:h/s/d", None);
        let ok = Known::SpawnResult(SpawnResult {
            agent: "agent:h/s/d".into(),
            ok: true,
            pane: Some("w:9".into()),
            worktree: Some("/w/d".into()),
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
        let v = host.view().unwrap();
        assert!(v.state.spawns[&id].result().is_some_and(|r| r.ok));
        let got = host.claim_tree("/w/d", Utc::now(), None, &[], HOUR).await;
        assert!(got.is_err_and(|why| why.contains("not dead")));
    }

    /// #505 review D: an extra `reap_extras` decreed dead, whose owner nothing records, is
    /// taken; an owner that is up refuses the claim.
    #[tokio::test]
    async fn a_retire_claim_asks_only_whether_something_came_alive() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let now = Utc::now();
        let extra = ["agent:h/s/c".to_string()];
        let live = host.claim_tree("/w/c", now, None, &extra, HOUR).await;
        assert!(live.is_ok(), "an unrecorded owner is not alive");
        drop(live);
        let up = ["agent:h/s/a".to_string()];
        assert!(host.view().unwrap().state.agents.contains_key(&up[0]));
        let got = host.claim_tree("/w/a", now, None, &up, HOUR).await;
        assert!(got.is_err_and(|why| why.contains("not dead")));
    }

    /// An unended retire is ended by the scan itself, not only by a due sweep: a sweep that
    /// never runs must not leave the tree `Retiring` for good (#505 review, B).
    #[tokio::test]
    async fn the_scan_ends_an_unended_retire_without_a_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let at = chrono::Utc::now() - chrono::Duration::hours(2);
        let start = host.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: "/w/a".into(),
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
        let v = host.view().unwrap();
        assert!(
            !v.state
                .retiring
                .contains_key(&crate::state::worktree_key("h", "/w/a")),
            "the scan ended no retire"
        );
    }

    #[tokio::test]
    async fn the_view_a_scan_reads_has_its_unended_retires_ended() {
        let dir = tempfile::tempdir().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let at = chrono::Utc::now() - RETIRE_STUCK - chrono::Duration::minutes(1);
        let start = host.presence(Known::WorktreeRetiring(WorktreeRetiring {
            host: "h".into(),
            path: "/w/a".into(),
            by: "h".into(),
            at,
            agent: None,
        }));
        host.replica
            .lock()
            .unwrap()
            .append(&start.into_event())
            .unwrap();
        let key = crate::state::worktree_key("h", "/w/a");
        assert!(host.view().unwrap().state.retiring.contains_key(&key));
        let v = host.scan_view().await.unwrap();
        assert!(
            !v.state.retiring.contains_key(&key),
            "the scan read an unended retire"
        );
    }

    /// #438 end to end on a fake herdr: the proved dead tree's pane is closed and the tree
    /// removed; a lead's, an in-place spawn's, a stranger's-shell and a live owner's stay.
    #[tokio::test]
    async fn the_sweep_retires_only_a_proved_dead_agents_tree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, fake, _) = host_on_fake(dir.path(), "working").await;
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
                    agent: agent.into(),
                    ok: true,
                    pane: Some("w:9".into()),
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
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some("w:9".into()),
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
        // w9: dv's tree, dead 8 h, its shell tied by the worktree's label. w10: a shell in
        // fx's dead tree, but the pane is remembered as someone else's. A lead, an in-place
        // spawn and a live owner each hold a tree too.
        let (co1, wt1) = repo_tree(&root, "ret");
        let (_co2, wt2) = repo_tree(&root, "lead");
        let (_co3, wt3) = repo_tree(&root, "inplace");
        let (co4, wt4) = repo_tree(&root, "foreign");
        let (_co5, wt5) = repo_tree(&root, "live");
        spawned("agent:h/s/dv", "dv", &wt1, false, false);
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
        down("agent:h/s/fx");
        spawned("agent:h/s/lv", "lv", &wt5, false, false);
        host.agent_up(
            "w:11",
            &json!({ "name": "lv", "agent": "claude", "agent_status": "working" }),
        )
        .await;
        // A bare pane's shell: argv[0] `-<shell>`, no children, and reparented — its pane's
        // launcher gone — so `finish` counts it the dead agent's own and stops it.
        let shell = |wt: &Path| -> u32 {
            let out = std::process::Command::new("bash")
                .args([
                    "-c",
                    "bash -c 'exec -a -zsh sleep 600' </dev/null &>/dev/null & echo -n $!",
                ])
                .current_dir(wt)
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
        };
        let sh1 = shell(&wt1);
        let sh4 = shell(&wt4);
        *fake.list.lock().unwrap() = vec![
            a_listed(),
            json!({ "pane_id": "w9", "workspace_id": "w9ws", "agent": null,
                "agent_status": "unknown" }),
            json!({ "pane_id": "w10", "workspace_id": "w10ws", "agent": null,
                "agent_status": "unknown" }),
        ];
        *fake.shell_pids.lock().unwrap() =
            HashMap::from([("w9".into(), sh1 as u64), ("w10".into(), sh4 as u64)]);
        *fake.worktrees.lock().unwrap() = vec![json!({
            "path": wt1, "label": "dv #1", "open_workspace_id": "w9ws" })];
        host.panes.lock().unwrap().set_name("w10", "someone-else");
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
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(wt1.exists(), "refused while draining");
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
        unsafe {
            libc::kill(sh4 as i32, libc::SIGKILL);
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
            unsafe {
                libc::kill(sh1 as i32, libc::SIGKILL);
            }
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
            assert_eq!(*fake.closed.lock().unwrap(), vec!["w9".to_string()]);
        }
        for keep in [&wt2, &wt3, &wt4, &wt5] {
            assert!(keep.exists(), "{keep:?}");
        }
        let kept: Vec<&str> = rep.kept.iter().map(|(p, _, _)| p.as_str()).collect();
        assert!(
            kept.iter().any(|p| p.contains("foreign-wt")),
            "the stranger's shell keeps it: {rep:?}"
        );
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
        let (host, _fake, _) = fake_host_cfg(dir.path(), "idle", "claude", ("", false), None).await;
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
        let (host, _fake, _) =
            fake_host_cfg(dir.path(), "idle", "claude", ("", false), Some(cfg)).await;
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
        let (host, _fake, _) =
            fake_host_cfg(dir.path(), "idle", "claude", ("", false), Some(cfg)).await;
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
                for _ in 0..500 {
                    if sw2.job.as_ref().is_none_or(|j| j.is_finished()) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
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

    /// #442, the attribution half: a linked worktree of a connected repo whose directory
    /// names the one up agent here — its gitdir made while the agent was up — joins
    /// `agent-trees.json` with the fleet marker on it, and so does a cwd-sighted tree under
    /// the same proof. One made before the agent came up keeps its record but no marker,
    /// and survives its retire; a lead is never a claimant at all.
    #[tokio::test]
    async fn a_scan_attributes_and_marks_an_agents_own_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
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
        for (a, t) in [
            ("agent:h/s/x-1", &wt),
            ("agent:h/s/x-1", &wt2),
            ("agent:h/s/old", &wt3),
        ] {
            assert!(
                sw.attr[a].contains(&t.to_string_lossy().into_owned()),
                "{t:?} is recorded for {a}: {:?}",
                sw.attr
            );
        }
        for t in [&wt, &wt2] {
            assert_eq!(
                scan::marked_agent(&t.to_string_lossy()).as_deref(),
                Some("agent:h/s/x-1"),
                "{t:?} carries the fleet marker"
            );
        }
        assert!(
            scan::marked_agent(&wt3.to_string_lossy()).is_none(),
            "made before the agent was up: no marker"
        );
        assert!(
            scan::marked_agent(&wt4.to_string_lossy()).is_none()
                && !sw
                    .attr
                    .values()
                    .any(|s| s.contains(&wt4.to_string_lossy().into_owned())),
            "a lead claims and marks nothing: {:?}",
            sw.attr
        );
        let saved = crate::sweep::load(dir.path());
        assert!(saved["agent:h/s/x-1"].contains(&wt.to_string_lossy().into_owned()));
        assert!(
            !sw.dirty && sw.job.is_none(),
            "attribution saved, nothing due"
        );
        // The unproven record also survives the agent's retire.
        let mut rep = crate::sweep::Report::default();
        host.reap_extras(&mut rep, &sw.attr, &BTreeSet::new(), "agent:h/s/old")
            .await;
        assert!(wt3.exists(), "unproven, so kept: {rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.contains("pre-up") && w.contains("not made while it was up")),
            "{rep:?}"
        );
    }

    /// #442, the retire half: a retired agent's attributed extra trees go under the same
    /// guards as its own tree — the marker naming it, or a record under the scratch roots
    /// provably made while it was up. Another agent's marker, a live co-claimant, a
    /// spawn's own tree, and a record outside the up stretch are never its retire's to
    /// take.
    #[tokio::test]
    async fn a_retired_agents_extra_trees_go_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let dv = "agent:h/s/dv";
        // Marked for dv — wherever it sits, the marker makes it fleet-made.
        let (_co, wt) = repo_tree(&root, "extra");
        crate::sweep::mark(&wt.to_string_lossy(), dv);
        // An unmarked record from before the marker existed: under the scratch roots and
        // provably made while the agent was up, it still goes.
        let (_co2, wt2) = repo_tree(&root, "legacy");
        // Marked for another agent: its own retire's, not dv's.
        let (_co3, wt3) = repo_tree(&root, "other");
        crate::sweep::mark(&wt3.to_string_lossy(), "agent:h/s/fx");
        // A live agent is attributed to it too: kept, and said.
        let (_co4, wt4) = repo_tree(&root, "shared");
        crate::sweep::mark(&wt4.to_string_lossy(), dv);
        // A spawn's own tree: its own spawn's retire's, never an extra's.
        let (co5, wt5) = repo_tree(&root, "spawned");
        crate::sweep::mark(&wt5.to_string_lossy(), dv);
        // fx2's unmarked extra, under the roots but made after its stretch ended: kept.
        let (_co6, wt6) = repo_tree(&root, "stale");
        // Outside the scratch roots only the marker's proof takes a tree: `out` retires,
        // `bare` is kept.
        let out_root = tempfile::tempdir_in("/var/tmp").unwrap();
        let (_co7, wt7) = repo_tree(&out_root.path().canonicalize().unwrap(), "out");
        crate::sweep::mark(&wt7.to_string_lossy(), dv);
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
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some("w:9".into()),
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
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some("w:8".into()),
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
                    agent: agent.into(),
                    ok: true,
                    pane: Some("w:10".into()),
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
        assert!(!wt.exists(), "marked for it: {rep:?}");
        assert!(
            !wt2.exists(),
            "under the roots, made while it was up: {rep:?}"
        );
        assert!(wt3.exists(), "another agent's marker");
        assert!(wt4.exists(), "a live co-claimant: {rep:?}");
        assert!(wt5.exists(), "a spawn's own tree");
        assert!(
            !wt7.exists(),
            "marked, so outside the roots is fine: {rep:?}"
        );
        assert!(wt8.exists(), "unmarked and outside the roots: {rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.contains("bare-wt") && w.contains("outside the scratch roots")),
            "{rep:?}"
        );
        assert!(
            rep.removed.iter().any(|r| r.contains("extra-wt")),
            "{rep:?}"
        );
        assert!(
            rep.removed.iter().any(|r| r.contains("legacy-wt")),
            "{rep:?}"
        );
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
    async fn an_extra_tree_with_unpushed_work_is_stashed_reported_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (host, _fake, _) = host_on_fake(dir.path(), "working").await;
        let dv = "agent:h/s/dv";
        let (_co, wt) = repo_tree(&root, "unpushed");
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
        crate::sweep::mark(&wt.to_string_lossy(), dv);
        let mut attr: crate::sweep::Attribution = BTreeMap::new();
        attr.entry(dv.into())
            .or_default()
            .insert(wt.to_string_lossy().into_owned());
        let mut rep = crate::sweep::Report::default();
        host.reap_extras(&mut rep, &attr, &BTreeSet::new(), dv)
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
