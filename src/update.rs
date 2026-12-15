//! `agent-fleet self-update`: each host pulls the clone its binary was built from. A pull that
//! changes what the binary is built from rebuilds into its own binary's place and exits, so its
//! supervisor starts the new one.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;

use crate::client::{Client, Refused};
use crate::event::{Known, MsgSent, UpdateRequested, UpdateResult};
use crate::host::Host;
use crate::spawn::tail;
use crate::state::State;

/// The commit this binary was built from (`build.rs`); `None` outside a git checkout.
pub const COMMIT: Option<&str> = option_env!("AGENT_FLEET_COMMIT");
/// The checkout this binary was built from: `cargo install --path <clone>` compiles it in place.
pub(crate) const CLONE: &str = env!("CARGO_MANIFEST_DIR");
/// Exit status after a replace: non-zero, so `Restart=on-failure` and launchd's `KeepAlive`
/// (even with `SuccessfulExit=false`) both start the new binary.
pub const RESTART_STATUS: i32 = 75;
/// A request this old when the host first sees it is ignored: a host down at the time does not
/// rebuild by surprise later.
pub(crate) const REQUEST_MAX_AGE: chrono::Duration = chrono::Duration::minutes(15);
/// How long `self-update` waits for every host to run its new commit.
pub(crate) const WAIT: Duration = Duration::from_secs(20 * 60);

/// The first 7 characters of a commit, or `unknown`.
pub fn short(commit: Option<&str>) -> &str {
    commit.map_or("unknown", |c| c.get(..7).unwrap_or(c))
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// The clone's `main` is the commit this binary runs: nothing to do.
    Current(String),
    /// The pulled commits do not change the binary: the clone fast-forwarded, this commit still runs.
    Skipped { running: String, target: String },
    /// The binary at `exe` was replaced by a build of this commit; the process must restart.
    Replaced(String),
}

/// A fetch waits on the network, a build compiles: each gets a wall-clock limit, or a hung
/// credential prompt or compiler silences the host for good.
const PULL: Duration = Duration::from_secs(120);
const GIT: Duration = Duration::from_secs(60);
/// `<exe> --version`: a whole binary answers at once.
const VERSION: Duration = Duration::from_secs(10);
pub(crate) const BUILD: Duration = Duration::from_secs(30 * 60);
/// A `.agent-fleet-update-<pid>` untouched this long (more than `BUILD`) is assumed to be the
/// leftover of a killed update, not another host's build in progress.
const LEFTOVER: Duration = Duration::from_secs(45 * 60);
/// How long a finished update waits for spawns and handoffs in flight before it exits anyway: a
/// hung one must not keep the old binary running for good. Under the age at which a spawn
/// request is answered `expired` (`spawn::REQUEST_MAX_AGE`): one that arrives when the drain
/// starts must still be fresh for the new process.
const DRAIN_MAX: Duration = Duration::from_secs(10 * 60);
/// How long an update waits for another update in its clone (a build may take `BUILD`).
pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(35 * 60);
/// How often a host looks whether it is behind `origin/main`.
const CHECK_EVERY: Duration = Duration::from_secs(5 * 60);
/// How often a finished update looks for the work in flight to end.
const DRAIN_POLL: Duration = Duration::from_secs(1);

/// Runs `c` to the end, or kills its whole process group after `limit` (cargo and git start
/// children of their own). No git prompt (the environment applies to cargo too): under a
/// supervisor nobody can answer.
async fn limited(mut c: tokio::process::Command, limit: Duration) -> Result<std::process::Output> {
    c.env("GIT_TERMINAL_PROMPT", "0");
    crate::kill::limited(c, limit).await
}

/// What `exe --version` says, when it runs, exits 0 and names itself: proof that a replaced
/// binary is whole.
pub(crate) async fn binary_says(exe: &Path) -> Result<String> {
    let mut c = tokio::process::Command::new(exe);
    c.arg("--version");
    let out = limited(c, VERSION)
        .await
        .with_context(|| format!("run {} --version", exe.display()))?;
    if !out.status.success() {
        bail!("{} --version exited {}", exe.display(), out.status);
    }
    let says = String::from_utf8_lossy(&out.stdout).trim().to_string();
    // An empty or truncated file can "run" as an empty script and exit 0: it must say who it is.
    if !says.starts_with("agent-fleet ") {
        bail!("{} --version says {says:?}", exe.display());
    }
    Ok(says)
}

/// Whether a hub running `running` (full commit) may follow the build that `says` (its
/// `--version` line): only to the same commit or one built on top of it. An older or unrelated
/// build (a rollback), a commit git does not know, no clone to ask, a line with no commit: all
/// refuse, with the reason. Judged by git in `clone`.
pub(crate) async fn can_follow(
    clone: &Path,
    running: Option<&str>,
    says: &str,
) -> Result<(), Refusal> {
    let running = running
        .ok_or_else(|| Refusal::Definite("this hub does not know which commit it runs".into()))?;
    // `--version` prints `agent-fleet <version> <commit>`; the commit is the last word (a
    // leading paren is still accepted). A line with no commit ("agent-fleet 0.1.0") has none.
    let last = says.split_whitespace().last().unwrap_or_default();
    let new: String = last
        .trim_start_matches('(')
        .chars()
        .take_while(char::is_ascii_hexdigit)
        .collect();
    if new.len() < 7 || new.len() != last.trim_start_matches('(').trim_end_matches(')').len() {
        return Err(Refusal::Definite(format!(
            "it does not say which commit it is ({says:?})"
        )));
    }
    if running.starts_with(new.as_str()) {
        return Ok(());
    }
    let mut c = tokio::process::Command::new("git");
    c.arg("-C")
        .arg(clone)
        .args(["merge-base", "--is-ancestor", running, &new]);
    // 0: the running commit is an ancestor of the new one (newer); 1: not (older, or unrelated);
    // anything else (git missing, a timeout, a commit it has not fetched): cannot tell yet.
    let cannot = |why: String| {
        Refusal::Retry(format!(
            "git cannot tell whether {new} is newer than {} in {}: {why}",
            short(Some(running)),
            clone.display()
        ))
    };
    match limited(c, GIT).await {
        Ok(o) => match o.status.code() {
            Some(0) => Ok(()),
            Some(1) => Err(Refusal::Definite(format!(
                "it is an older or unrelated build ({says})"
            ))),
            _ => Err(cannot(format!(
                "git exited {}: {}",
                o.status,
                tail(String::from_utf8_lossy(&o.stderr).trim())
            ))),
        },
        Err(e) => Err(cannot(format!("{e:#}"))),
    }
}

/// Why a replaced binary is not followed. `Definite`: it is what it is (an older build, a log it
/// cannot read); the hub stops asking until the file is replaced again. `Retry`: nothing was
/// proved (a timeout, git unavailable); the hub asks again later.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Refusal {
    Definite(String),
    Retry(String),
}

impl Refusal {
    pub(crate) fn why(&self) -> &str {
        match self {
            Refusal::Definite(w) | Refusal::Retry(w) => w,
        }
    }
}

/// Runs `c`: Ok when it exits 0. It ran and failed: `Definite`, with what it said. It did not run
/// or did not finish: `Retry`.
pub(crate) async fn probe(c: tokio::process::Command, limit: Duration) -> Result<(), Refusal> {
    let out = limited(c, limit)
        .await
        .map_err(|e| Refusal::Retry(format!("{e:#}")))?;
    if out.status.success() {
        return Ok(());
    }
    let said = String::from_utf8_lossy(&out.stderr);
    let said = tail(said.trim());
    Err(Refusal::Definite(format!(
        "exited {}: {}",
        out.status,
        if said.is_empty() {
            "(no output)"
        } else {
            &said
        }
    )))
}

/// Whether git should be told `ssh -o BatchMode=yes`: not when the operator chose an ssh command
/// (`GIT_SSH_COMMAND` or `GIT_SSH`, or `core.sshCommand` in the clone), which BatchMode would override. Only
/// git's "not set" (exit 1) allows it: any other failure leaves the operator's setting alone.
async fn wants_batch_ssh(clone: &Path, env_set: bool) -> bool {
    if env_set {
        return false;
    }
    let mut c = tokio::process::Command::new("git");
    c.arg("-C")
        .arg(clone)
        .args(["config", "--get", "core.sshCommand"]);
    match limited(c, GIT).await.map(|o| o.status.code()) {
        Ok(Some(1)) => true,
        Ok(Some(0)) => false,
        other => {
            eprintln!(
                "agent-fleet host: update: cannot read core.sshCommand ({other:?}); leaving ssh as configured"
            );
            false
        }
    }
}

/// `git -C <clone> <args>`, told not to prompt for ssh when no ssh command is configured.
async fn git_command(clone: &Path, args: &[&str]) -> tokio::process::Command {
    let mut c = tokio::process::Command::new("git");
    c.arg("-C").arg(clone).args(args);
    // git takes its ssh from GIT_SSH_COMMAND, then core.sshCommand, then GIT_SSH.
    let chosen =
        std::env::var_os("GIT_SSH_COMMAND").is_some() || std::env::var_os("GIT_SSH").is_some();
    if wants_batch_ssh(clone, chosen).await {
        c.env("GIT_SSH_COMMAND", "ssh -o BatchMode=yes");
    }
    c
}

async fn git_in(clone: &Path, args: &[&str], limit: Duration) -> Result<String> {
    let c = git_command(clone, args).await;
    let out = limited(c, limit)
        .await
        .with_context(|| format!("git {}", args.join(" ")))?;
    if !out.status.success() {
        bail!(
            "git {} ({}): {}",
            args.join(" "),
            out.status,
            tail(String::from_utf8_lossy(&out.stderr).trim())
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// One update at a time per clone: the lock lives in the clone's git dir, so two hosts of one
/// machine never race on `git pull` or both build. An update waits for it (`wait`), the timer's
/// fetch does not. The file is only held, never read: dropping it releases the lock.
struct Lock(#[allow(dead_code)] crate::client::Held);

/// Takes the lock at once or fails.
async fn lock(clone: &Path) -> Result<Lock> {
    lock_for(clone, Duration::ZERO).await
}

/// Takes the lock, waiting up to `wait` for another update in the clone to end.
async fn lock_for(clone: &Path, wait: Duration) -> Result<Lock> {
    use rustix::fs::{FlockOperation, flock};
    let dir = git_in(clone, &["rev-parse", "--absolute-git-dir"], GIT).await?;
    let path = PathBuf::from(dir).join("agent-fleet-update.lock");
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match flock(&f, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(Lock(crate::client::Held(f))),
            Err(e) if e == rustix::io::Errno::WOULDBLOCK => {
                if tokio::time::Instant::now() >= deadline {
                    bail!("another update is running in {}", clone.display());
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => bail!("lock {}: {e}", path.display()),
        }
    }
}

/// Removes the build directories a killed update left next to the binary.
pub fn sweep(dir: &Path, older_than: Duration) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age >= older_than);
        let name = e.file_name().to_string_lossy().into_owned();
        // Another host of this machine may be building in it right now.
        let building = name
            .strip_prefix(".agent-fleet-update-")
            .and_then(|p| p.parse::<i32>().ok())
            .is_some_and(|pid| unsafe { libc::kill(pid, 0) } == 0);
        if old
            && !building
            && name.starts_with(".agent-fleet-update-")
            && let Err(err) = std::fs::remove_dir_all(e.path())
        {
            eprintln!("agent-fleet host: sweep {}: {err}", e.path().display());
        }
    }
}

/// Whether this path changes what `cargo install` builds. `Cargo.*` is the root glob: this is
/// one crate, and a manifest in a subdirectory is not its own.
fn affects_binary(path: &str) -> bool {
    path == "build.rs"
        || path == "src"
        || path.starts_with("src/")
        || (path.starts_with("Cargo.") && !path.contains('/'))
}

/// Whether `from..to` changes anything the binary is built from.
async fn binary_differs(clone: &Path, from: &str, to: &str) -> Result<bool> {
    let diff = git_in(clone, &["diff", "--name-only", "-z", from, to], GIT).await?;
    Ok(diff.split('\0').any(|p| !p.is_empty() && affects_binary(p)))
}

/// Whether `old` is an ancestor of `new` in `clone`.
async fn ancestor(clone: &Path, old: &str, new: &str) -> Result<bool> {
    let mut c = tokio::process::Command::new("git");
    c.arg("-C")
        .arg(clone)
        .args(["merge-base", "--is-ancestor", old, new]);
    let out = limited(c, GIT).await?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => bail!(
            "git merge-base ({}): {}",
            out.status,
            tail(String::from_utf8_lossy(&out.stderr).trim())
        ),
    }
}

/// Whether replacing the binary built from `running` with one built from `target` can change it.
/// Anything not proved otherwise rebuilds: a skipped build must never strand a source change.
async fn binary_change(clone: &Path, running: &str, target: &str) -> bool {
    if running == target {
        return false;
    }
    match ancestor(clone, running, target).await {
        Ok(true) => binary_differs(clone, running, target).await.unwrap_or(true),
        _ => true,
    }
}

/// Pulls `clone` (which must be on `main` with no uncommitted changes), and unless `running` is
/// already its head, builds it and renames the build over `exe`. A pull whose commits touch none
/// of `src/`, root `Cargo.*` or `build.rs` fast-forwards the clone but does not build. The old
/// binary stays as `<exe>.prev`: to roll back, rename it over `exe` and restart.
pub async fn update(clone: &Path, exe: &Path, running: Option<&str>) -> Result<Outcome> {
    update_waiting(clone, exe, running, LOCK_WAIT).await
}

async fn update_waiting(
    clone: &Path,
    exe: &Path,
    running: Option<&str>,
    wait: Duration,
) -> Result<Outcome> {
    // First: the checks below must hold while this update pulls. Another host of this machine
    // may be building in the same clone: wait for it rather than fail, or this host would
    // answer `failed` and, with nothing left to ask for, stay on the old binary.
    let _lock = lock_for(clone, wait).await?;
    let branch = git_in(clone, &["symbolic-ref", "--short", "HEAD"], GIT)
        .await
        .map_err(|e| {
            if format!("{e:#}").contains("not a symbolic ref") {
                anyhow!("{} is not on a branch", clone.display())
            } else {
                e
            }
        })?;
    if branch != "main" {
        bail!("{} is on {branch}, not main", clone.display());
    }
    if !git_in(
        clone,
        &["status", "--porcelain", "--untracked-files=no"],
        GIT,
    )
    .await?
    .is_empty()
    {
        bail!("{} has uncommitted changes", clone.display());
    }
    git_in(clone, &["fetch", "--quiet", "origin", "main"], PULL).await?;
    let target = git_in(clone, &["rev-parse", "origin/main"], GIT).await?;
    git_in(clone, &["merge", "--ff-only", &target], GIT).await?;
    let head = git_in(clone, &["rev-parse", "HEAD"], GIT).await?;
    if running == Some(head.as_str()) {
        return Ok(Outcome::Current(head));
    }
    if let Some(running) = running
        && !binary_change(clone, running, &head).await
    {
        return Ok(Outcome::Skipped {
            running: running.to_string(),
            target: head,
        });
    }
    let dir = exe.parent().context("the binary has no directory")?;
    // Built beside the binary, so the rename is atomic. Overwriting it in place kills the running
    // process on macOS (code signing).
    let root = dir.join(format!(".agent-fleet-update-{}", std::process::id()));
    clean(&root);
    // A supervised daemon's PATH may lack cargo; `cargo install` puts binaries next to it.
    let cargo = Some(dir.join("cargo"))
        .filter(|c| c.exists())
        .unwrap_or_else(|| PathBuf::from("cargo"));
    let mut build = tokio::process::Command::new(&cargo);
    build
        .args(["install", "--locked", "--path"])
        .arg(clone)
        .arg("--root")
        .arg(&root);
    let built = limited(build, BUILD)
        .await
        .with_context(|| format!("run {}", cargo.display()))
        .and_then(|out| {
            if !out.status.success() {
                bail!(
                    "cargo install: {}",
                    tail(String::from_utf8_lossy(&out.stderr).trim())
                );
            }
            Ok(())
        });
    let new = root.join("bin/agent-fleet");
    let built = match built {
        Ok(()) => reports(&new, &head).await,
        err => err,
    };
    let done = built.and_then(|()| {
        // The new binary has proved nothing past `--version` yet: keep the old one reachable.
        let prev = exe.with_file_name(format!(
            "{}.prev",
            exe.file_name().unwrap_or_default().to_string_lossy()
        ));
        // No rollback copy, no update.
        keep_prev(exe, &prev, true)?;
        std::fs::rename(&new, exe).with_context(|| format!("move the build to {}", exe.display()))
    });
    clean(&root);
    done?;
    Ok(Outcome::Replaced(head))
}

/// Fails unless the build at `new` runs and its `--version` names `head`: a build of anything
/// else, or one that does not start, never replaces the binary.
async fn reports(new: &Path, head: &str) -> Result<()> {
    let mut c = tokio::process::Command::new(new);
    c.arg("--version");
    let out = limited(c, GIT)
        .await
        .with_context(|| format!("run {} --version", new.display()))?;
    let said = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() || !said.split_whitespace().any(|w| w == head) {
        bail!(
            "the build reports {:?}, not {head}; the old binary is kept",
            said.trim()
        );
    }
    Ok(())
}

/// Removes a build directory; a leftover is logged, `sweep` retries it later.
fn clean(root: &Path) {
    if let Err(e) = std::fs::remove_dir_all(root)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("agent-fleet host: update: remove {}: {e}", root.display());
    }
}

/// Makes `prev` the old binary: a hard link (else a copy) under a temporary name, renamed over
/// the old `prev` only once whole, so a failed copy leaves the previous rollback copy intact.
fn keep_prev(exe: &Path, prev: &Path, link: bool) -> Result<()> {
    let tmp = prev.with_file_name(format!(
        "{}.tmp-{}",
        prev.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id()
    ));
    let _ = std::fs::remove_file(&tmp);
    let made = if link {
        std::fs::hard_link(exe, &tmp).or_else(|_| std::fs::copy(exe, &tmp).map(|_| ()))
    } else {
        std::fs::copy(exe, &tmp).map(|_| ())
    };
    let done = made.and_then(|()| std::fs::rename(&tmp, prev));
    // Renaming a link onto a link of the same file does nothing and leaves `tmp` behind.
    let _ = std::fs::remove_file(&tmp);
    done.map_err(|e| anyhow!("keep the old binary as {}: {e}", prev.display()))
}

/// The running binary's path. Linux names a binary replaced under it `<path> (deleted)`.
pub(crate) fn this_exe() -> Result<PathBuf> {
    let exe = std::env::current_exe()?;
    Ok(exe
        .to_str()
        .and_then(|s| s.strip_suffix(" (deleted)"))
        .map_or(exe.clone(), PathBuf::from))
}

/// The requests that ask `me` (or every host), it has not answered, still fresh enough to run,
/// with each request's time. The request id is the attempt id.
fn pending_for(s: &State, me: &str, now: chrono::DateTime<Utc>) -> Vec<Pending> {
    s.updates
        .iter()
        .filter(|(_, u)| {
            u.host.as_deref().is_none_or(|h| h == me)
                && !u.results.contains_key(me)
                && now - u.since < REQUEST_MAX_AGE
        })
        .map(|(id, u)| (id.clone(), u.since))
        .collect()
}

/// A request id and its time.
type Pending = (String, chrono::DateTime<Utc>);

/// The messages that tell the root coordinator a restart cut work off.
fn drain_warnings(s: &State, text: &str) -> Vec<MsgSent> {
    crate::watch::recipients(s, None)
        .into_iter()
        .map(|to| MsgSent {
            to,
            kind: "UPDATE".into(),
            reference: "update-drain".into(),
            text: text.to_string(),
            closes: Vec::new(),
            group: None,
        })
        .collect()
}

/// What a tick needs from its host, so the tick is testable with fakes.
trait Io {
    /// Requests not yet answered by this host, still fresh.
    /// `None` is a replica read error: it says nothing about the requests, so no local answer state may change on it.
    fn pending(&self) -> Option<Vec<Pending>>;
    /// Whether the answer was written.
    async fn publish(&self, id: &str, r: UpdateResult) -> bool;
    /// Writes an `update.requested` that asks this host only; whether it was written.
    async fn ask(&self) -> bool;
    /// Spawn or handoff work in flight that an exit would cut short.
    fn busy(&self) -> bool;
    /// What that work is.
    fn busy_work(&self) -> Vec<String>;
    /// Tells the root coordinator.
    async fn warn(&self, text: String);
    /// One line for the host's log.
    fn note(&self, line: String);
    /// One way: no new such work starts, until the process exits. `for_commit` names the binary
    /// the drain is for; the move is refused once the host already left `Serving`.
    fn drain(&self, for_commit: String, until: tokio::time::Instant);
    fn exit(&self, code: i32);
}

struct HostIo(Arc<Host>);

impl Io for HostIo {
    fn pending(&self) -> Option<Vec<Pending>> {
        match self.0.view() {
            Ok(v) => Some(pending_for(&v.state, &self.0.cfg.host, Utc::now())),
            Err(err) => {
                eprintln!("agent-fleet host: replica: {err}");
                None
            }
        }
    }

    async fn publish(&self, id: &str, r: UpdateResult) -> bool {
        self.0
            .publish(self.0.presence(Known::UpdateResult(r)).re(id))
            .await
    }

    async fn ask(&self) -> bool {
        let body = Known::UpdateRequested(UpdateRequested {
            host: Some(self.0.cfg.host.clone()),
            target: None,
        });
        self.0.publish(self.0.presence(body)).await
    }

    fn busy(&self) -> bool {
        self.0.is_busy()
    }

    fn busy_work(&self) -> Vec<String> {
        self.0.busy_work()
    }

    fn note(&self, line: String) {
        eprintln!("agent-fleet host: {line}");
    }

    async fn warn(&self, text: String) {
        let view = match self.0.view() {
            Ok(v) => v,
            Err(e) => {
                eprintln!("agent-fleet host: update: cannot tell the coordinator: {e:#}");
                return;
            }
        };
        let msgs = drain_warnings(&view.state, &text);
        if msgs.is_empty() {
            eprintln!("agent-fleet host: update: no root coordinator to tell");
        }
        for m in msgs {
            self.0.publish(self.0.presence(Known::MsgSent(m))).await;
        }
    }

    fn drain(&self, for_commit: String, until: tokio::time::Instant) {
        self.0.drain(for_commit, until);
    }

    fn exit(&self, code: i32) {
        self.0.finish_draining();
        std::process::exit(code)
    }
}

/// One host's state for one update request. The request id is the attempt id; every move goes
/// through `next`, so a repeated scan cannot run it twice and a late publish cannot rewrite it.
#[derive(Debug, Clone, PartialEq)]
enum Step {
    Pending,
    Updating {
        since: chrono::DateTime<Utc>,
    },
    Answer {
        result: UpdateResult,
        written: bool,
    },
    Draining {
        until: tokio::time::Instant,
        result: UpdateResult,
    },
    Exiting,
}

#[derive(Debug, Clone, PartialEq)]
enum StepEvent {
    Start {
        since: chrono::DateTime<Utc>,
    },
    Finished {
        result: UpdateResult,
    },
    Replaced {
        result: UpdateResult,
        until: tokio::time::Instant,
    },
    Published,
    Exit,
}

impl Step {
    /// The one transition table. A refused move changes nothing; side effects happen only after
    /// the caller has applied the move it names.
    fn next(&self, event: StepEvent) -> Option<Self> {
        match (self, event) {
            (Self::Pending, StepEvent::Start { since }) => Some(Self::Updating { since }),
            (Self::Updating { .. }, StepEvent::Finished { result }) => Some(Self::Answer {
                result,
                written: false,
            }),
            (Self::Updating { .. }, StepEvent::Replaced { result, until }) => {
                Some(Self::Draining { result, until })
            }
            (
                Self::Answer {
                    result,
                    written: false,
                },
                StepEvent::Published,
            ) => Some(Self::Answer {
                result: result.clone(),
                written: true,
            }),
            (Self::Draining { .. }, StepEvent::Exit) => Some(Self::Exiting),
            _ => None,
        }
    }
}

/// The process-local state of every request this process has started or answered.
#[derive(Default)]
struct HostUpdates {
    steps: BTreeMap<String, Step>,
}

impl HostUpdates {
    /// Apply `event` to `id` through the table. An absent entry is the input state `Pending`.
    /// Returns whether the move was legal.
    fn apply(&mut self, id: &str, event: StepEvent) -> bool {
        let from = self.steps.get(id).cloned().unwrap_or(Step::Pending);
        let Some(to) = from.next(event) else {
            return false;
        };
        self.steps.insert(id.to_string(), to);
        true
    }

    fn started(&self, id: &str) -> bool {
        self.steps.contains_key(id)
    }

    fn unwritten(&self) -> Vec<(String, UpdateResult)> {
        self.steps
            .iter()
            .filter_map(|(id, step)| match step {
                Step::Answer {
                    result,
                    written: false,
                } => Some((id.clone(), result.clone())),
                _ => None,
            })
            .collect()
    }
}

/// The timer's memory.
#[derive(Default)]
struct Timer {
    last: Option<tokio::time::Instant>,
    /// The `origin/main` commit this host last asked itself to update to. A target that failed
    /// to build is not asked for again until `origin/main` moves.
    asked_for: Option<String>,
    /// Since when the fetch has found `origin/main` ahead of this binary's commit; `host.health`
    /// reports it, so `doctor` sees a fleet that agrees on an old commit.
    behind_since: Option<chrono::DateTime<Utc>>,
}

/// What a tick runs against.
struct Ctx<'a> {
    me: &'a str,
    clone: &'a Path,
    /// This binary's path; when it cannot be told, every request is answered with the error.
    exe: &'a Result<PathBuf>,
    running: Option<&'a str>,
    poll: Duration,
    drain_max: Duration,
    /// How often the timer looks at `origin/main`.
    check_every: Duration,
}

/// Executes each request this host has not answered and answers `update.result`. Once the binary
/// was replaced it stops new spawns and handoffs, waits (at most `drain_max`) for those in
/// flight, then exits with `RESTART_STATUS`. Every request moves through `HostUpdates`' one
/// transition table; an answer that was not written stays in `Answer{written:false}` until it is,
/// independent of replica hiccups and request age.
async fn tick<I: Io>(io: &I, c: &Ctx<'_>, updates: &mut HostUpdates) {
    let Some(pending) = io.pending() else {
        return;
    };
    // Answers that were not written are sent again as they are: the update is not run twice.
    for (id, result) in updates.unwritten() {
        if io.publish(&id, result).await {
            updates.apply(&id, StepEvent::Published);
        }
    }
    for (id, since) in pending {
        if updates.started(&id) {
            continue;
        }
        if !updates.apply(&id, StepEvent::Start { since }) {
            continue;
        }
        let done = match c.exe {
            Ok(exe) => update(c.clone, exe, c.running).await,
            Err(err) => Err(anyhow!("cannot tell this binary's path: {err:#}")),
        };
        let (commit, error, replaced) = match done {
            Ok(Outcome::Current(head)) => {
                io.note(format!("update: already at {}", short(Some(&head))));
                (Some(head), None, false)
            }
            Ok(Outcome::Skipped { running, target }) => {
                io.note(format!(
                    "update: {} does not change the binary; still at {}",
                    short(Some(&target)),
                    short(Some(&running))
                ));
                (Some(running), None, false)
            }
            Ok(Outcome::Replaced(head)) => {
                io.note(format!(
                            "update: built and installed {} (was {}); restarting once spawns and handoffs in flight end",
                            short(Some(&head)),
                            short(c.running)
                        ));
                (Some(head), None, true)
            }
            // The commit it still runs: a failure leaves it as it was.
            Err(err) => {
                let why = tail(&format!("{err:#}"));
                io.note(format!("update: failed: {why}"));
                (c.running.map(String::from), Some(why), false)
            }
        };
        let result = UpdateResult {
            host: c.me.to_string(),
            ok: error.is_none(),
            commit,
            error,
        };
        let until = tokio::time::Instant::now() + c.drain_max;
        let event = if replaced {
            StepEvent::Replaced {
                result: result.clone(),
                until,
            }
        } else {
            StepEvent::Finished {
                result: result.clone(),
            }
        };
        updates.apply(&id, event);
        let mut written = io.publish(&id, result.clone()).await;
        if !replaced {
            if written {
                updates.apply(&id, StepEvent::Published);
            } else {
                eprintln!("agent-fleet host: update.result for {id} not written; retrying");
            }
            continue;
        }
        if !written {
            eprintln!(
                "agent-fleet host: update.result for {id} not written; the restarted host answers it"
            );
        }
        // A spawn cut off by the exit is answered "host restarted" and not run again.
        let for_commit = result.commit.clone().unwrap_or_default();
        io.drain(for_commit, until);
        while io.busy() {
            if !written {
                written = io.publish(&id, result.clone()).await;
            }
            if tokio::time::Instant::now() >= until {
                let text = format!(
                    "{}: self-update restarts this host after {} min with work still running: {}. A spawn cut off by it is answered \"host restarted\" and must be re-requested; its worktree may stay.",
                    c.me,
                    c.drain_max.as_secs() / 60,
                    io.busy_work().join(", ")
                );
                eprintln!("agent-fleet host: {text}");
                io.warn(text).await;
                break;
            }
            tokio::time::sleep(c.poll).await;
        }
        // The last try: a request older than `REQUEST_MAX_AGE` is not answered after the restart.
        if !written {
            io.publish(&id, result).await;
        }
        eprintln!("agent-fleet host: binary replaced; exiting for the supervisor to restart");
        updates.apply(&id, StepEvent::Exit);
        io.exit(RESTART_STATUS);
        return;
    }
}

/// `origin/main` when this binary's commit is an ancestor of it and not it: the host is behind.
/// The caller holds the clone's lock for the fetch.
async fn behind(clone: &Path, running: Option<&str>) -> Result<Option<String>> {
    let Some(running) = running else {
        return Ok(None);
    };
    git_in(clone, &["fetch", "--quiet", "origin", "main"], PULL).await?;
    let target = git_in(clone, &["rev-parse", "origin/main"], GIT).await?;
    if target == running {
        return Ok(None);
    }
    // Behind only when the commits change what the binary is built from. A docs-only
    // `origin/main` is not a reason to restart, and does not start `behind_since`.
    if !ancestor(clone, running, "origin/main").await? {
        return Ok(None);
    }
    if binary_differs(clone, running, &target)
        .await
        .unwrap_or(true)
    {
        Ok(Some(target))
    } else {
        Ok(None)
    }
}

/// Every `check_every`: when this host's commit is behind `origin/main`, ask this host (and no
/// other) to update, once per target. The request is run by `tick` like any other.
async fn timer<I: Io>(io: &I, c: &Ctx<'_>, t: &mut Timer) {
    let now = tokio::time::Instant::now();
    if t.last.is_some_and(|l| now - l < c.check_every) {
        return;
    }
    t.last = Some(now);
    // A request for this host is already waiting: let it run first.
    if io.pending().is_none_or(|p| !p.is_empty()) {
        return;
    }
    // Another update running means nothing to say now; what is known about being behind stays.
    let Ok(_lock) = lock(c.clone).await else {
        return;
    };
    match behind(c.clone, c.running).await {
        Ok(Some(target)) => {
            t.behind_since.get_or_insert_with(Utc::now);
            if t.asked_for.as_deref() != Some(target.as_str()) && io.ask().await {
                io.note(format!(
                    "update: running {}, origin/main is {}; asked this host to update",
                    short(c.running),
                    short(Some(&target))
                ));
                t.asked_for = Some(target);
            }
        }
        Ok(None) => t.behind_since = None,
        // A failed fetch tells nothing: the clock keeps running.
        Err(e) => eprintln!("agent-fleet host: update check: {e:#}"),
    }
}

pub async fn update_loop(host: Arc<Host>) {
    let exe = this_exe();
    match &exe {
        Ok(exe) => {
            if let Some(dir) = exe.parent() {
                sweep(dir, LEFTOVER);
            }
        }
        Err(err) => eprintln!("agent-fleet host: update: {err:#}"),
    }
    let me = host.cfg.host.clone();
    let io = HostIo(host.clone());
    let mut updates = HostUpdates::default();
    let mut timer_state = Timer::default();
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let c = Ctx {
            me: &me,
            clone: Path::new(CLONE),
            exe: &exe,
            running: COMMIT,
            poll: DRAIN_POLL,
            drain_max: DRAIN_MAX,
            check_every: CHECK_EVERY,
        };
        tick(&io, &c, &mut updates).await;
        timer(&io, &c, &mut timer_state).await;
        host.set_behind(timer_state.behind_since);
    }
}

/// Follows the hub until each of `hosts` answered `update.result` and reports, in
/// `host.health`, the commit it named. Fails if any refused or did not get there in time.
pub async fn wait(client: &Client, id: &str, hosts: &[String]) -> Result<()> {
    wait_with(|| client.state(), id, hosts, Duration::from_secs(2), WAIT).await
}

async fn wait_with<F, Fut>(
    fetch: F,
    id: &str,
    hosts: &[String],
    poll: Duration,
    limit: Duration,
) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<State>>,
{
    let deadline = tokio::time::Instant::now() + limit;
    // host → whether it got there
    let mut done: BTreeMap<&str, bool> = BTreeMap::new();
    let mut last = None;
    let mut last_err: Option<String> = None;
    loop {
        match fetch().await {
            Ok(s) => {
                for h in hosts {
                    if done.contains_key(h.as_str()) {
                        continue;
                    }
                    let Some(r) = s.updates.get(id).and_then(|u| u.results.get(h)) else {
                        continue;
                    };
                    let runs = s.hosts.get(h).and_then(|x| x.commit.as_deref());
                    if !r.ok() {
                        println!("{h}  refused: {}", r.error().unwrap_or("?"));
                        done.insert(h, false);
                    } else if runs == r.commit() {
                        println!("{h}  runs {}", short(runs));
                        done.insert(h, true);
                    }
                }
                last = Some(s);
            }
            Err(e) if e.downcast_ref::<Refused>().is_some() => {
                bail!("waiting for the update results: {e:#}");
            }
            Err(e) => {
                let e = format!("{e:#}");
                if last_err.as_deref() != Some(e.as_str()) {
                    eprintln!("waiting: the hub did not answer: {e}");
                    last_err = Some(e);
                }
            }
        }
        if done.len() == hosts.len() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            for h in hosts.iter().filter(|h| !done.contains_key(h.as_str())) {
                let s = last.as_ref();
                let runs = s
                    .and_then(|s| s.hosts.get(h))
                    .and_then(|x| x.commit.as_deref());
                match s.and_then(|s| s.updates.get(id)?.results.get(h)) {
                    None => println!("{h}  no answer (still runs {})", short(runs)),
                    Some(r) => println!(
                        "{h}  built {} but still runs {} — did its supervisor restart it?",
                        short(r.commit()),
                        short(runs)
                    ),
                }
            }
            bail!(
                "not every host runs its new build after {} min{}",
                limit.as_secs() / 60,
                last_err
                    .map(|e| format!(" (the hub's last error: {e})"))
                    .unwrap_or_default()
            );
        }
        tokio::time::sleep(poll).await;
    }
    if done.values().any(|ok| !ok) {
        bail!("some hosts refused the update");
    }
    Ok(())
}

/// Every `agent-fleet` file on `path`, in PATH order, each once (a directory listed twice, or a
/// link to a file already seen, is one).
pub fn on_path(path: &std::ffi::OsStr) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    std::env::split_paths(path)
        .map(|d| d.join("agent-fleet"))
        // As the shell sees it: a file without an execute bit is passed over.
        .filter(|p| {
            use std::os::unix::fs::PermissionsExt;
            p.metadata()
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .filter(|p| seen.insert(std::fs::canonicalize(p).unwrap_or_else(|_| p.clone())))
        .collect()
}

/// The warning when the first `agent-fleet` on PATH is not the installed build `commit`, the one
/// this host runs (#332): an earlier copy shadows it, and every call through PATH runs the copy.
/// `hits` are each file on PATH, in order, with what its `--version` says. Names both; nothing
/// is ever removed for the caller. With no file on PATH that is the build, nothing is claimed.
pub fn shadowed(hits: &[(PathBuf, String)], commit: &str) -> Option<String> {
    let runs = |says: &str| says.split_whitespace().any(|w| w == commit);
    let (first, says) = hits.first()?;
    if runs(says) {
        return None;
    }
    // Only a later file that is the build proves a shadow: with none, the host may simply not
    // have restarted onto what PATH holds yet (an update in flight).
    let (installed, is) = hits.iter().find(|(_, s)| runs(s))?;
    Some(format!(
        "{} ({says}) comes first on PATH and shadows the installed build {} ({is}); every \
         agent-fleet call here runs the first one. Move or remove it by hand (agent-fleet never \
         deletes it)",
        first.display(),
        installed.display()
    ))
}

/// `shadowed` for this process's PATH, as the shell that ran it sees PATH.
pub async fn path_check(commit: &str) -> Option<String> {
    let mut hits = Vec::new();
    for p in on_path(&std::env::var_os("PATH").unwrap_or_default()) {
        let says = binary_says(&p)
            .await
            .unwrap_or_else(|e| format!("does not run: {e:#}"));
        hits.push((p, says));
    }
    shadowed(&hits, commit)
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_stale_copy_first_on_path_is_named_with_the_installed_one() {
        let new = "98c63c8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let hit = |p: &str, c: &str| (PathBuf::from(p), format!("agent-fleet 0.1.0 {c}"));
        assert_eq!(shadowed(&[hit("/c/agent-fleet", new)], new), None);
        assert_eq!(shadowed(&[], new), None, "none on PATH: nothing shadows");
        let w = shadowed(
            &[
                hit("/l/agent-fleet", "b38bb50bbbb"),
                hit("/c/agent-fleet", new),
            ],
            new,
        )
        .unwrap();
        assert!(
            w.starts_with("/l/agent-fleet (agent-fleet 0.1.0 b38bb50bbbb) comes first"),
            "{w}"
        );
        assert!(
            w.contains("shadows the installed build /c/agent-fleet"),
            "{w}"
        );
        assert!(w.contains("never deletes"), "{w}");
        // Nothing on PATH is the build yet (the host has not restarted onto it): no claim.
        let old = "b38bb50bbbb";
        assert_eq!(
            shadowed(
                &[hit("/l/agent-fleet", old), hit("/c/agent-fleet", old)],
                new
            ),
            None
        );
    }

    #[test]
    fn on_path_lists_each_file_once_in_path_order() {
        let t = tempfile::tempdir().unwrap();
        let (a, b, none) = (
            t.path().join("a"),
            t.path().join("b"),
            t.path().join("none"),
        );
        for d in [&a, &b, &none] {
            std::fs::create_dir(d).unwrap();
        }
        use std::os::unix::fs::PermissionsExt;
        for d in [&a, &b, &none] {
            let f = d.join("agent-fleet");
            std::fs::write(&f, "").unwrap();
            let mode = if d == &none { 0o644 } else { 0o755 };
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let path = std::env::join_paths([&none, &b, &a, &b]).unwrap();
        assert_eq!(
            on_path(&path),
            vec![b.join("agent-fleet"), a.join("agent-fleet")]
        );
    }
    use super::*;
    use std::process::Command;

    fn sh(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// An origin with one commit on `main`, a clone of it, and a binary dir with a fake `cargo`
    /// that "builds" a script whose `--version` names the clone's head.
    fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        fixture_with(&builds(r#""$(git -C "$src" rev-parse HEAD)""#))
    }

    /// A fake `cargo install` body whose build answers `--version` with `commit` (shell words).
    fn builds(commit: &str) -> String {
        format!(
            r#"while [ $# -gt 0 ]; do case $1 in --root) root=$2;; --path) src=$2;; esac; shift; done
mkdir -p "$root/bin"
printf '#!/bin/sh\necho agent-fleet 0.1.0 %s\n' {commit} > "$root/bin/agent-fleet"
chmod +x "$root/bin/agent-fleet"
"#
        )
    }

    fn fixture_with(cargo_body: &str) -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        let t = tempfile::tempdir().unwrap();
        let origin = t.path().join("origin");
        std::fs::create_dir(&origin).unwrap();
        sh(&origin, &["init", "-q", "-b", "main"]);
        std::fs::write(origin.join("f"), "1").unwrap();
        sh(&origin, &["add", "f"]);
        sh(&origin, &["commit", "-qm", "one"]);
        let clone = t.path().join("clone");
        sh(
            t.path(),
            &[
                "clone",
                "-q",
                origin.to_str().unwrap(),
                clone.to_str().unwrap(),
            ],
        );
        let bin = t.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let cargo = bin.join("cargo");
        crate::write_script(&cargo, &format!("#!/bin/sh\n{cargo_body}"));
        let exe = bin.join("agent-fleet");
        std::fs::write(&exe, "old").unwrap();
        (t, origin, clone, exe)
    }

    #[tokio::test]
    async fn a_dirty_clone_or_one_off_main_is_refused_and_the_binary_untouched() {
        let (_t, _origin, clone, exe) = fixture();
        std::fs::write(clone.join("f"), "edited").unwrap();
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("uncommitted changes"),
            "{err:#}"
        );
        sh(&clone, &["checkout", "-q", "f"]);
        sh(&clone, &["checkout", "-qb", "feature"]);
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("is on feature, not main"),
            "{err:#}"
        );
        sh(&clone, &["checkout", "-q", "--detach"]);
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(format!("{err:#}").contains("not on a branch"), "{err:#}");
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
    }

    #[tokio::test]
    async fn it_pulls_main_builds_and_renames_the_build_over_the_binary() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        // An untracked file is not a dirty clone.
        std::fs::write(clone.join("scratch"), "x").unwrap();
        assert_eq!(
            update(&clone, &exe, Some(&first)).await.unwrap(),
            Outcome::Current(first.clone()),
            "nothing new: no build"
        );
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
        newer(&origin);
        let second = sh(&origin, &["rev-parse", "HEAD"]);
        assert_eq!(
            update(&clone, &exe, Some(&first)).await.unwrap(),
            Outcome::Replaced(second.clone())
        );
        assert!(std::fs::read_to_string(&exe).unwrap().contains(&second));
        let left: Vec<_> = std::fs::read_dir(exe.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left.len(), 3, "cargo, the binary, its .prev: {left:?}");
        let prev = exe.with_file_name("agent-fleet.prev");
        assert_eq!(
            std::fs::read_to_string(prev).unwrap(),
            "old",
            "rollback copy"
        );
    }

    #[tokio::test]
    async fn a_change_outside_the_binary_fast_forwards_but_does_not_build() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        std::fs::write(origin.join("README.md"), "docs\n").unwrap();
        sh(&origin, &["add", "README.md"]);
        sh(&origin, &["commit", "-qm", "docs"]);
        let target = sh(&origin, &["rev-parse", "HEAD"]);
        assert!(update(&clone, &exe, Some(&first)).await.is_ok());
        assert_eq!(
            std::fs::read_to_string(&exe).unwrap(),
            "old",
            "nothing that changes the binary: no build"
        );
        assert!(!exe.with_file_name("agent-fleet.prev").exists());
        assert_eq!(
            sh(&clone, &["rev-parse", "HEAD"]),
            target,
            "the clone still fast-forwards"
        );
    }

    #[test]
    fn only_source_manifests_and_the_build_script_count_as_binary_changes() {
        for path in [
            "src",
            "src/main.rs",
            "src/nested/x.rs",
            "Cargo.toml",
            "Cargo.lock",
            "Cargo.config",
            "build.rs",
        ] {
            assert!(affects_binary(path), "{path}");
        }
        for path in [
            "README.md",
            "docs/PROTOCOL.md",
            "schema/agent-fleet.schema.json",
            "nested/Cargo.toml",
            "cargo.toml",
            "build",
        ] {
            assert!(!affects_binary(path), "{path}");
        }
    }

    #[tokio::test]
    async fn a_source_change_after_a_skipped_one_still_builds() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        commit_file(&origin, "README.md", "docs\n", "docs");
        assert!(matches!(
            update(&clone, &exe, Some(&first)).await.unwrap(),
            Outcome::Skipped { .. }
        ));
        newer(&origin);
        let target = sh(&origin, &["rev-parse", "HEAD"]);
        assert_eq!(
            update(&clone, &exe, Some(&first)).await.unwrap(),
            Outcome::Replaced(target)
        );
    }

    #[tokio::test]
    async fn a_failed_source_build_is_not_forgotten_when_only_docs_follow() {
        let t = tempfile::tempdir().unwrap();
        let builds = t.path().join("builds");
        let (_f, origin, clone, exe) = fixture_with(&format!(
            "echo x >> {}; echo 'error: boom' >&2; exit 1\n",
            builds.display()
        ));
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        newer(&origin);
        assert!(update(&clone, &exe, Some(&first)).await.is_err());
        commit_file(&origin, "README.md", "docs\n", "docs");
        assert!(update(&clone, &exe, Some(&first)).await.is_err());
        assert_eq!(
            std::fs::read_to_string(&builds).unwrap().lines().count(),
            2,
            "the docs commit did not erase the source change already pulled"
        );
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn a_failed_cargo_keeps_the_old_binary_and_leaves_nothing() {
        let (_t, origin, clone, exe) = fixture_with("echo 'error: boom' >&2; exit 101\n");
        newer(&origin);
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("cargo install: error: boom"),
            "{err:#}"
        );
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
        let left: Vec<_> = std::fs::read_dir(exe.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(left.len(), 2, "no build dir, no .prev: {left:?}");
    }

    #[tokio::test]
    async fn a_build_reporting_another_commit_is_never_installed() {
        let (_t, origin, clone, exe) = fixture_with(&builds(&"0".repeat(40)));
        newer(&origin);
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("the old binary is kept"),
            "{err:#}"
        );
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
        let left: Vec<_> = std::fs::read_dir(exe.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(
            left.len(),
            2,
            "cargo and the binary, no build, no .prev: {left:?}"
        );
    }

    #[tokio::test]
    async fn a_diverged_clone_is_refused_and_the_binary_untouched() {
        let (_t, origin, clone, exe) = fixture();
        std::fs::write(clone.join("f"), "local").unwrap();
        sh(&clone, &["commit", "-qam", "local"]);
        std::fs::write(origin.join("f"), "2").unwrap();
        sh(&origin, &["commit", "-qam", "two"]);
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(format!("{err:#}").contains("git merge"), "{err:#}");
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
    }

    #[tokio::test]
    async fn a_second_update_in_one_clone_is_refused_while_the_first_holds_the_lock() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let held = lock(&clone).await.unwrap();
        let err = update_waiting(&clone, &exe, None, Duration::from_millis(300))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("another update is running"),
            "{err:#}"
        );
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
        drop(held);
        assert!(update(&clone, &exe, None).await.is_ok());
    }

    #[tokio::test]
    async fn an_update_waits_for_a_sibling_in_the_clone_instead_of_failing() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let held = lock(&clone).await.unwrap();
        let (done, _) = tokio::join!(
            update_waiting(&clone, &exe, None, Duration::from_secs(10)),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                drop(held);
            }
        );
        assert!(matches!(done.unwrap(), Outcome::Replaced(_)));
    }

    #[tokio::test]
    async fn a_command_past_its_limit_is_killed_with_its_children_and_never_prompts() {
        let t = tempfile::tempdir().unwrap();
        let mark = t.path().join("late");
        let mut c = tokio::process::Command::new("sh");
        c.arg("-c")
            .arg(format!("(sleep 1; touch {}) & sleep 30", mark.display()));
        let started = std::time::Instant::now();
        let e = limited(c, Duration::from_millis(300)).await.unwrap_err();
        assert!(format!("{e}").contains("timed out"), "{e}");
        assert!(started.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(1300)).await;
        assert!(!mark.exists(), "the child died with the group");
        let mut c = tokio::process::Command::new("sh");
        c.arg("-c").arg("echo $GIT_TERMINAL_PROMPT");
        let out = limited(c, Duration::from_secs(5)).await.unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "0");
    }

    #[test]
    fn sweep_removes_old_build_dirs_of_dead_processes_only() {
        let t = tempfile::tempdir().unwrap();
        let dead = t.path().join(".agent-fleet-update-123456789");
        let live = t
            .path()
            .join(format!(".agent-fleet-update-{}", std::process::id()));
        std::fs::create_dir(&dead).unwrap();
        std::fs::create_dir(&live).unwrap();
        std::fs::create_dir(t.path().join("keep")).unwrap();
        sweep(t.path(), Duration::from_secs(3600));
        assert!(dead.exists(), "too young");
        sweep(t.path(), Duration::ZERO);
        assert!(!dead.exists());
        assert!(live.exists(), "its process is alive: a build in progress");
        assert!(t.path().join("keep").exists());
    }

    /// A host with the log and the exit faked.
    #[derive(Default)]
    struct Fake {
        pending: std::cell::RefCell<Vec<String>>,
        replica_error: std::cell::Cell<bool>,
        log: std::cell::RefCell<Vec<String>>,
        busy: std::cell::Cell<bool>,
        drop_publish: std::cell::Cell<bool>,
        asked: std::cell::Cell<usize>,
        ask_fails: std::cell::Cell<bool>,
        notes: std::cell::RefCell<Vec<String>>,
        results: std::cell::RefCell<Vec<UpdateResult>>,
    }

    impl Io for Fake {
        fn pending(&self) -> Option<Vec<Pending>> {
            (!self.replica_error.get()).then(|| {
                self.pending
                    .borrow()
                    .iter()
                    .map(|id| (id.clone(), Utc::now()))
                    .collect()
            })
        }
        async fn publish(&self, id: &str, r: UpdateResult) -> bool {
            self.log
                .borrow_mut()
                .push(format!("publish {id} ok={}", r.ok));
            self.results.borrow_mut().push(r);
            if !self.drop_publish.get() {
                self.pending.borrow_mut().retain(|p| p != id);
            }
            !self.drop_publish.get()
        }
        async fn ask(&self) -> bool {
            self.log.borrow_mut().push("ask".into());
            if self.ask_fails.get() {
                return false;
            }
            let n = self.asked.get() + 1;
            self.asked.set(n);
            self.pending.borrow_mut().push(format!("own{n}"));
            true
        }
        fn busy(&self) -> bool {
            self.busy.get()
        }
        fn busy_work(&self) -> Vec<String> {
            vec!["spawn of agent:h/s/x".into()]
        }
        fn note(&self, line: String) {
            self.notes.borrow_mut().push(line);
        }
        async fn warn(&self, text: String) {
            self.log.borrow_mut().push(format!("warn {text}"));
        }
        fn drain(&self, _for_commit: String, _until: tokio::time::Instant) {
            self.log.borrow_mut().push("drain".into());
        }
        fn exit(&self, code: i32) {
            self.log.borrow_mut().push(format!("exit {code}"));
        }
    }

    const POLL: Duration = Duration::from_millis(10);

    fn ctx<'a>(clone: &'a Path, exe: &'a Result<PathBuf>, running: Option<&'a str>) -> Ctx<'a> {
        Ctx {
            me: "h",
            clone,
            exe,
            running,
            poll: POLL,
            drain_max: Duration::from_secs(30),
            check_every: Duration::ZERO,
        }
    }

    fn commit_file(origin: &Path, path: &str, content: &str, message: &str) {
        let file = origin.join(path);
        if let Some(parent) = file.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(file, content).unwrap();
        sh(origin, &["add", path]);
        sh(origin, &["commit", "-qm", message]);
    }

    fn newer(origin: &Path) {
        commit_file(origin, "src/main.rs", "fn main() {}\n", "two");
    }

    #[tokio::test]
    async fn the_exit_waits_for_the_work_in_flight_and_nothing_new_starts() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        io.busy.set(true);
        let mut seen = HostUpdates::default();
        let c = ctx(&clone, &exe, None);
        tokio::join!(tick(&io, &c, &mut seen), async {
            while !io.log.borrow().contains(&"drain".to_string()) {
                tokio::time::sleep(POLL).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                *io.log.borrow(),
                ["publish r1 ok=true", "drain"],
                "answered and draining, not gone"
            );
            io.busy.set(false);
        });
        assert_eq!(*io.log.borrow(), ["publish r1 ok=true", "drain", "exit 75"]);
    }

    #[tokio::test]
    async fn work_that_never_ends_cannot_keep_the_old_binary_running() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        io.busy.set(true);
        let c = Ctx {
            drain_max: Duration::from_millis(100),
            ..ctx(&clone, &exe, None)
        };
        tick(&io, &c, &mut HostUpdates::default()).await;
        let log = io.log.borrow();
        assert_eq!(log.last().unwrap(), "exit 75");
        let warn = log.iter().find(|l| l.starts_with("warn ")).expect("told");
        assert!(
            warn.contains("spawn of agent:h/s/x") && warn.contains("host restarted"),
            "{warn}"
        );
    }

    #[test]
    fn the_drain_ends_before_a_spawn_request_that_arrived_with_it_expires() {
        let max = chrono::Duration::from_std(DRAIN_MAX).unwrap();
        assert!(max < crate::spawn::REQUEST_MAX_AGE);
    }

    #[test]
    fn keep_prev_is_repeatable_and_works_with_no_previous_copy() {
        let t = tempfile::tempdir().unwrap();
        let (exe, prev) = (
            t.path().join("agent-fleet"),
            t.path().join("agent-fleet.prev"),
        );
        std::fs::write(&exe, "v1").unwrap();
        keep_prev(&exe, &prev, true).unwrap();
        // A retried update links the same file again: nothing is left behind.
        keep_prev(&exe, &prev, true).unwrap();
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "v1");
        assert_eq!(std::fs::read_dir(t.path()).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn an_update_whose_rollback_copy_cannot_be_kept_fails_before_the_rename() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        // A directory where the rollback copy goes: the rename onto it fails.
        let prev = exe.with_file_name("agent-fleet.prev");
        std::fs::create_dir(&prev).unwrap();
        std::fs::write(prev.join("x"), "x").unwrap();
        let err = update(&clone, &exe, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("keep the old binary"),
            "{err:#}"
        );
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "old");
    }

    #[test]
    fn a_rollback_copy_that_cannot_be_made_leaves_the_previous_one_whole_and_no_temp() {
        let t = tempfile::tempdir().unwrap();
        let (exe, prev) = (
            t.path().join("agent-fleet"),
            t.path().join("agent-fleet.prev"),
        );
        std::fs::write(&exe, "v2").unwrap();
        std::fs::write(&prev, "v1").unwrap();
        // Link, then copy, both replace it.
        keep_prev(&exe, &prev, true).unwrap();
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "v2");
        std::fs::write(&exe, "v3").unwrap();
        std::fs::remove_file(&prev).unwrap();
        std::fs::write(&prev, "v2").unwrap();
        keep_prev(&exe, &prev, false).unwrap();
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "v3");
        // The source is gone: the copy fails and `prev` is untouched.
        std::fs::remove_file(&exe).unwrap();
        assert!(keep_prev(&exe, &prev, false).is_err());
        assert!(keep_prev(&exe, &prev, true).is_err());
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "v3");
        let left: Vec<_> = std::fs::read_dir(t.path()).unwrap().collect();
        assert_eq!(left.len(), 1, "no temp left: {left:?}");
    }

    #[tokio::test]
    async fn batch_ssh_is_set_only_when_the_operator_chose_no_ssh_command() {
        let (_t, _origin, clone, _exe) = fixture();
        assert!(wants_batch_ssh(&clone, false).await);
        assert!(
            !wants_batch_ssh(&clone, true).await,
            "GIT_SSH_COMMAND is set"
        );
        let envs = |c: &tokio::process::Command| {
            c.as_std()
                .get_envs()
                .any(|(k, v)| k == "GIT_SSH_COMMAND" && v.is_some())
        };
        assert!(
            envs(&git_command(&clone, &["status"]).await),
            "wired into the command"
        );
        sh(&clone, &["config", "core.sshCommand", "ssh -i /k"]);
        assert!(
            !wants_batch_ssh(&clone, false).await,
            "core.sshCommand is set"
        );
        assert!(!envs(&git_command(&clone, &["status"]).await));
        // An unreadable clone is not "unset": the operator's setting is not overridden.
        assert!(!wants_batch_ssh(Path::new("/nonexistent/clone"), false).await);
    }

    #[test]
    fn the_root_coordinator_is_told_and_nobody_when_there_is_none() {
        let now = Utc::now();
        let agent = || crate::state::Agent {
            life: String::new(),
            host: "h".into(),
            kind: None,
            pane: None,
            state: crate::event::AgentState::Working,
            since: now,
            worked: None,
            finished: None,
            session: String::new(),
            usage: None,
        };
        let mut s = State::default();
        assert!(drain_warnings(&s, "x").is_empty());
        s.agents.insert("agent:h/s/root".into(), agent());
        s.roles.insert(
            "agent:h/s/root".into(),
            crate::state::Role {
                model_role: None,
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "agent:h/s/root".into(),
                since: now,
            },
        );
        let m = drain_warnings(&s, "cut off");
        assert_eq!(m.len(), 1);
        assert_eq!(
            (
                m[0].to.as_str(),
                m[0].kind.as_str(),
                m[0].reference.as_str(),
                m[0].text.as_str()
            ),
            ("agent:h/s/root", "UPDATE", "update-drain", "cut off")
        );
    }

    #[tokio::test]
    async fn a_replaced_binary_restarts_even_if_the_answer_was_not_written() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        io.drop_publish.set(true);
        *io.pending.borrow_mut() = ids(&["r1"]);
        tick(&io, &ctx(&clone, &exe, None), &mut HostUpdates::default()).await;
        // The new process finds the request unanswered and answers it: no second build here.
        assert_eq!(
            *io.log.borrow(),
            [
                "publish r1 ok=true",
                "drain",
                "publish r1 ok=true",
                "exit 75"
            ]
        );
    }

    #[tokio::test]
    async fn an_answer_that_was_not_written_is_retried_and_a_request_runs_once() {
        let (_t, _origin, clone, exe) = fixture();
        let head = sh(&clone, &["rev-parse", "HEAD"]);
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        io.drop_publish.set(true);
        let mut seen = HostUpdates::default();
        let c = ctx(&clone, &exe, Some(&head));
        tick(&io, &c, &mut seen).await;
        tick(&io, &c, &mut seen).await;
        io.drop_publish.set(false);
        tick(&io, &c, &mut seen).await;
        tick(&io, &c, &mut seen).await;
        assert_eq!(
            *io.log.borrow(),
            ["publish r1 ok=true"; 3],
            "retried until written, then once"
        );
    }

    #[tokio::test]
    async fn a_replica_read_error_does_not_drop_an_unwritten_answer() {
        let t = tempfile::tempdir().unwrap();
        let builds = t.path().join("builds");
        let (_f, origin, clone, exe) = fixture_with(&format!(
            "echo x >> {}; echo 'error: boom' >&2; exit 1\n",
            builds.display()
        ));
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        io.drop_publish.set(true);
        let (mut seen, c) = (HostUpdates::default(), ctx(&clone, &exe, None));
        tick(&io, &c, &mut seen).await;
        assert_eq!(io.results.borrow().len(), 1);
        // A replica read error answers no pending list at all. It must say nothing about whether
        // the request still exists, so the unsent answer must survive it.
        io.replica_error.set(true);
        tick(&io, &c, &mut seen).await;
        io.replica_error.set(false);
        io.drop_publish.set(false);
        tick(&io, &c, &mut seen).await;
        assert_eq!(
            io.results.borrow().len(),
            2,
            "the answer is written once the replica and hub are back"
        );
        assert_eq!(
            std::fs::read_to_string(&builds).unwrap().lines().count(),
            1,
            "without running the update again"
        );
    }

    #[tokio::test]
    async fn an_unwritten_answer_is_sent_again_without_running_the_update_again() {
        let t = tempfile::tempdir().unwrap();
        let builds = t.path().join("builds");
        let (_f, origin, clone, exe) = fixture_with(&format!(
            "echo x >> {}; echo 'error: boom' >&2; exit 1\n",
            builds.display()
        ));
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        io.drop_publish.set(true);
        let (mut seen, c) = (HostUpdates::default(), ctx(&clone, &exe, None));
        tick(&io, &c, &mut seen).await;
        tick(&io, &c, &mut seen).await;
        io.drop_publish.set(false);
        tick(&io, &c, &mut seen).await;
        tick(&io, &c, &mut seen).await;
        assert_eq!(std::fs::read_to_string(&builds).unwrap().lines().count(), 1);
        assert_eq!(
            io.results.borrow().len(),
            3,
            "sent until written, then no more"
        );
        assert!(
            io.results.borrow()[2]
                .error
                .as_deref()
                .unwrap()
                .contains("boom")
        );
    }

    #[tokio::test]
    async fn the_timer_ignores_a_target_that_does_not_change_the_binary() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        commit_file(&origin, "README.md", "docs\n", "docs");
        let exe = Ok(exe);
        let io = Fake::default();
        let mut t = Timer::default();
        timer(&io, &ctx(&clone, &exe, Some(&first)), &mut t).await;
        assert!(io.log.borrow().is_empty(), "nothing to rebuild: no request");
        assert!(t.behind_since.is_none());
        assert!(behind(&clone, Some(&first)).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_skipped_update_answers_with_the_commit_it_still_runs_and_never_exits() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        commit_file(&origin, "README.md", "docs\n", "docs");
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        tick(
            &io,
            &ctx(&clone, &exe, Some(&first)),
            &mut HostUpdates::default(),
        )
        .await;
        assert_eq!(*io.log.borrow(), ["publish r1 ok=true"]);
        let r = &io.results.borrow()[0];
        assert!(r.ok);
        assert_eq!(r.commit.as_deref(), Some(first.as_str()));
        assert!(
            io.notes.borrow()[0].contains("does not change the binary"),
            "{:?}",
            io.notes
        );
    }

    #[tokio::test]
    async fn the_timer_asks_once_per_target_only_while_behind_origin_main() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        let exe = Ok(exe);
        let io = Fake::default();
        let (mut t, running) = (Timer::default(), Some(first.as_str()));
        let c = ctx(&clone, &exe, running);
        timer(&io, &c, &mut t).await;
        assert!(io.log.borrow().is_empty(), "up to date: no request");
        assert!(t.behind_since.is_none());
        newer(&origin);
        timer(&io, &c, &mut t).await;
        assert_eq!(*io.log.borrow(), ["ask"], "behind: one request");
        let since = t.behind_since.expect("behind since the fetch saw it");
        // The request is answered; still behind (it built nothing, say): not asked again.
        io.pending.borrow_mut().clear();
        timer(&io, &c, &mut t).await;
        assert_eq!(io.log.borrow().len(), 1, "same target: once");
        sh(&origin, &["commit", "-q", "--allow-empty", "-m", "three"]);
        timer(&io, &c, &mut t).await;
        assert_eq!(io.log.borrow().len(), 2, "origin/main moved: asked again");
        assert_eq!(t.behind_since, Some(since), "behind since the first time");
        // origin/main went back (a revert, say) to the commit this binary runs: not behind.
        sh(&origin, &["reset", "-q", "--hard", &first]);
        io.pending.borrow_mut().clear();
        timer(&io, &c, &mut t).await;
        assert!(t.behind_since.is_none(), "on origin/main again");
    }

    #[tokio::test]
    async fn the_timer_waits_for_its_interval_and_for_a_request_already_pending() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        let mut t = Timer::default();
        let slow = Ctx {
            check_every: Duration::from_secs(3600),
            ..ctx(&clone, &exe, Some(&first))
        };
        *io.pending.borrow_mut() = ids(&["other"]);
        timer(&io, &slow, &mut t).await;
        assert!(io.log.borrow().is_empty(), "a request is waiting");
        io.pending.borrow_mut().clear();
        timer(&io, &slow, &mut t).await;
        assert!(io.log.borrow().is_empty(), "the interval has not passed");
    }

    #[tokio::test]
    async fn the_timer_leaves_a_build_from_elsewhere_and_an_unknown_commit_alone() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        for running in [Some("0123456789abcdef0123456789abcdef01234567"), None] {
            let mut t = Timer::default();
            timer(&io, &ctx(&clone, &exe, running), &mut t).await;
        }
        assert!(io.log.borrow().is_empty());
    }

    #[tokio::test]
    async fn the_timer_does_not_replace_a_diverged_build_or_one_ahead_of_origin() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        sh(&clone, &["commit", "-q", "--allow-empty", "-m", "local"]);
        let local = sh(&clone, &["rev-parse", "HEAD"]);
        let exe = Ok(exe);
        let io = Fake::default();
        // A real commit that is not an ancestor of origin/main: not ours to replace.
        let mut t = Timer::default();
        assert!(behind(&clone, Some(&local)).await.unwrap().is_none());
        timer(&io, &ctx(&clone, &exe, Some(&local)), &mut t).await;
        assert!(io.log.borrow().is_empty());
        // An unknown commit is an error, not a request.
        assert!(behind(&clone, Some(&"0".repeat(40))).await.is_err());
    }

    #[tokio::test]
    async fn a_request_that_was_not_written_is_asked_again_next_interval() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        io.ask_fails.set(true);
        let (mut t, c) = (Timer::default(), ctx(&clone, &exe, Some(&first)));
        timer(&io, &c, &mut t).await;
        io.ask_fails.set(false);
        timer(&io, &c, &mut t).await;
        assert_eq!(*io.log.borrow(), ["ask", "ask"]);
        assert_eq!(t.asked_for.as_deref().map(str::len), Some(40));
    }

    #[tokio::test]
    async fn the_timer_asks_nothing_while_an_update_holds_the_lock_or_origin_is_unreachable() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        let c = ctx(&clone, &exe, Some(&first));
        let since = Utc::now() - chrono::Duration::hours(1);
        let mut t = Timer {
            behind_since: Some(since),
            ..Timer::default()
        };
        let held = lock(&clone).await.unwrap();
        timer(&io, &c, &mut t).await;
        assert!(io.log.borrow().is_empty(), "an update is running");
        drop(held);
        sh(&clone, &["remote", "set-url", "origin", "/nonexistent"]);
        t.last = None;
        timer(&io, &c, &mut t).await;
        assert!(
            io.log.borrow().is_empty(),
            "origin unreachable: logged, no request"
        );
        assert_eq!(t.behind_since, Some(since), "neither resets the clock");
    }

    #[tokio::test]
    async fn a_target_that_failed_to_build_is_not_asked_for_again_until_main_moves() {
        let t = tempfile::tempdir().unwrap();
        let builds = t.path().join("builds");
        let (_f, origin, clone, exe) = fixture_with(&format!(
            "echo x >> {}; echo 'error: boom' >&2; exit 1\n",
            builds.display()
        ));
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        newer(&origin);
        let exe = Ok(exe);
        let io = Fake::default();
        let (mut seen, mut tm) = (HostUpdates::default(), Timer::default());
        let c = ctx(&clone, &exe, Some(&first));
        for _ in 0..3 {
            timer(&io, &c, &mut tm).await;
            tick(&io, &c, &mut seen).await;
        }
        let built = |n| std::fs::read_to_string(&builds).unwrap().lines().count() == n;
        assert!(built(1), "built once");
        assert_eq!(io.log.borrow().iter().filter(|l| *l == "ask").count(), 1);
        sh(&origin, &["commit", "-q", "--allow-empty", "-m", "three"]);
        timer(&io, &c, &mut tm).await;
        tick(&io, &c, &mut seen).await;
        assert!(built(2), "origin/main moved: tried again");
    }

    #[test]
    fn a_request_for_one_host_is_pending_for_that_host_only() {
        let now = Utc::now();
        let mut s = state_with(&[], &[]);
        s.updates.clear();
        let ask = |host: Option<&str>| crate::state::Update {
            by: "host:x".into(),
            since: now,
            host: host.map(String::from),
            results: BTreeMap::new(),
        };
        s.updates.insert("all".into(), ask(None));
        s.updates.insert("mine".into(), ask(Some("h")));
        s.updates.insert("yours".into(), ask(Some("other")));
        let ids: Vec<_> = pending_for(&s, "h", now).into_iter().map(|p| p.0).collect();
        assert_eq!(ids, ["all", "mine"]);
    }

    #[tokio::test]
    async fn a_failed_update_answers_with_the_commit_the_host_still_runs() {
        let (_t, _origin, clone, exe) = fixture();
        std::fs::write(clone.join("f"), "dirty").unwrap();
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        tick(
            &io,
            &ctx(&clone, &exe, Some("abc1234")),
            &mut HostUpdates::default(),
        )
        .await;
        let r = &io.results.borrow()[0];
        assert!(!r.ok);
        assert_eq!(r.commit.as_deref(), Some("abc1234"));
    }

    #[tokio::test]
    async fn the_host_logs_when_the_timer_asks_and_when_an_update_ends() {
        let (_t, origin, clone, exe) = fixture();
        let first = sh(&clone, &["rev-parse", "HEAD"]);
        let exe = Ok(exe);
        let io = Fake::default();
        let c = ctx(&clone, &exe, Some(&first));
        let mut t = Timer::default();
        // Up to date: the check says nothing, the update says it is current.
        timer(&io, &c, &mut t).await;
        *io.pending.borrow_mut() = ids(&["r0"]);
        tick(&io, &c, &mut HostUpdates::default()).await;
        assert_eq!(io.notes.borrow().len(), 1);
        assert!(
            io.notes.borrow()[0].starts_with("update: already at "),
            "{:?}",
            io.notes
        );
        // Behind: the timer logs that it asked, with both commits.
        io.notes.borrow_mut().clear();
        newer(&origin);
        timer(&io, &c, &mut t).await;
        let notes = io.notes.borrow().clone();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(
            notes[0].contains(&first[..7]) && notes[0].contains("asked this host to update"),
            "{notes:?}"
        );
        // Its request runs: built and installed, then restarting.
        io.notes.borrow_mut().clear();
        tick(&io, &c, &mut HostUpdates::default()).await;
        let notes = io.notes.borrow().clone();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(
            notes[0].contains("built and installed") && notes[0].contains(&first[..7]),
            "{notes:?}"
        );
    }

    #[tokio::test]
    async fn a_failed_update_is_logged_with_its_cause() {
        let (_t, _origin, clone, exe) = fixture();
        std::fs::write(clone.join("f"), "dirty").unwrap();
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        tick(&io, &ctx(&clone, &exe, None), &mut HostUpdates::default()).await;
        let notes = io.notes.borrow();
        assert_eq!(notes.len(), 1);
        assert!(
            notes[0].starts_with("update: failed: ") && notes[0].contains("uncommitted"),
            "{notes:?}"
        );
    }

    #[tokio::test]
    async fn a_refused_update_never_exits() {
        let (_t, _origin, clone, exe) = fixture();
        std::fs::write(clone.join("f"), "dirty").unwrap();
        let exe = Ok(exe);
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r2"]);
        tick(&io, &ctx(&clone, &exe, None), &mut HostUpdates::default()).await;
        assert_eq!(*io.log.borrow(), ["publish r2 ok=false"]);
        assert!(
            io.results.borrow()[0]
                .error
                .as_deref()
                .unwrap()
                .contains("uncommitted")
        );
    }

    #[tokio::test]
    async fn a_binary_whose_path_is_unknown_still_answers_the_request() {
        let (_t, _origin, clone, _exe) = fixture();
        let exe: Result<PathBuf> = Err(anyhow!("no /proc"));
        let io = Fake::default();
        *io.pending.borrow_mut() = ids(&["r1"]);
        tick(&io, &ctx(&clone, &exe, None), &mut HostUpdates::default()).await;
        assert_eq!(*io.log.borrow(), ["publish r1 ok=false"]);
        assert!(
            io.results.borrow()[0]
                .error
                .as_deref()
                .unwrap()
                .contains("no /proc")
        );
    }

    #[test]
    fn only_fresh_requests_this_host_has_not_answered_are_pending() {
        let now = Utc::now();
        let mut s = state_with(&[], &[]);
        let fresh = |results: &[&str]| crate::state::Update {
            by: "host:x".into(),
            since: now,
            host: None,
            results: results
                .iter()
                .map(|h| {
                    (
                        h.to_string(),
                        crate::state::HostUpdate::Updated {
                            commit: Some("abc1234".into()),
                        },
                    )
                })
                .collect(),
        };
        s.updates.clear();
        s.updates.insert("fresh".into(), fresh(&[]));
        s.updates.insert("mine".into(), fresh(&["h"]));
        s.updates.insert("theirs".into(), fresh(&["other"]));
        let mut stale = fresh(&[]);
        stale.since = now - REQUEST_MAX_AGE - chrono::Duration::seconds(1);
        s.updates.insert("stale".into(), stale);
        let ids: Vec<_> = pending_for(&s, "h", now).into_iter().map(|p| p.0).collect();
        assert_eq!(ids, ["fresh", "theirs"]);
    }

    #[tokio::test]
    async fn the_second_update_keeps_the_build_before_it_as_prev() {
        let (_t, origin, clone, exe) = fixture();
        newer(&origin);
        assert!(update(&clone, &exe, None).await.is_ok());
        std::fs::write(&exe, "first").unwrap();
        sh(&origin, &["commit", "-q", "--allow-empty", "-m", "three"]);
        assert!(update(&clone, &exe, None).await.is_ok());
        let prev = exe.with_file_name("agent-fleet.prev");
        assert_eq!(std::fs::read_to_string(prev).unwrap(), "first");
    }

    fn state_with(hosts: &[(&str, Option<&str>)], results: &[(&str, bool, Option<&str>)]) -> State {
        let mut s = State::default();
        let ts = Utc::now();
        for (h, commit) in hosts {
            s.hosts.insert(
                h.to_string(),
                crate::state::Host {
                    disk_free: 50_000_000_000,
                    disk_total: 100_000_000_000,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    commit: commit.map(String::from),
                    behind_since: None,
                    ts,
                    started: None,
                },
            );
        }
        let mut u = crate::state::Update {
            by: "host:x".into(),
            since: ts,
            host: None,
            results: BTreeMap::new(),
        };
        for (h, ok, commit) in results {
            let result = if *ok {
                crate::state::HostUpdate::Updated {
                    commit: Some(commit.unwrap_or("abc1234").to_string()),
                }
            } else {
                crate::state::HostUpdate::Failed {
                    commit: commit.map(String::from),
                    error: Some("no".to_string()),
                }
            };
            u.results.insert(h.to_string(), result);
        }
        s.updates.insert("r1".into(), u);
        s
    }

    async fn waited(s: State, hosts: &[&str], limit: Duration) -> Result<()> {
        let hosts: Vec<String> = hosts.iter().map(|h| h.to_string()).collect();
        wait_with(|| async { Ok(s.clone()) }, "r1", &hosts, POLL, limit).await
    }

    #[tokio::test]
    async fn wait_survives_a_hub_that_fails_and_names_it_when_it_gives_up() {
        let ok = state_with(&[("a", Some("abc"))], &[("a", true, Some("abc"))]);
        let calls = std::cell::Cell::new(0);
        let hosts = ids(&["a"]);
        wait_with(
            || {
                calls.set(calls.get() + 1);
                let r = if calls.get() < 3 {
                    Err(anyhow!("hub down"))
                } else {
                    Ok(ok.clone())
                };
                async move { r }
            },
            "r1",
            &hosts,
            POLL,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let e = wait_with(
            || async { Err(anyhow!("hub down")) },
            "r1",
            &hosts,
            POLL,
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
        assert!(format!("{e}").contains("hub down"), "{e}");
    }

    #[tokio::test]
    async fn wait_ends_when_every_host_runs_the_commit_it_built() {
        let s = state_with(
            &[("a", Some("abc")), ("b", Some("abc"))],
            &[("a", true, Some("abc")), ("b", true, Some("abc"))],
        );
        waited(s, &["a", "b"], Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn wait_reports_a_failure_that_names_the_commit_the_host_runs_as_refused() {
        let s = state_with(&[("a", Some("abc"))], &[("a", false, Some("abc"))]);
        let e = waited(s, &["a"], Duration::from_secs(5)).await.unwrap_err();
        assert!(format!("{e}").contains("refused"), "{e}");
    }

    #[tokio::test]
    async fn wait_fails_on_a_refusal_and_on_a_host_that_never_restarts() {
        let refused = state_with(&[("a", Some("old"))], &[("a", false, None)]);
        let e = waited(refused, &["a"], Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(format!("{e}").contains("refused"), "{e}");
        // Built `new`, still reports `old`: no supervisor restart.
        let stuck = state_with(&[("a", Some("old"))], &[("a", true, Some("new"))]);
        let e = waited(stuck, &["a"], Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(format!("{e}").contains("not every host"), "{e}");
        let silent = state_with(&[("a", Some("old"))], &[]);
        assert!(
            waited(silent, &["a"], Duration::from_millis(100))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_replaced_binary_must_run_and_exit_zero_to_be_followed() {
        let (_t, _origin, _clone, exe) = fixture();
        let bin = exe.with_file_name("probe");
        let put = |body: &str| crate::write_script(&bin, body);
        put("#!/bin/sh\necho 'agent-fleet 0.1.0 abc1234'\n");
        assert_eq!(
            binary_says(&bin).await.unwrap(),
            "agent-fleet 0.1.0 abc1234"
        );
        put("#!/bin/sh\necho boom; exit 3\n");
        assert!(binary_says(&bin).await.is_err(), "exits non-zero");
        put("");
        assert!(
            binary_says(&bin).await.is_err(),
            "empty: exits 0 but says nothing"
        );
        put("#!/bin/sh\necho hello\n");
        assert!(binary_says(&bin).await.is_err(), "not this program");
        assert!(binary_says(&exe.with_file_name("missing")).await.is_err());
    }

    #[tokio::test]
    async fn a_hub_follows_only_the_same_commit_or_one_built_on_it() {
        let (_t, _origin, clone, _exe) = fixture();
        let old = sh(&clone, &["rev-parse", "HEAD"]);
        sh(&clone, &["commit", "-q", "--allow-empty", "-m", "two"]);
        let new = sh(&clone, &["rev-parse", "HEAD"]);
        sh(&clone, &["checkout", "-q", "-b", "side", &old]);
        sh(&clone, &["commit", "-q", "--allow-empty", "-m", "side"]);
        let side = sh(&clone, &["rev-parse", "HEAD"]);
        let says = |c: &str| format!("agent-fleet 0.1.0 {c}");
        let can = |running: Option<&str>, says: &str| {
            let (clone, running, says) =
                (clone.clone(), running.map(String::from), says.to_string());
            async move { can_follow(&clone, running.as_deref(), &says).await }
        };
        assert!(
            can(Some(&old), &says(&new)).await.is_ok(),
            "newer: an update"
        );
        assert!(
            can(Some(&new), &says(&new)).await.is_ok(),
            "the same commit rebuilt"
        );
        let e = can(Some(&new), &says(&old)).await.unwrap_err();
        assert!(
            matches!(&e, Refusal::Definite(w) if w.contains("older or unrelated")),
            "{e:?}"
        );
        assert!(
            matches!(
                can(Some(&new), &says(&side)).await,
                Err(Refusal::Definite(_))
            ),
            "unrelated"
        );
        // Unknown means no: a commit git has not heard of, no commit, no clone.
        assert!(
            can(
                Some(&new),
                "agent-fleet 0.1.0 0123456789abcdef0123456789abcdef01234567"
            )
            .await
            .is_err()
        );
        assert!(can(None, &says(&old)).await.is_err(), "own commit unknown");
        assert!(
            can(Some(&new), "agent-fleet 0.1.0").await.is_err(),
            "no commit in the line"
        );
        assert!(
            can(Some(&new), "agent-fleet 0.1.0 (unknown)")
                .await
                .is_err()
        );
        assert!(
            can_follow(Path::new("/nonexistent"), Some(&new), &says(&old))
                .await
                .is_err()
        );
        assert!(
            can_follow(Path::new("/nonexistent"), Some(&old), &says(&new))
                .await
                .is_err(),
            "no clone: cannot tell"
        );
    }

    #[tokio::test]
    async fn what_git_cannot_tell_is_retried_and_says_why() {
        let (_t, _origin, clone, _exe) = fixture();
        let new = sh(&clone, &["rev-parse", "HEAD"]);
        let ask = |clone: &Path, says: String| {
            let (clone, new) = (clone.to_path_buf(), new.clone());
            async move { can_follow(&clone, Some(&new), &says).await }
        };
        // A commit git has not fetched (exit 128): ask again later, with git's own words.
        let e = ask(
            &clone,
            "agent-fleet 0.1.0 0123456789abcdef0123456789abcdef01234567".into(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&e, Refusal::Retry(w) if w.contains("git exited") && w.contains("128")),
            "{e:?}"
        );
        // No clone to ask: git cannot run there.
        let e = ask(
            Path::new("/nonexistent"),
            format!("agent-fleet 0.1.0 {}", "a".repeat(40)),
        )
        .await
        .unwrap_err();
        assert!(matches!(e, Refusal::Retry(_)), "{e:?}");
        // A line that names no commit, and an unknown own commit, are definite.
        assert!(matches!(
            ask(&clone, "agent-fleet 0.1.0".into()).await,
            Err(Refusal::Definite(_))
        ));
    }

    #[tokio::test]
    async fn a_probe_that_did_not_run_is_retried_and_one_that_said_nothing_is_readable() {
        let none = tokio::process::Command::new("/nonexistent/agent-fleet");
        assert!(matches!(
            probe(none, Duration::from_secs(5)).await,
            Err(Refusal::Retry(_))
        ));
        let mut quiet = tokio::process::Command::new("sh");
        quiet.arg("-c").arg("exit 4");
        match probe(quiet, Duration::from_secs(5)).await {
            Err(Refusal::Definite(w)) => assert!(w.contains("(no output)"), "{w}"),
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_probe_passes_on_exit_zero_and_reports_what_a_failure_said() {
        let t = tempfile::tempdir().unwrap();
        let sh_c = |script: &str| {
            let mut c = tokio::process::Command::new("sh");
            c.arg("-c").arg(script);
            c
        };
        assert!(probe(sh_c("exit 0"), Duration::from_secs(5)).await.is_ok());
        let e = probe(
            sh_c("echo 'the log holds 3 events' >&2; exit 1"),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&e, Refusal::Definite(w) if w.contains("the log holds 3 events")),
            "{e:?}"
        );
        let e = probe(sh_c("sleep 30"), Duration::from_millis(200))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Refusal::Retry(w) if w.contains("timed out")),
            "a timeout proved nothing: {e:?}"
        );
        drop(t);
    }

    #[test]
    fn short_never_panics_on_odd_input() {
        assert_eq!(short(Some("0123456789abcdef")), "0123456");
        assert_eq!(short(Some("abc")), "abc");
        assert_eq!(short(Some("ééééé")), "ééééé");
        assert_eq!(short(None), "unknown");
    }
}
