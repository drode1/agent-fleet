//! Retiring a worktree: the guarded path `agent-fleet retire`, a closed pane and a failed spawn
//! take (the TUI `x`, `dev clean` and the pre-spawn sweep do not yet: #120).
//!
//! Real uncommitted changes STOP a retire and are shown — each path and where its content
//! already lives — until someone decides `delete`, `keep` or `stash`; stash writes a patch first.
//! Two locks are held across the whole retire, always in this order: (A) this worktree's, so two
//! fleet retires of one tree never overlap, then (B) the repository's
//! `<git-common-dir>/agent-fleet-retire.lock`, the one a repo's own retire script may take too.
//! B's open file is handed to the `retire` hook (`AGENT_FLEET_RETIRE_LOCK_FD`), so a script that
//! takes B can prove it already holds it and re-enter instead of waiting on its own parent.

use anyhow::{Context, Result, bail};
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};
use std::io::Write as _;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use crate::client::Held;
use crate::event::{Envelope, RetireOutcome, RetireResult};

/// The repository-wide lock file, in the git common dir. A repo's own retire may take it too.
pub const REPO_LOCK: &str = "agent-fleet-retire.lock";
/// The variable naming the fd of B the hook inherits.
pub const LOCK_FD_ENV: &str = "AGENT_FLEET_RETIRE_LOCK_FD";
/// How long a retire waits for another to finish with the same tree or repository.
pub const WAIT: Duration = Duration::from_secs(90);
/// How long the host's own close-retire waits: past the 5 min a hook may run, so a retire
/// `agent-fleet retire` is running when it closes the pane is waited out, not reported.
pub const HOST_WAIT: Duration = Duration::from_secs(6 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decide {
    Delete,
    Keep,
    Stash,
}

impl std::str::FromStr for Decide {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, String> {
        match s {
            "delete" => Ok(Decide::Delete),
            "keep" => Ok(Decide::Keep),
            "stash" => Ok(Decide::Stash),
            _ => Err(format!("unknown decision {s:?}: delete, keep or stash")),
        }
    }
}

impl std::fmt::Display for Decide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Decide::Delete => "delete",
            Decide::Keep => "keep",
            Decide::Stash => "stash",
        })
    }
}

/// One uncommitted change and where its content already lives: `in main` (the base ref holds
/// the same bytes at that path, or both lack it), `in its PR` (the same against
/// `origin/<branch>`), else `work`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub status: String,
    pub path: String,
    pub kind: String,
}

/// What a guarded retire did.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Retired,
    /// Retired after the uncommitted changes were saved as this patch.
    Stashed(PathBuf),
    /// `keep`: nothing removed.
    Kept,
    /// The tree was already gone when the locks were held (another retire removed it).
    Gone,
    /// Stopped before the hook ran; the text says why and what to decide.
    Refused(String),
}

/// Pinned so repo config cannot run code while a retire reads: no fsmonitor command, no
/// pager, no external diff. The worktree is the retiring agent's — its config is not trusted.
fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .arg("-C")
        .arg(dir)
        .args(args)
        // Reads take no optional lock (an index refresh), as the sweep's do.
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn git_bytes(dir: &Path, args: &[&str], index: Option<&Path>) -> Option<Vec<u8>> {
    let mut c = Command::new("git");
    c.args([
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.hooksPath=/dev/null",
    ])
    .arg("-C")
    .arg(dir)
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE");
    if let Some(i) = index {
        c.env("GIT_INDEX_FILE", i);
    }
    let out = c.output().ok()?;
    out.status.success().then_some(out.stdout)
}

/// `git status` pinned so config cannot hide work: untracked files shown, submodules not ignored.
fn status(wt: &Path) -> Option<String> {
    let out = Command::new("git")
        .args([
            "-c",
            "status.showUntrackedFiles=normal",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-C",
        ])
        .arg(wt)
        .args(["status", "--porcelain", "--ignore-submodules=none"])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn is_gitlink(wt: &Path, p: &str) -> bool {
    git(wt, &["ls-files", "-s", "--", p]).is_some_and(|o| o.starts_with("160000"))
}

/// A moved submodule pointer alone is not work: ` M <gitlink>` whose submodule is clean and has
/// every commit on a remote. Anything else — another path, a dirty or unpushed submodule — is.
fn clean_pointer(wt: &Path, line: &str, reviewer: bool) -> bool {
    let Some(sub) = line.strip_prefix(" M ") else {
        return false;
    };
    is_gitlink(wt, sub) && pushed_clean(&wt.join(sub), reviewer)
}

/// A submodule checkout with nothing that lives only there: clean, every commit on a remote.
/// For a `reviewer` a HEAD its remote advertises counts as on it too: a PR head fetched from
/// `pull/<n>/head` sits under no `refs/remotes`. The remote is asked only when that decides it.
fn pushed_clean(inner: &Path, reviewer: bool) -> bool {
    // `--reflog`: a commit only a reflog holds is lost with the checkout too (#519, #520).
    const AHEAD: [&str; 6] = [
        "rev-list",
        "--count",
        "--all",
        "--reflog",
        "--not",
        "--remotes",
    ];
    let none = |a: &[&str]| git(inner, a).is_some_and(|n| n.trim() == "0");
    status(inner).is_some_and(|s| s.trim().is_empty())
        && (none(&AHEAD)
            || reviewer && head_advertised(inner) && none(&[&AHEAD[..], &["HEAD"]].concat()))
}

/// Whether one of `inner`'s remotes advertises its HEAD commit under some ref (`git ls-remote`).
/// No prompt waits: no terminal credential ask, and ssh in batch mode with a connect timeout
/// unless the operator set an ssh command. A remote that cannot be asked is logged, and is no.
// ponytail: no overall timeout; a remote that stalls mid-transfer holds the retire until git gives up.
fn head_advertised(inner: &Path) -> bool {
    let Some(head) = git(inner, &["rev-parse", "HEAD"]) else {
        return false;
    };
    let head = head.trim();
    let own_ssh = std::env::var_os("GIT_SSH_COMMAND").is_some()
        || git(inner, &["config", "core.sshCommand"]).is_some();
    git(inner, &["remote"])
        .unwrap_or_default()
        .lines()
        .any(|r| {
            let mut c = Command::new("git");
            c.args(["-c", "core.fsmonitor=false", "-C"])
                .arg(inner)
                .args(["ls-remote", "--", r])
                .env("GIT_TERMINAL_PROMPT", "0")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .env_remove("GIT_INDEX_FILE");
            if !own_ssh {
                c.env(
                    "GIT_SSH_COMMAND",
                    "ssh -o BatchMode=yes -o ConnectTimeout=15",
                );
            }
            match c.output() {
                Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .any(|l| l.split('\t').next() == Some(head)),
                Ok(o) => {
                    eprintln!(
                        "agent-fleet: retire: {} could not ask its remote {r} for {head}: {}",
                        inner.display(),
                        String::from_utf8_lossy(&o.stderr).trim()
                    );
                    false
                }
                Err(e) => {
                    eprintln!("agent-fleet: retire: git ls-remote {r}: {e}");
                    false
                }
            }
        })
}

/// `wt`'s initialized submodules, None when it has none, else whether each is `pushed_clean`:
/// `git worktree remove` refuses a tree with any unless forced, and forcing deletes their
/// commits with the tree.
// ponytail: top-level submodules only; nested ones are read through their parent's status.
pub(crate) fn submodules_pushed(wt: &Path, reviewer: bool) -> Option<bool> {
    let subs: Vec<PathBuf> = git(wt, &["ls-files", "-s"])
        .unwrap_or_default()
        .lines()
        .filter(|l| l.starts_with("160000"))
        .filter_map(|l| l.split_once('\t').map(|(_, p)| wt.join(p)))
        .filter(|p| p.join(".git").exists())
        .collect();
    (!subs.is_empty()).then(|| subs.iter().all(|s| pushed_clean(s, reviewer)))
}

/// Every repository `git worktree remove --force` would delete with `tree` (#519, #520),
/// however it is laid out: the git dirs under the tree's own `modules/` (submodules, nested and
/// deinited ones too), and every `.git` at any depth below the tree's root — an embedded `.git/`
/// directory, or a gitfile and the git dir it names. Each must hold no commit that is not on a
/// remote (stash and reflogs included), and each checked-out one a clean status with untracked
/// files shown. For a `reviewer`, a checkout's HEAD its remote advertises counts as on it, as in
/// `pushed_clean`. `Err` says what keeps it and the way out; anything unreadable keeps it.
pub(crate) fn repos_pushed(tree: &Path, reviewer: bool) -> Result<(), String> {
    let unproven = |p: &Path, e: std::io::Error| format!("unproven: {}: {e}", p.display());
    let at = [
        "rev-parse",
        "--path-format=absolute",
        "--git-path",
        "modules",
    ];
    let modules = git(tree, &at).ok_or("unproven: git could not name its modules dir")?;
    // Git dir → the checkout it belongs to, when one is found.
    let mut gitdirs: std::collections::BTreeMap<PathBuf, Option<PathBuf>> = Default::default();
    let mut dirs = vec![PathBuf::from(modules.trim())];
    while let Some(d) = dirs.pop() {
        let rd = match std::fs::read_dir(&d) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            r => r.map_err(|e| unproven(&d, e))?,
        };
        if d.join("HEAD").is_file() && d.join("objects").is_dir() {
            gitdirs.insert(d.clone(), None);
            // Its own submodules' git dirs nest under its `modules/`.
            dirs.push(d.join("modules"));
            continue;
        }
        // A submodule name with `/` nests plain directories.
        for e in rd {
            let e = e.map_err(|e| unproven(&d, e))?;
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(e.path());
            }
        }
    }
    // Every checkout below the root: a directory holding a `.git`, file or directory. Symlinks
    // are not followed; a found `.git/` directory is not entered.
    let mut walk = vec![tree.to_path_buf()];
    while let Some(d) = walk.pop() {
        for e in std::fs::read_dir(&d).map_err(|e| unproven(&d, e))? {
            let e = e.map_err(|e| unproven(&d, e))?;
            let p = e.path();
            let ft = e.file_type().map_err(|err| unproven(&p, err))?;
            if e.file_name() == ".git" {
                if d == tree {
                    continue; // the tree's own pointer: its caller vets its HEAD
                }
                let g = if ft.is_dir() {
                    p
                } else {
                    crate::scan::worktree_gitdir(&d.to_string_lossy())
                        .ok_or_else(|| format!("unproven: {} is no git pointer", p.display()))?
                };
                let g = std::fs::canonicalize(&g).unwrap_or(g);
                if status(&d)
                    .ok_or_else(|| format!("unproven: status of {}", d.display()))?
                    .trim()
                    .is_empty()
                {
                    gitdirs.insert(g, Some(d.clone()));
                } else {
                    return Err(format!(
                        "{} has uncommitted or untracked work: commit and push it",
                        d.display()
                    ));
                }
            } else if ft.is_dir() {
                walk.push(p);
            }
        }
    }
    let count = |g: &Path, args: &[&str]| {
        git(g, args)
            .and_then(|n| n.trim().parse::<u64>().ok())
            .ok_or_else(|| {
                format!(
                    "unproven: git could not count the commits of {}",
                    g.display()
                )
            })
    };
    for (g, checkout) in &gitdirs {
        let all = count(
            g,
            &[
                "rev-list",
                "--count",
                "--all",
                "--reflog",
                "--not",
                "--remotes",
            ],
        )?;
        if all == 0
            || reviewer
                && checkout.as_deref().is_some_and(head_advertised)
                && count(
                    g,
                    &[
                        "rev-list",
                        "--count",
                        "--all",
                        "--reflog",
                        "--not",
                        "--remotes",
                        "HEAD",
                    ],
                )? == 0
        {
            continue;
        }
        let on_refs = count(g, &["rev-list", "--count", "--all", "--not", "--remotes"])?;
        // A few of them by sha and subject, so the reader can check what would be lost.
        let shown = git(
            g,
            &[
                "log",
                "-3",
                "--format=%h %s",
                "--all",
                "--reflog",
                "--not",
                "--remotes",
            ],
        )
        .map(|l| l.lines().collect::<Vec<_>>().join("; "))
        .unwrap_or_default();
        let s = |n: u64| if n == 1 { "" } else { "s" };
        return Err(if on_refs == 0 {
            format!(
                "{all} commit{} of {} only a reflog holds (made on a detached HEAD, or reset \
                 away): {shown}; check them (`git -C {} show <sha>`), put what you need on a \
                 branch and push it, then drop the rest with `git -C {} reflog expire \
                 --expire-unreachable=now --all`",
                s(all),
                g.display(),
                g.display(),
                g.display()
            )
        } else {
            format!(
                "{on_refs} commit{} of {} on no remote: {shown}; push {}",
                s(on_refs),
                g.display(),
                if on_refs == 1 { "it" } else { "them" }
            )
        });
    }
    Ok(())
}

/// Every uncommitted change in `wt` that is work, labelled against `base` and `origin/<branch>`.
/// Err when git cannot answer — which is never a clean tree. `reviewer`: see `pushed_clean`.
pub fn changes(wt: &Path, base: &str, branch: &str, reviewer: bool) -> Result<Vec<Change>> {
    let out =
        status(wt).with_context(|| format!("git status of {} could not be read", wt.display()))?;
    let pr = format!("origin/{branch}");
    let has = |r: &str| git(wt, &["rev-parse", "-q", "--verify", r]).is_some();
    let (base_ok, pr_ok) = (has(base), !branch.is_empty() && has(&pr));
    let here = |p: &str| git(wt, &["hash-object", "--", p]).map(|o| o.trim().to_string());
    let at = |r: &str, p: &str| {
        git(wt, &["rev-parse", "-q", "--verify", &format!("{r}:{p}")]).map(|o| o.trim().to_string())
    };
    Ok(out
        .split('\n')
        .filter(|l| !l.is_empty() && !clean_pointer(wt, l, reviewer))
        .map(|l| {
            let status = l.get(..2).unwrap_or("").to_string();
            let rest = l.get(3..).unwrap_or("");
            let p = rest
                .rsplit(" -> ")
                .next()
                .unwrap_or(rest)
                .trim_matches('"')
                .to_string();
            let mine = here(&p);
            // "Absent here" is a fact only for a deletion; a directory or anything git cannot
            // hash is absent to hash-object too and must not match a ref that lacks the path.
            let known = mine.is_some() || status.contains('D');
            let same = |r: &str| known && !p.ends_with('/') && at(r, &p) == mine;
            let kind = if base_ok && same(base) {
                "in main"
            } else if pr_ok && same(&pr) {
                "in its PR"
            } else {
                "work"
            };
            Change {
                status,
                path: p,
                kind: kind.into(),
            }
        })
        .collect())
}

/// What a refused retire says: each change, the diff stat, and the command that decides.
pub fn report(wt: &Path, changes: &[Change], decide_cmd: &str) -> String {
    let mut s = format!(
        "{} has {} uncommitted change{}; nothing removed.\n",
        wt.display(),
        changes.len(),
        if changes.len() == 1 { "" } else { "s" }
    );
    for c in changes {
        s += &format!("  {} {} — {}\n", c.status, c.path, c.kind);
    }
    for l in git(wt, &["diff", "--no-ext-diff", "HEAD", "--stat"])
        .unwrap_or_default()
        .lines()
    {
        s += &format!("  {l}\n");
    }
    s += &format!("decide: {decide_cmd} --decide=delete|keep|stash");
    s
}

/// `stash`: every uncommitted change — tracked edits against HEAD and each untracked file — as
/// ONE binary patch in `dir`, written before anything is removed and checked to apply to HEAD.
/// The bytes are git's own (no text decoding), and colour, prefixes, external diffs and
/// textconv are pinned so no config changes them. Err, and nothing left written, for what a patch
/// cannot carry: work inside a submodule, an untracked nested repository, an untracked file git
/// cannot diff, a patch that does not apply. A stash that leaves work out is a delete.
pub fn save_patch(wt: &Path, dir: &Path, name: &str, changes: &[Change]) -> Result<PathBuf> {
    if let Some(c) = changes.iter().find(|c| is_gitlink(wt, &c.path)) {
        bail!(
            "{} holds work inside the submodule, which a patch cannot carry",
            c.path
        );
    }
    const PIN: [&str; 6] = [
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--binary",
        "--src-prefix=a/",
        "--dst-prefix=b/",
    ];
    let mut args = vec!["diff"];
    args.extend(PIN);
    args.push("HEAD");
    let mut patch = git_bytes(wt, &args, None).context("git diff HEAD failed")?;
    let others = git(wt, &["ls-files", "--others", "--exclude-standard", "-z"])
        .context("git ls-files failed")?;
    for f in others.split('\0').filter(|f| !f.is_empty()) {
        if f.ends_with('/') {
            bail!("{f} is a repository of its own, which a patch cannot carry");
        }
        // `--no-index` exits 1 when the two differ, which against /dev/null is always.
        let o = Command::new("git")
            .arg("-C")
            .arg(wt)
            .arg("diff")
            .args(PIN)
            .args(["--no-index", "--", "/dev/null", f])
            .output()
            .with_context(|| format!("diff {f}"))?;
        if o.status.code() != Some(1) || o.stdout.is_empty() {
            bail!("could not diff the untracked {f}");
        }
        patch.extend_from_slice(&o.stdout);
    }
    if patch.iter().all(u8::is_ascii_whitespace) {
        bail!("the patch came out empty");
    }
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
    let file = dir.join(format!("{}-{stamp}.patch", name.replace('/', "-")));
    std::fs::write(&file, &patch).with_context(|| format!("write {}", file.display()))?;
    // Proof it gives the work back: applied to HEAD in a scratch index, never this tree's.
    let index = dir.join(format!(".check-{stamp}.index"));
    let applies = git_bytes(wt, &["read-tree", "HEAD"], Some(&index)).is_some()
        && git_bytes(
            wt,
            &["apply", "--cached", "--check", &file.to_string_lossy()],
            Some(&index),
        )
        .is_some();
    let _ = std::fs::remove_file(&index);
    if !applies {
        let _ = std::fs::remove_file(&file);
        bail!("the patch does not apply back to HEAD");
    }
    Ok(file)
}

/// The `ahead` commits `rev-list HEAD --not --remotes` counts, as one `git am` patch under
/// `dir` — a kept extra tree's unpushed work is never the only copy (#442). A fixed name:
/// each scan rewrites it rather than piling patches up.
pub(crate) fn stash_commits(wt: &Path, ahead: u64, dir: &Path, name: &str) -> Result<PathBuf> {
    let patch = git(wt, &["format-patch", "--stdout", &format!("-{ahead}")])
        .context("git format-patch failed")?;
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let file = dir.join(format!("{}-commits.patch", name.replace('/', "-")));
    std::fs::write(&file, patch).with_context(|| format!("write {}", file.display()))?;
    Ok(file)
}

/// An exclusive flock on `path`, waiting up to `wait`. `what` names the holder in the refusal.
pub(crate) async fn lock_file(path: &Path, wait: Duration, what: &str) -> Result<Held> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match flock(&f, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(Held(f)),
            Err(e) if e == rustix::io::Errno::WOULDBLOCK => {
                if tokio::time::Instant::now() >= deadline {
                    bail!(
                        "{what} still holds {} after {}s",
                        path.display(),
                        wait.as_secs()
                    );
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => bail!("lock {}: {e}", path.display()),
        }
    }
}

/// (A) this worktree's lock, then (B) the repository's, both in the WORKTREE's git common dir —
/// the same files whichever checkout or clone the caller stands in (the checkout's for a
/// directory that is no worktree). Never the other order, and
/// nothing takes A while holding B, so no two retires can wait on each other.
pub async fn locks(checkout: &Path, wt: &Path, wait: Duration) -> Result<(Held, Held)> {
    // The checkout's only for a directory that is no git worktree at all (it holds no git work).
    let common = git(
        wt,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .or_else(|| {
        git(
            checkout,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )
    })
    .with_context(|| {
        format!(
            "git could not name {}'s common dir, where the retire locks live",
            wt.display()
        )
    })?;
    let common = PathBuf::from(common.trim());
    let tree = wt
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    // Two worktrees of one repo can share a basename — the canonicalized path's hash keeps
    // their locks apart.
    let mut h = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&crate::scan::real(&wt.to_string_lossy()), &mut h);
    let a = lock_file(
        &common.join(format!(
            "agent-fleet-retire-{tree}-{:x}.lock",
            std::hash::Hasher::finish(&h)
        )),
        wait,
        "another fleet retire of this worktree",
    )
    .await?;
    let b = lock_file(
        &common.join(REPO_LOCK),
        wait,
        "another retire in this repository",
    )
    .await?;
    Ok((a, b))
}

/// The `retire` hook with the worktree as $1 and B's open file inherited by THIS child only:
/// close-on-exec is cleared between fork and exec, so no other process the caller starts holds
/// the lock. Err carries the script's own words. No hook: `git worktree remove`, run inside the
/// tree (so a tree another clone added resolves), which takes ignored build output (`target/`)
/// with it (ignored `.env` files too) and refuses a locked tree. `--force` only when `finish`'s
/// re-read found changes that were accepted (`--decide=delete|stash`; a file written after that
/// re-read goes too), or for initialized submodules, and only when each is clean and pushed.
pub async fn run_hook(
    checkout: &Path,
    wt: &str,
    script: Option<&str>,
    extra: &[&str],
    held: &Held,
    reviewer: bool,
) -> Result<()> {
    let (mut cmd, what) = match script {
        Some(script) => {
            let path = checkout.join(script);
            if !path.is_file() {
                bail!("retire script {script:?} is not in {}", checkout.display());
            }
            let mut cmd = tokio::process::Command::new(&path);
            cmd.arg(wt).args(extra);
            (cmd, format!("retire script {script}"))
        }
        None => {
            let mut cmd = tokio::process::Command::new("git");
            cmd.args([
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-C",
                wt,
                "worktree",
                "remove",
            ])
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE");
            // Every removal, forced or not, deletes the repositories inside the tree: a plain
            // `git worktree remove` takes ignored files, and a repo in an ignored dir with them.
            if let Err(why) = repos_pushed(Path::new(wt), reviewer) {
                bail!("`git worktree remove` would delete work in {wt}: {why}; nothing removed");
            }
            let accepted = extra.contains(&"--decide=delete");
            let force = match submodules_pushed(Path::new(wt), reviewer) {
                Some(true) => true,
                None => accepted,
                Some(false) => bail!(
                    "{wt} has a submodule with uncommitted or unpushed work, which `git worktree remove --force` would delete; push it, or add a `retire` hook; nothing removed"
                ),
            };
            if force {
                cmd.arg("--force");
            }
            cmd.arg(wt);
            (cmd, "`git worktree remove` (no `retire` hook)".to_string())
        }
    };
    let fd = held.0.as_raw_fd();
    cmd.current_dir(checkout).env(LOCK_FD_ENV, fd.to_string());
    // SAFETY: only fcntl runs between fork and exec, which is async-signal-safe.
    unsafe {
        cmd.pre_exec(move || {
            let b = rustix::fd::BorrowedFd::borrow_raw(fd);
            rustix::io::fcntl_setfd(b, rustix::io::FdFlags::empty())?;
            Ok(())
        });
    }
    let out = crate::kill::limited_in_group(cmd, Duration::from_secs(5 * 60))
        .await
        .with_context(|| format!("{what} did not finish"))?;
    if !out.status.success() {
        let said = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
        let (err, o) = (said(&out.stderr), said(&out.stdout));
        bail!(
            "{what} refused {wt} ({}): {}",
            out.status,
            crate::spawn::tail(if err.is_empty() { &o } else { &err })
        );
    }
    Ok(())
}

/// The checkout whose `retire` hook and locks a retire of `repo` uses: the connected one
/// (`agent-fleet repo add`), else the checkout `here` only if its `origin` IS `repo` — another
/// repository's hook run on this agent's tree, and locks taken where the host's retire does not
/// look, would guard nothing.
pub fn checkout_for(
    repo: &str,
    registered: Option<PathBuf>,
    here: Option<PathBuf>,
) -> Result<PathBuf> {
    if let Some(c) = registered {
        return Ok(c);
    }
    match here {
        Some(h) if crate::spawn::slug_of(&h).as_deref() == Some(repo) => Ok(h),
        Some(h) => bail!(
            "{} is not a checkout of {repo}, and {repo} is not connected (`agent-fleet repo add`)",
            h.display()
        ),
        None => bail!(
            "not in a checkout of {repo}, and {repo} is not connected (`agent-fleet repo add`)"
        ),
    }
}

/// A live Fleet agent needs its recorded V2 session and a configured client.
pub fn pane_step<'a>(
    up: bool,
    pane: Option<&'a str>,
    oc: Option<&'a crate::opencode::Oc>,
) -> std::result::Result<Option<(&'a str, &'a crate::opencode::Oc)>, String> {
    if !up {
        return Ok(None);
    }
    match (pane, oc) {
        (Some(p), Some(oc)) => Ok(Some((p, oc))),
        (None, _) => Err("the agent is up and its spawn records no session".into()),
        (_, None) => Err("the agent is up and no OpenCode client is available".into()),
    }
}

/// Never mutate a session unless its Fleet identity and, when available, location match.
async fn archive_session(
    oc: &crate::opencode::Oc,
    id: &str,
    agent: &str,
    spawn: Option<&str>,
    tree: Option<&str>,
    proof: (&crate::state::Agent, Recheck<'_>),
) -> Result<()> {
    let (current, recheck) = proof;
    if current.life.is_empty() || current.pane.as_deref() != Some(id) {
        bail!("session {id} is not the proven current agent generation");
    }
    let session = oc
        .get(id)
        .await?
        .with_context(|| format!("session {id} is missing"))?;
    let meta = session
        .fleet
        .as_ref()
        .context("session has no Fleet metadata")?;
    if spawn.is_some_and(|spawn| meta.spawn.as_deref() != Some(spawn)) {
        bail!("session {id} has a different spawn generation");
    }
    if session.id != id
        || meta.instance != oc.instance
        || meta.server != oc.server
        || meta.agent != agent
        || meta.host != current.host
    {
        bail!("session {id} has a different Fleet identity");
    }
    if let Some(tree) = tree {
        let expected = resolve_location(Path::new(tree)).context("cannot resolve worktree")?;
        let actual =
            resolve_location(&session.directory).context("cannot resolve session location")?;
        if expected != actual {
            bail!("session {id} has a different location");
        }
    } else {
        resolve_location(&session.directory).context("cannot resolve session location")?;
    }
    if session.archived {
        return Ok(());
    }
    // Interrupt is a session operation, not a signal to an operating-system process.
    if !oc.status(id).await?.stopped() {
        if let Some(why) = recheck() {
            bail!("session changed before interrupt: {why}");
        }
        oc.interrupt(id).await?;
        if !oc.status(id).await?.stopped() {
            bail!("session {id} is still active after interrupt");
        }
    }
    if let Some(why) = recheck() {
        bail!("session changed before archive: {why}");
    }
    let result = oc.archive(id).await;
    if let Err(crate::opencode::OcError::NotTaken(e) | crate::opencode::OcError::Conflict(e)) =
        &result
    {
        bail!("session {id} archive was refused: {e}");
    }
    // A lost response may have followed a successful PATCH: reconcile by the same ID.
    let confirmed = oc.get(id).await?.context("archived session disappeared")?;
    if !confirmed.archived
        || confirmed.fleet != session.fleet
        || confirmed.directory != session.directory
    {
        bail!("session {id} archive was not confirmed");
    }
    Ok(())
}

fn spawn_id<'a>(state: &'a crate::state::State, spawn: &crate::state::Spawn) -> Option<&'a str> {
    state
        .spawns
        .iter()
        .find_map(|(id, candidate)| std::ptr::eq(candidate, spawn).then_some(id.as_str()))
}

/// Where `stash` writes: fleet.toml's `retire_patches` (absolute, or `~/…` under `home`), else
/// `retired-patches` in the instance's data dir.
pub fn patches_dir(configured: Option<&str>, home: Option<&Path>, data: &Path) -> Result<PathBuf> {
    match configured {
        None => Ok(data.join("retired-patches")),
        Some(p) => match p.strip_prefix("~/") {
            Some(rest) => Ok(home
                .context("retire_patches starts with ~/ and there is no home dir")?
                .join(rest)),
            None if Path::new(p).is_absolute() => Ok(PathBuf::from(p)),
            None => bail!("retire_patches must be absolute or start with ~/: {p:?}"),
        },
    }
}

/// What a retire needs besides the tree: the checkout whose `retire` hook runs, the hook, the
/// base ref, where stash writes, the agent caches to take, and the command a refusal tells its
/// reader to run.
pub struct Plan<'a> {
    pub checkout: &'a Path,
    /// fleet.toml's `retire` hook; None: `git worktree remove` (`run_hook`).
    pub script: Option<&'a str>,
    pub base: &'a str,
    pub patches: &'a Path,
    pub decide_cmd: &'a str,
    /// The agent's cache dirs to take with the tree: only those it alone is proven to own
    /// (`cache::owned_by`), each removed only when no process has it open.
    pub cache: &'a [PathBuf],
    /// The agent's own extra linked worktrees (`extras`), taken after the tree with the same
    /// guards: dirt stops the retire in `assess`; a holder or unpushed commits keep that one.
    pub extra: &'a [PathBuf],
    /// The tree is a reviewer's (`review::made`): it changes nothing, so a submodule whose HEAD
    /// its remote advertises (a PR head under `refs/pull/`) holds no work.
    pub reviewer: bool,
    /// `[retire] transcripts = "delete"` leftovers of a claude agent (`transcripts::for_agent`):
    /// the exact `<root>/<enc>` folders — the projects dir's transcript folder and the
    /// per-uid scratch dir — each removed after the tree is gone, and only while no path the
    /// name could encode still exists.
    pub transcripts: &'a [PathBuf],
}

/// No PR is known merged: unpushed commits keep an extra tree.
#[cfg(test)]
pub fn none_merged(_: &str) -> bool {
    false
}

/// The agent's own extra linked worktrees, beside the tree its spawn made (`own`): each linked
/// worktree of any of `clones` (every clone of the repository the host knows, `clones`) whose
/// directory name `cache::tree_owner` gives to `agent` (`<name>-check`, `<cache>/<name>-gates`,
/// `<repo>-check-<name>`, `/tmp/<compact name>-check-<sha>`), that no spawn records as an agent's
/// tree. Nothing while a respawn under the id is in flight.
pub fn extras(s: &crate::state::State, clones: &[PathBuf], own: &str, agent: &str) -> Vec<PathBuf> {
    if crate::cache::name_of(agent).is_none() || crate::cache::respawning(s, agent) {
        return Vec::new();
    }
    let own = crate::scan::real(own);
    let mains: Vec<String> = clones
        .iter()
        .map(|c| crate::scan::real(&c.to_string_lossy()))
        .collect();
    let mut out: Vec<PathBuf> = Vec::new();
    for c in clones {
        let Some(list) = git(c, &["worktree", "list", "--porcelain"]) else {
            continue;
        };
        for (p, _, _) in crate::scan::parse_worktrees(&list) {
            let r = crate::scan::real(&p);
            if r == own || mains.contains(&r) {
                continue;
            }
            // The marker a spawn left names the agent the tree was made for.
            if crate::scan::marked_agent(&p).is_some_and(|m| m != agent) {
                continue;
            }
            let mine = Path::new(&p)
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|d| crate::cache::tree_owner(s, d).as_deref() == Some(agent));
            let host = s
                .spawns
                .values()
                .find(|sp| sp.request.agent == agent)
                .map(|sp| sp.request.host.as_str());
            if mine
                && host.is_some_and(|host| creation_proven(s, host, &r).is_ok())
                && !out
                    .iter()
                    .any(|o| crate::scan::real(&o.to_string_lossy()) == r)
            {
                out.push(PathBuf::from(p));
            }
        }
    }
    out
}

/// Every clone of `checkout`'s repository this host knows: the checkout itself, then each main
/// checkout the host's worktree reports name on `host` (a second clone a gate ran in) whose
/// `origin` is the same repository.
pub fn clones(s: &crate::state::State, host: &str, checkout: &Path) -> Vec<PathBuf> {
    let slug = crate::spawn::slug_of(checkout);
    let mut out = vec![checkout.to_path_buf()];
    let known: std::collections::BTreeSet<&str> = s
        .worktrees
        .values()
        .filter(|w| w.state.host == host)
        .map(|w| w.state.repo.as_str())
        .collect();
    for repo in known {
        let p = PathBuf::from(repo);
        if crate::scan::real(repo) != crate::scan::real(&checkout.to_string_lossy())
            && p.exists()
            && slug.is_some()
            && crate::spawn::slug_of(&p) == slug
        {
            out.push(p);
        }
    }
    out
}

/// A `trees.requested` on this host: take `agent`'s trees in `clones` (`extras`) with
/// `take_extra`'s guards, deciding no dirt, and say what went and what stayed (a tree in use
/// names its pids; nothing is killed).
#[cfg(test)]
pub async fn sweep(
    s: &crate::state::State,
    clones: &[PathBuf],
    agent: &str,
    merged: &(dyn Fn(&str) -> bool + Sync),
) -> (bool, String) {
    let Some(first) = clones.first() else {
        return (false, "no clone of the repository here".into());
    };
    // A clone git cannot list proves nothing gone: say so, never "none here".
    let blind: Vec<String> = clones
        .iter()
        .filter(|c| git(c, &["worktree", "list", "--porcelain"]).is_none())
        .map(|c| format!("{} (git could not list its worktrees)", c.display()))
        .collect();
    let found = extras(s, clones, "", agent);
    let ok = blind.is_empty();
    let unread = if ok {
        String::new()
    } else {
        format!("; not looked at: {}", blind.join(", "))
    };
    if found.is_empty() {
        return (ok, format!("none of its trees here{unread}"));
    }
    let _ = (first, merged);
    let kept = found
        .iter()
        .map(|p| format!("{} (host claim required)", p.display()))
        .collect::<Vec<_>>()
        .join(", ");
    (ok, format!("worktrees left: {kept}{unread}"))
}

/// The main checkout of the repository a linked worktree belongs to.
pub(crate) fn main_of(tree: &Path) -> Option<PathBuf> {
    let common = git(
        tree,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?;
    let common = PathBuf::from(common.trim());
    (common.file_name()? == ".git").then(|| common.parent().map(Path::to_path_buf))?
}

/// Under the locks, before anything irreversible: may this retire go on?
#[derive(Debug, PartialEq, Eq)]
pub enum Ready {
    Go,
    Gone,
    Kept,
    Refused(String),
}

pub(crate) fn branch_of(tree: &Path) -> String {
    git(tree, &["symbolic-ref", "-q", "--short", "HEAD"])
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// The tree's real changes. A tree with its own `.git` is a worktree and is read, and one git
/// cannot read is an Err; a directory without one holds no git work, and the hook alone decides it.
fn read(plan: &Plan<'_>, tree: &Path) -> Result<Vec<Change>> {
    if tree.join(".git").exists() {
        // A hook judges its own trees; `git worktree remove` keeps only what a branch holds.
        if plan.script.is_none()
            && git(
                tree,
                &[
                    "rev-list",
                    "--count",
                    "HEAD",
                    "--not",
                    "--branches",
                    "--remotes",
                ],
            )
            .is_some_and(|n| n.trim() != "0")
        {
            bail!(
                "{} has commits on no branch (a detached HEAD or a rebase in progress), which `git worktree remove` would lose; branch them, or add a `retire` hook",
                tree.display()
            );
        }
        changes(tree, plan.base, &branch_of(tree), plan.reviewer)
    } else {
        Ok(vec![])
    }
}

/// Whether a retire of `wt` with `decide` goes on: real changes and no decision stop it here,
/// before a pane closes or a file moves.
pub fn assess(plan: &Plan<'_>, wt: &str, decide: Option<Decide>) -> Ready {
    let tree = Path::new(wt);
    if !tree.exists() {
        return Ready::Gone;
    }
    if decide == Some(Decide::Keep) {
        return Ready::Kept;
    }
    let found = match read(plan, tree) {
        Err(e) => return Ready::Refused(format!("{e:#}; nothing removed")),
        Ok(f) => f,
    };
    if decide.is_some() {
        return Ready::Go;
    }
    // Every tree's dirt in one refusal, the extra trees' too: a `--decide` then covers only
    // what its reader was shown.
    let mut dirt = Vec::new();
    if !found.is_empty() {
        dirt.push(report(tree, &found, plan.decide_cmd));
    }
    for x in plan.extra.iter().filter(|x| x.exists()) {
        match changes(x, plan.base, &branch_of(x), plan.reviewer) {
            Err(e) => return Ready::Refused(format!("{e:#}; nothing removed")),
            Ok(f) if !f.is_empty() => dirt.push(report(x, &f, plan.decide_cmd)),
            Ok(_) => {}
        }
    }
    if dirt.is_empty() {
        Ready::Go
    } else {
        Ready::Refused(dirt.join("\n"))
    }
}

/// What a retire did besides its outcome: the retiring agent's own leftovers it stopped and
/// the disk the tree freed. A kept or refused tree, or one already gone, reports neither.
#[derive(Debug, Default)]
pub struct Clean {
    /// `stop`'s line, e.g. "stopped 12 TERM, 34 KILL"; empty when nothing was stopped.
    pub stopped: String,
    /// Bytes the tree held before removal, when `du` answered.
    pub freed: Option<u64>,
    /// Bytes in agent-named cache dirs removed with the tree.
    pub cache_freed: u64,
    /// Cache dirs left behind and why (`in use`, or the removal error).
    pub cache_notes: Vec<String>,
    /// The agent's extra worktrees removed, and the bytes they held.
    pub extra_taken: Vec<String>,
    pub extra_freed: u64,
    /// Extra worktrees left, each `<path> (<why>)`.
    pub extra_left: Vec<String>,
    /// Bytes the agent's claude leftovers (`plan.transcripts`) held.
    pub transcripts_freed: u64,
    /// The retired tree's development slot was released, or why it was kept.
    pub slot: Option<String>,
}

impl Clean {
    /// The one-line account, e.g. "stopped 12 TERM; freed 3.6 GB"; empty when it did neither.
    pub fn text(&self) -> String {
        let mut out = self.stopped.clone();
        if let Some(b) = self.freed {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!("freed {}", crate::scan::bytes(b));
        }
        if self.cache_freed > 0 {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!("cache freed {}", crate::scan::bytes(self.cache_freed));
        }
        if !self.cache_notes.is_empty() {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!("cache left: {}", self.cache_notes.join(", "));
        }
        if !self.extra_taken.is_empty() {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!(
                "worktrees taken: {} (freed {})",
                self.extra_taken.join(", "),
                crate::scan::bytes(self.extra_freed)
            );
        }
        if !self.extra_left.is_empty() {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!("worktrees left: {}", self.extra_left.join(", "));
        }
        if self.transcripts_freed > 0 {
            if !out.is_empty() {
                out += "; ";
            }
            out += &format!(
                "transcripts freed {}",
                crate::scan::bytes(self.transcripts_freed)
            );
        }
        if let Some(note) = &self.slot {
            if !out.is_empty() {
                out += "; ";
            }
            out += note;
        }
        out
    }
    /// Nothing stopped, measured, or left a note.
    pub fn empty(&self) -> bool {
        self.stopped.is_empty()
            && self.freed.is_none()
            && self.cache_freed == 0
            && self.cache_notes.is_empty()
            && self.extra_taken.is_empty()
            && self.extra_left.is_empty()
            && self.transcripts_freed == 0
            && self.slot.is_none()
    }
}

/// Exact hub-confirmed ownership proof, checked again immediately before a destructive effect.
pub(crate) struct Lease<'a> {
    pub host: &'a crate::host::Host,
    pub tree: &'a str,
    pub attempt: chrono::DateTime<chrono::Utc>,
    pub marker: Option<&'a str>,
    pub owner: &'a str,
    pub request: Option<&'a str>,
}

/// Resolve existing ancestors even when the tail no longer exists. A broken symlink,
/// inaccessible ancestor, or parent traversal is ambiguous rather than unrelated.
fn resolve_location(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        bail!("session location is not a safe absolute path");
    }
    let mut at = path;
    let mut missing = Vec::new();
    loop {
        match std::fs::canonicalize(at) {
            Ok(mut resolved) => {
                for part in missing.iter().rev() {
                    resolved.push(part);
                }
                return Ok(resolved);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::symlink_metadata(at) {
                    Ok(_) => bail!("session location contains a broken or unresolved symlink"),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e).context("cannot inspect session location"),
                }
                let part = at
                    .file_name()
                    .context("session location has no resolvable ancestor")?;
                missing.push(part.to_os_string());
                at = at
                    .parent()
                    .context("session location has no resolvable ancestor")?;
            }
            Err(e) => return Err(e).context("cannot resolve session location"),
        }
    }
}

async fn check_session_occupancy(
    oc: &crate::opencode::Oc,
    tree: &Path,
    owner_session: Option<&str>,
    owner: &str,
    host: &str,
) -> Result<()> {
    for session in oc.list_all_including_archived().await? {
        let directory = match resolve_location(&session.directory) {
            Ok(directory) => directory,
            Err(_)
                if session.fleet.as_ref().is_some_and(|m| m.host != host)
                    && session.directory.is_absolute()
                    && !session
                        .directory
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                    && !session.directory.starts_with(tree) =>
            {
                continue;
            }
            Err(e) => {
                return Err(e)
                    .context("cannot canonicalize a session location; its occupancy is unknown");
            }
        };
        if !directory.starts_with(tree) {
            continue;
        }
        if session.archived && oc.status(&session.id).await?.stopped() {
            continue;
        }
        let is_owner = Some(session.id.as_str()) == owner_session
            && session.fleet.as_ref().is_some_and(|m| {
                m.agent == owner
                    && m.host == host
                    && m.instance == oc.instance
                    && m.server == oc.server
            });
        if !is_owner {
            bail!("another session still uses the worktree");
        }
    }
    Ok(())
}

impl Lease<'_> {
    fn verify_state(&self, state: &crate::state::State) -> Result<()> {
        let key = crate::state::worktree_key(&self.host.cfg.host, self.tree);
        if !state.retiring.get(&key).is_some_and(|r| {
            r.by == self.host.cfg.host && r.at == self.attempt && r.agent.as_deref() == self.marker
        }) {
            bail!("worktree.retiring attempt changed or is missing on hub");
        }
        if let Some(id) = self.request {
            let r = state
                .path_retires
                .get(id)
                .context("path retirement request disappeared")?;
            if r.request.host != self.host.cfg.host
                || r.request.path != self.tree
                || !matches!(r.phase, crate::state::PathRetirePhase::Running { at } if at == self.attempt)
                || chrono::Utc::now() - r.since > chrono::Duration::minutes(15)
                || chrono::Utc::now() < r.since - chrono::Duration::minutes(1)
            {
                bail!("path retirement request is stale or no longer owns this attempt");
            }
        }
        creation_proven(state, &self.host.cfg.host, self.tree)?;
        if let Some(reason) = new_occupant(state, &self.host.cfg.host, self.tree, self.owner) {
            bail!("{reason}");
        }
        Ok(())
    }

    async fn verify(&self) -> Result<()> {
        let state = self
            .host
            .client
            .state()
            .await
            .context("cannot read hub for retire")?;
        self.verify_state(&state)?;
        let tree = std::fs::canonicalize(self.tree).context("cannot canonicalize worktree")?;
        let owner_session = state
            .agents
            .get(self.owner)
            .and_then(|agent| agent.pane.as_deref());
        check_session_occupancy(
            &self.host.cfg.oc,
            &tree,
            owner_session,
            self.owner,
            &self.host.cfg.host,
        )
        .await?;
        let state = self
            .host
            .client
            .state()
            .await
            .context("cannot recheck hub for retire")?;
        self.verify_state(&state)
    }
}

/// The sweep's retire of a dead agent's tree. Unverified shell holders cannot be mapped
/// to V2 sessions, so their presence refuses retirement without closing or signalling them.
pub(crate) async fn guarded_panes(
    plan: &Plan<'_>,
    wt: &str,
    decide: Option<Decide>,
    wait: Duration,
    panes: &[String],
    recheck: Recheck<'_>,
    lease: &Lease<'_>,
) -> Result<(Outcome, Clean)> {
    let tree = Path::new(wt);
    if !tree.exists() {
        return Ok((Outcome::Gone, Clean::default()));
    }
    let (_a, b) = locks(plan.checkout, tree, wait).await?;
    require_owned_tree(tree)?;
    match assess(plan, wt, decide) {
        Ready::Gone => Ok((Outcome::Gone, Clean::default())),
        Ready::Kept => Ok((Outcome::Kept, Clean::default())),
        Ready::Refused(why) => Ok((Outcome::Refused(why), Clean::default())),
        Ready::Go => {
            // Restored terminal shells have no V2 session identity. Never archive or signal
            // an unverified session merely because a process was associated with a pane.
            if !panes.is_empty() {
                return Ok((
                    Outcome::Refused("unverified session holders; nothing removed".into()),
                    Clean::default(),
                ));
            }
            finish(plan, wt, decide, &b, Some(recheck), Some(lease)).await.with_context(|| {
                format!("the panes are closed but {wt} was not removed; retry with `agent-fleet retire --worktree {wt}`")
            })
        }
    }
}

/// After `assess` said Go (and the caller did what it does first, e.g. close the pane): reads
/// the tree again — the agent may have written since — stashes if told to, and runs the hook,
/// with `--decide=delete` when changes were accepted (the dirt, nothing else: the hook's own
/// guards still stand). `b` is the held repository lock the hook inherits.
pub(crate) async fn finish(
    plan: &Plan<'_>,
    wt: &str,
    decide: Option<Decide>,
    b: &Held,
    recheck: Option<Recheck<'_>>,
    lease: Option<&Lease<'_>>,
) -> Result<(Outcome, Clean)> {
    let tree = Path::new(wt);
    if !tree.exists() {
        return Ok((Outcome::Gone, Clean::default()));
    }
    let found = match read(plan, tree) {
        Ok(f) => f,
        Err(e) => {
            return Ok((
                Outcome::Refused(format!("{e:#}; nothing removed")),
                Clean::default(),
            ));
        }
    };
    let mut extra: Vec<&str> = vec![];
    let mut stashed = None;
    if !found.is_empty() {
        match decide {
            None => {
                return Ok((
                    Outcome::Refused(report(tree, &found, plan.decide_cmd)),
                    Clean::default(),
                ));
            }
            Some(Decide::Keep) => return Ok((Outcome::Kept, Clean::default())),
            Some(Decide::Stash) => {
                let b = branch_of(tree);
                let name = if b.is_empty() {
                    tree.file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned()
                } else {
                    b
                };
                match save_patch(tree, plan.patches, &name, &found) {
                    Ok(f) => stashed = Some(f),
                    Err(e) => {
                        return Ok((
                            Outcome::Refused(format!(
                                "could not stash {wt}: {e:#}; nothing removed"
                            )),
                            Clean::default(),
                        ));
                    }
                }
            }
            Some(Decide::Delete) => {}
        }
        extra.push("--decide=delete");
    }
    let mut clean = Clean::default();
    // The OpenCode server is shared. A process in the tree is not proof that it is
    // safe to stop it, even when it carries an agent marker or a retire hook exists.
    let left = crate::scan::wait_free(tree, LINGER).await;
    if !left.is_empty() {
        return Ok((
            Outcome::Refused(format!(
                "{wt} still has processes in it ({left:?}); no processes stopped and nothing removed"
            )),
            clean,
        ));
    }
    require_owned_tree(tree)?;
    let after_wait = read(plan, tree)?;
    if after_wait != found {
        return Ok((
            Outcome::Refused(format!("{wt} changed during retire; nothing removed")),
            clean,
        ));
    }
    let unpushed = git(tree, &["rev-list", "--count", "HEAD", "--not", "--remotes"])
        .context("cannot establish whether worktree commits are pushed")?;
    if unpushed.trim() != "0" {
        return Ok((
            Outcome::Refused(format!("{wt} has unpushed commits; nothing removed")),
            clean,
        ));
    }
    repos_pushed(tree, plan.reviewer).map_err(anyhow::Error::msg)?;
    clean.freed = crate::scan::dir_bytes_wait(tree).await;
    require_owned_tree(tree)?;
    if read(plan, tree)? != found {
        return Ok((
            Outcome::Refused(format!("{wt} changed during retire; nothing removed")),
            clean,
        ));
    }
    let probe = crate::scan::open_in(tree)
        .await
        .map_err(anyhow::Error::msg)?;
    if !probe.holders.is_empty() {
        return Ok((
            Outcome::Refused(format!("{wt} is in use; nothing removed")),
            clean,
        ));
    }
    let check =
        recheck.context("cannot recheck the worktree.retiring attempt against the live journal")?;
    if let Some(why) = check() {
        return Ok((
            Outcome::Refused(format!("{wt}: {why}; nothing removed")),
            clean,
        ));
    }
    let lease = lease.context("hub-confirmed worktree.retiring lease is required")?;
    let canonical_tree = std::fs::canonicalize(tree)?;
    if canonical_tree != std::fs::canonicalize(lease.tree)? {
        bail!("worktree.retiring lease is for a different path");
    }
    lease.verify().await?;
    run_hook(plan.checkout, wt, plan.script, &extra, b, plan.reviewer).await?;
    if tree.exists() {
        bail!("retire completed without removing {wt}; slot and other resources kept");
    }
    clean.slot = match crate::dev::release(&canonical_tree, &lease.host.cfg.data_dir) {
        Ok(note) => note,
        Err(e) => Some(format!("slot kept: {e:#}")),
    };
    // Resolved before the extra trees go: a gone path no longer canonicalizes.
    let extra_real: Vec<String> = plan
        .extra
        .iter()
        .map(|x| crate::scan::real(&x.to_string_lossy()))
        .collect();
    // A cache dir that is one of the extra trees went (or stayed) with them, never bare.
    for dir in plan
        .cache
        .iter()
        .filter(|d| !extra_real.contains(&crate::scan::real(&d.to_string_lossy())))
    {
        match crate::cache::remove_unused(dir).await {
            Ok(Some(f)) => {
                clean.cache_freed += f.bytes;
                clean.cache_notes.extend(f.note(dir));
            }
            Ok(None) => clean.cache_notes.push(format!("{} in use", dir.display())),
            Err(e) => clean.cache_notes.push(e),
        }
    }
    // Last, the claude leftovers named by the plan: the tree is gone, and a folder whose name
    // also encodes a live path stays (`remove_dead` proves the negative itself).
    for dir in plan.transcripts {
        if let Some(b) = crate::transcripts::remove_dead(dir) {
            clean.transcripts_freed += b;
        }
    }
    Ok((stashed.map_or(Outcome::Retired, Outcome::Stashed), clean))
}

/// The retiring agent's attributed leftovers beyond the tree — its detached jobs (#449):
/// every `run --detach` group it owns, TERM then KILL by pgid, and its other marked strays
/// (an env marker or a marked ancestor) by identity. For an in-place agent these are its
/// only stops: marked processes only, never an unmarked main-checkout one.
async fn stop_detached(state: &crate::state::State, host: &str, agent: &str) -> Vec<String> {
    stop_detached_in(state, host, agent, &crate::scan::env_mark).await
}

async fn stop_detached_in(
    state: &crate::state::State,
    host: &str,
    agent: &str,
    env: &(dyn Fn(u32) -> Option<crate::scan::Marks> + Send + Sync),
) -> Vec<String> {
    let mut notes = Vec::new();
    for d in state
        .detached
        .values()
        .filter(|d| d.host == host && d.agent == agent)
    {
        if env(d.pid).as_ref().and_then(|m| m.agent.as_deref()) == Some(agent) {
            notes.push(format!(
                "group {} still running; automatic process stopping is disabled",
                d.pid
            ));
        }
    }
    if let Some(procs) = crate::scan::table_wait().await {
        let attrib = crate::scan::Attrib::of(state, host, &procs, Vec::new(), env);
        let me = crate::scan::lineage(&procs, std::process::id());
        for p in crate::scan::attributed(&procs, &attrib, agent, &me) {
            notes.push(format!(
                "pid {} still running; automatic process stopping is disabled",
                p.pid
            ));
        }
    }
    notes
}

/// How long a retire waits for a closed pane's processes to leave the tree.
const LINGER: Duration = Duration::from_secs(5);

fn require_owned_tree(tree: &Path) -> Result<PathBuf> {
    let canonical = std::fs::canonicalize(tree).context("cannot canonicalize worktree")?;
    let name = canonical.to_str().context("worktree path is not UTF-8")?;
    let main = main_of(&canonical).context("not a linked worktree")?;
    if std::fs::canonicalize(&main).ok().as_deref() == Some(canonical.as_path())
        || !crate::scan::fleet_marked(name, None)
    {
        bail!(
            "{} is not a marked Fleet-owned linked worktree",
            canonical.display()
        );
    }
    let list = git(&main, &["worktree", "list", "--porcelain"]).context("cannot list worktrees")?;
    if !crate::scan::parse_worktrees(&list)
        .iter()
        .any(|(p, _, _)| std::fs::canonicalize(p).ok().as_deref() == Some(canonical.as_path()))
    {
        bail!("{} is not a registered worktree", canonical.display());
    }
    Ok(canonical)
}

/// The old marker contains only a name and can also have been written by a
/// historical sweep. It proves creation only with the matching successful fresh spawn.
pub(crate) fn creation_proven(state: &crate::state::State, host: &str, tree: &str) -> Result<()> {
    let path = require_owned_tree(Path::new(tree))?;
    let marker =
        crate::scan::marked_agent(&path.to_string_lossy()).context("empty creation marker")?;
    let proven = state.spawns.values().any(|sp| {
        sp.request.host == host
            && sp.request.agent == marker
            && !sp.request.in_place
            && sp.request.worktree.is_none()
            && sp.request.replaces.is_none()
            && !crate::review::borrowed(state, sp)
            && sp.result().is_some_and(|r| {
                r.ok && r
                    .worktree
                    .as_deref()
                    .and_then(|w| std::fs::canonicalize(w).ok())
                    .as_deref()
                    == Some(path.as_path())
            })
    });
    if !proven {
        bail!("worktree creation is not proved by a matching successful fresh spawn");
    }
    Ok(())
}

pub(crate) fn claim_recheck(
    host: &crate::host::Host,
    tree: &str,
    attempt: chrono::DateTime<chrono::Utc>,
    marked: Option<&str>,
    owner: &str,
) -> Option<String> {
    let view = match host.view() {
        Ok(v) => v,
        Err(e) => return Some(format!("fleet state unavailable: {e:#}")),
    };
    let key = crate::state::worktree_key(&host.cfg.host, tree);
    if !view
        .state
        .retiring
        .get(&key)
        .is_some_and(|r| r.by == host.cfg.host && r.at == attempt && r.agent.as_deref() == marked)
    {
        return Some("worktree.retiring attempt changed or is missing".into());
    }
    if let Err(e) = creation_proven(&view.state, &host.cfg.host, tree) {
        return Some(format!("{e:#}"));
    }
    new_occupant(&view.state, &host.cfg.host, tree, owner)
}

fn require_claim(
    state: &crate::state::State,
    host: &str,
    tree: &str,
    agent: Option<&str>,
) -> Result<()> {
    let canonical = std::fs::canonicalize(tree).context("cannot canonicalize worktree")?;
    let key = crate::state::worktree_key(host, &canonical.to_string_lossy());
    let claim = state
        .retiring
        .get(&key)
        .context("worktree.retiring claim is required")?;
    if claim.by != host || agent.is_some_and(|a| claim.agent.as_deref() != Some(a)) {
        bail!("worktree.retiring is owned by another attempt");
    }
    Ok(())
}

/// A snapshot taken after acquiring the journal claim must still show no other
/// live or in-flight user of this canonical tree, including through aliases.
pub(crate) fn new_occupant(
    state: &crate::state::State,
    host: &str,
    path: &str,
    owner: &str,
) -> Option<String> {
    let path = crate::scan::real(path);
    if let Some(marker) = crate::scan::marked_agent(&path)
        && marker != owner
        && state.agents.contains_key(&marker)
    {
        return Some(format!("{marker} is still up and owns the worktree"));
    }
    let overlaps = |other: &str| {
        let other = crate::scan::real(other);
        crate::scan::inside(&other, &path)
    };
    if let Some((agent, _)) = state
        .assigned_worktrees(host)
        .into_iter()
        .find(|(agent, tree)| agent != owner && tree.as_deref().is_some_and(overlaps))
    {
        return Some(format!("{agent} now uses the worktree"));
    }
    for (agent, presence) in &state.agents {
        if agent != owner
            && presence.host == host
            && presence
                .usage
                .as_ref()
                .and_then(|u| u.cwd.as_deref())
                .is_some_and(overlaps)
        {
            return Some(format!("{agent} now uses the worktree"));
        }
    }
    if let Some(spawn) = state.spawns.values().find(|sp| {
        sp.request.host == host
            && sp.result().is_none()
            && (sp.request.worktree.as_deref().is_some_and(overlaps)
                || crate::scan::marked_agent(&path).as_deref() == Some(sp.request.agent.as_str()))
    }) {
        return Some(format!(
            "spawn for {} now claims the worktree",
            spawn.request.agent
        ));
    }
    None
}

/// The guarded retire in one call, for a caller with nothing to do between the read and the
/// removal (the host's close-retire, a failed spawn): locks up to `wait`, `assess`, `finish`.
#[cfg(test)]
pub async fn guarded(
    plan: &Plan<'_>,
    wt: &str,
    decide: Option<Decide>,
    wait: Duration,
) -> Result<(Outcome, Clean)> {
    tests::guarded_fixture(plan, wt, decide, wait).await
}

/// The caller must hold its own hub-confirmed attempt for the duration.
pub(crate) async fn guarded_claimed(
    plan: &Plan<'_>,
    wt: &str,
    decide: Option<Decide>,
    wait: Duration,
    recheck: Recheck<'_>,
    lease: &Lease<'_>,
) -> Result<(Outcome, Clean)> {
    let tree = Path::new(wt);
    if !tree.exists() {
        return Ok((Outcome::Gone, Clean::default()));
    }
    let (_a, b) = locks(plan.checkout, tree, wait).await?;
    require_owned_tree(tree)?;
    if let Some(why) = recheck() {
        return Ok((Outcome::Refused(why), Clean::default()));
    }
    match assess(plan, wt, decide) {
        Ready::Gone => Ok((Outcome::Gone, Clean::default())),
        Ready::Kept => Ok((Outcome::Kept, Clean::default())),
        Ready::Refused(why) => Ok((Outcome::Refused(why), Clean::default())),
        Ready::Go => finish(plan, wt, decide, &b, Some(recheck), Some(lease)).await,
    }
}

// ---------- `agent-fleet retire`, on the agent's host ----------

/// What a retire on this host needs: the CLI fills it from its own process, the host from its
/// config (its OpenCode client, not credentials supplied in a request).
pub struct Here<'a> {
    pub state: &'a crate::state::State,
    pub sp: &'a crate::state::Spawn,
    pub host: &'a str,
    pub decide: Option<Decide>,
    /// `--replace-lead <reason>`: the logged override that may retire a standing lead.
    pub replace_lead: Option<&'a str>,
    pub machine: Option<PathBuf>,
    /// The checkout to use when the repo is not registered: the CLI's own, if it is in one.
    pub cwd_checkout: Option<PathBuf>,
    pub data_dir: &'a Path,
    pub oc: Option<crate::opencode::Oc>,
    /// Asked again once the locks are held, which can take minutes: why not to go on.
    pub recheck: Option<Recheck<'a>>,
    pub(crate) lease: Option<&'a Lease<'a>>,
}

pub type Recheck<'a> = &'a (dyn Fn() -> Option<String> + Send + Sync);

fn archive_proof<'a>(
    state: &'a crate::state::State,
    agent: &str,
    recheck: Option<Recheck<'a>>,
) -> Result<(&'a crate::state::Agent, Recheck<'a>)> {
    let current = state
        .agents
        .get(agent)
        .context("agent is not currently up")?;
    if crate::state::agent_host(agent) != Some(current.host.as_str()) || current.life.is_empty() {
        bail!("cannot prove the agent's current generation and host");
    }
    Ok((
        current,
        recheck.context("cannot recheck the current session")?,
    ))
}

fn session_changed(
    expected: Option<&crate::state::Agent>,
    state: &crate::state::State,
    agent: &str,
) -> Option<String> {
    let current = state.agents.get(agent);
    let same = match (expected, current) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            !a.life.is_empty() && a.life == b.life && a.pane == b.pane && a.host == b.host
        }
        _ => false,
    };
    (!same).then(|| format!("{agent}'s current session changed"))
}

fn refused_by(recheck: Option<Recheck<'_>>) -> Option<Done> {
    recheck
        .and_then(|f| f())
        .map(|why| done(RetireOutcome::Refused, format!("not retired: {why}")))
}

/// What `run_here` did: the text to print (stdout when `ok`, stderr when not), and the BLOCKED
/// message for the agent's lead when the retire was refused over uncommitted changes.
pub struct Done {
    /// `outcome.ok()`.
    pub ok: bool,
    pub outcome: RetireOutcome,
    pub text: String,
    pub blocked: Option<crate::event::MsgSent>,
}

fn done(outcome: RetireOutcome, text: impl Into<String>) -> Done {
    Done {
        ok: outcome.ok(),
        outcome,
        text: text.into(),
        blocked: None,
    }
}

/// The guarded retire of `h.sp`'s agent, here: only a tree the fleet made on THIS host, locked,
/// read, the pane closed, the hook (or `git worktree remove`) run. Never an error: whatever went wrong is the
/// text of a not-ok `Done`.
pub async fn run_here(h: &Here<'_>) -> Done {
    match try_here(h).await {
        Ok(d) => d,
        Err(e) => done(RetireOutcome::Refused, format!("{e:#}")),
    }
}

async fn try_here(h: &Here<'_>) -> Result<Done> {
    let sp = h.sp;
    let agent = crate::spawn::short(&sp.request.agent);
    let standing = matches!(
        h.state.roles.get(&sp.request.agent).map(|r| r.level),
        Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
    );
    if standing && h.replace_lead.is_none() {
        return Ok(done(
            RetireOutcome::Refused,
            "standing lead; leads are not retired",
        ));
    }
    // In place: no tree was made; retire is the pane close and nothing else — plus the
    // agent's own marked processes wherever they detached (#449: never an unmarked one).
    // A READY reviewer in its author's tree (#569) retires the same way: the tree is the author's.
    let borrowed = crate::review::borrowed(h.state, sp);
    if borrowed && sp.result().is_none() && sp.request.host == h.host {
        return Ok(done(
            RetireOutcome::Refused,
            format!("{agent}: its spawn is not answered yet; nothing closed, retire it once it is"),
        ));
    }
    if (sp.request.in_place || borrowed) && sp.request.host == h.host {
        let up = h.state.agents.contains_key(&sp.request.agent);
        let pane = h
            .state
            .agents
            .get(&sp.request.agent)
            .and_then(|a| a.pane.clone());
        let step = pane_step(up, pane.as_deref(), h.oc.as_ref())
            .map_err(|e| anyhow::anyhow!("{agent}: {e}; nothing closed"))?;
        let mut stopped = Vec::new();
        let closed = if step.is_some() && h.decide != Some(Decide::Keep) {
            "pane closed"
        } else {
            "no pane to close"
        };
        if h.decide != Some(Decide::Keep) {
            if let Some(d) = refused_by(h.recheck) {
                return Ok(d);
            }
            if let Some((p, s)) = step {
                archive_session(
                    s,
                    p,
                    &sp.request.agent,
                    spawn_id(h.state, sp),
                    sp.result().and_then(|r| r.worktree.as_deref()),
                    archive_proof(h.state, &sp.request.agent, h.recheck)?,
                )
                .await
                .with_context(|| format!("{agent}: pane {p} did not close"))?;
            }
            stopped = stop_detached(h.state, h.host, &sp.request.agent).await;
        }
        let tail = match stopped.join("; ") {
            t if t.is_empty() => String::new(),
            t => format!("; {t}"),
        };
        return Ok(if h.decide == Some(Decide::Keep) {
            done(
                RetireOutcome::Kept,
                format!("kept {agent}: decided keep; it runs in place, pane untouched"),
            )
        } else if borrowed {
            done(
                RetireOutcome::Retired,
                format!(
                    "{agent} reviewed in its author's tree: {closed}, the tree left alone{tail}"
                ),
            )
        } else {
            done(
                RetireOutcome::Retired,
                format!("{agent} runs in place: {closed}, the checkout left alone{tail}"),
            )
        });
    }
    // The host's own rule: only a tree the fleet made, on THIS host, that no newer spawn handed
    // to another agent — never a main checkout, never another agent's tree.
    let Some((repo, wt, issue)) = h.state.retire_target(&sp.request.agent, h.host) else {
        // The record that made the tree aged out (#390): the agent's marked first cwd proves it.
        if let Some(u) =
            unrecorded(h.state, &sp.request.agent, h.host).map_err(anyhow::Error::msg)?
        {
            let args = PathArgs {
                state: h.state,
                wt: &u.tree,
                host: h.host,
                decide: h.decide,
                machine: h.machine.clone(),
                data_dir: h.data_dir,
            };
            let mut d = try_path(&args, Some((&u, h.oc.as_ref())), h.recheck, h.lease).await?;
            // Only a refusal is a not-ok `Done` here: the lead hears of it as for a recorded tree.
            if !d.ok {
                d.blocked = Some(blocked(sp, &sp.request.repo, sp.request.issue, &d.text));
            }
            return Ok(d);
        }
        bail!(
            "{agent}: no worktree to retire on {} (a main checkout, a tree handed to another agent, or another host's agent)",
            h.host
        );
    };
    // keep = leave it: the pane too, so the host's own close-retire never starts.
    if h.decide == Some(Decide::Keep) {
        return Ok(done(
            RetireOutcome::Kept,
            format!("kept {wt}: decided keep; pane and tree untouched"),
        ));
    }
    if !Path::new(&wt).exists() {
        return gone(h, &wt).await;
    }
    let registered = h
        .machine
        .as_deref()
        .map(crate::setup::registered)
        .transpose()?
        .and_then(|mut r| r.remove(&repo));
    let checkout = checkout_for(&repo, registered, h.cwd_checkout.clone())?;
    let (cfg, _) = crate::spawn::load_in(&checkout, h.machine.as_deref())?;
    let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
    let patches = patches_dir(cfg.retire_patches.as_deref(), home.as_deref(), h.data_dir)?;
    let cache = crate::cache::root()
        .map(|root| crate::cache::owned_by(h.state, h.host, &root, &sp.request.agent, true))
        .unwrap_or_default();
    let extra = extras(
        h.state,
        &clones(h.state, h.host, &checkout),
        &wt,
        &sp.request.agent,
    );
    let cmd = format!("agent-fleet retire {agent}");
    let transcripts =
        crate::transcripts::for_agent_here(&cfg, Some(sp.request.profile.as_str()), &wt);
    let plan = Plan {
        checkout: &checkout,
        script: cfg.retire_script(),
        base: &cfg.base,
        patches: &patches,
        decide_cmd: &cmd,
        cache: &cache,
        extra: &extra,
        reviewer: crate::review::made(sp),
        transcripts: &transcripts,
    };
    // Locked, then read, all BEFORE the pane closes: a refusal leaves the agent up and starts no
    // host retire; the host's retire of the close that does follow waits on these locks and finds
    // the tree gone.
    require_claim(
        h.state,
        h.host,
        &wt,
        crate::scan::marked_agent(&wt).as_deref(),
    )?;
    if h.recheck.is_none() {
        bail!("cannot recheck worktree.retiring against the live journal");
    }
    let (_a, b) = locks(&checkout, Path::new(&wt), WAIT).await?;
    require_owned_tree(Path::new(&wt))?;

    let (outcome, clean) = match assess(&plan, &wt, h.decide) {
        Ready::Gone => return gone(h, &wt).await,
        Ready::Kept => (Outcome::Kept, Clean::default()),
        Ready::Refused(why) => (Outcome::Refused(why), Clean::default()),
        Ready::Go => {
            let pane = h
                .state
                .agents
                .get(&sp.request.agent)
                .and_then(|a| a.pane.clone());
            let up = h.state.agents.contains_key(&sp.request.agent);
            let step = pane_step(up, pane.as_deref(), h.oc.as_ref())
                .map_err(|e| anyhow::anyhow!("refusing to retire {wt}: {e}; nothing removed"))?;
            // Last thing before the pane: the locks and the assessment take minutes.
            if let Some(d) = refused_by(h.recheck) {
                return Ok(d);
            }
            if step.is_some() {
                h.lease
                    .context("hub-confirmed lease required")?
                    .verify()
                    .await?;
            }
            if let Some((p, s)) = step
                && let Err(e) = archive_session(
                    s,
                    p,
                    &sp.request.agent,
                    spawn_id(h.state, sp),
                    Some(&wt),
                    archive_proof(h.state, &sp.request.agent, h.recheck)?,
                )
                .await
            {
                bail!(
                    "refusing to retire {wt}: {agent} is up and its pane {p} did not close ({e:#}); nothing removed"
                );
            }
            // The retiring agent's detached jobs go before the tree (#449).
            let notes = stop_detached(h.state, h.host, &sp.request.agent).await;
            let (o, mut clean) = finish(&plan, &wt, h.decide, &b, h.recheck, h.lease).await?;
            if !notes.is_empty() {
                clean.stopped = match (notes.join("; "), clean.stopped) {
                    (n, s) if s.is_empty() => n,
                    (n, s) => format!("{n}; {s}"),
                };
            }
            (o, clean)
        }
    };
    let tail = match clean.text() {
        t if t.is_empty() => String::new(),
        t => format!(" ({t})"),
    };
    Ok(match outcome {
        Outcome::Retired => done(RetireOutcome::Retired, format!("retired {wt}{tail}")),
        Outcome::Stashed(f) => done(
            RetireOutcome::Stashed,
            format!(
                "stashed {wt}'s uncommitted changes in {} (on this host)\nretired {wt}{tail}",
                f.display()
            ),
        ),
        Outcome::Kept => done(
            RetireOutcome::Kept,
            format!("kept {wt}: decided keep, nothing removed"),
        ),
        Outcome::Gone => gone_done(&wt, &clean.stopped),
        Outcome::Refused(why) => Done {
            ok: false,
            outcome: RetireOutcome::Refused,
            blocked: Some(blocked(sp, &repo, issue, &why)),
            text: why,
        },
    })
}

/// The recorded tree is already gone: a pane still up is closed before the agent counts as
/// retired.
async fn gone(h: &Here<'_>, wt: &str) -> Result<Done> {
    let agent = &h.sp.request.agent;
    let pane = h.state.agents.get(agent).and_then(|a| a.pane.clone());
    let step = pane_step(
        h.state.agents.contains_key(agent),
        pane.as_deref(),
        h.oc.as_ref(),
    )
    .map_err(|e| anyhow::anyhow!("{agent}: {e}; nothing closed"))?;
    if let Some(d) = refused_by(h.recheck) {
        return Ok(d);
    }
    if let Some((p, s)) = step {
        archive_session(
            s,
            p,
            agent,
            spawn_id(h.state, h.sp),
            h.sp.result().and_then(|r| r.worktree.as_deref()),
            archive_proof(h.state, agent, h.recheck)?,
        )
        .await
        .with_context(|| format!("{agent}: pane {p} did not close"))?;
    }
    let notes = stop_detached(h.state, h.host, agent).await;
    Ok(gone_done(wt, &notes.join("; ")))
}

/// The tree was already gone. `notes` says what stopping the agent's jobs came to: the fold
/// drops its keeps on this answer, so a process left running must be named here.
fn gone_done(wt: &str, notes: &str) -> Done {
    let tail = match notes {
        "" => String::new(),
        n => format!(" ({n})"),
    };
    done(
        RetireOutcome::Gone,
        format!("{wt} was already retired{tail}"),
    )
}

/// The BLOCKED message a refused retire sends the agent's lead.
fn blocked(
    sp: &crate::state::Spawn,
    repo: &str,
    issue: Option<u64>,
    why: &str,
) -> crate::event::MsgSent {
    crate::event::MsgSent {
        to: crate::spawn::lead_of(sp),
        kind: "BLOCKED".into(),
        reference: issue.map_or_else(|| repo.to_string(), |n| format!("{repo}#{n}")),
        text: why.to_string(),
        closes: Vec::new(),
        group: None,
    }
}

/// `agent-fleet retire --worktree <path>`: the retire for the agent the fleet never spawned —
/// a pane started by hand leaves no record `retire <agent>` can follow. Same machinery
/// (locks, assess, `guarded` with its wait, leftover stops and freed report), minus the pane
/// step nothing recorded; the safety gates are that the path is a real linked worktree (its
/// own checkout answers `worktree list`), not a main checkout, and nobody up claims it.
#[cfg(test)]
pub async fn run_path(h: &PathArgs<'_>) -> Done {
    if h.decide == Some(Decide::Keep) {
        return done(RetireOutcome::Kept, "decided keep; nothing removed");
    }
    done(
        RetireOutcome::Refused,
        "worktree retirement requires its live host; no path-scoped host request is available",
    )
}

/// Submit an authenticated, single-path request; never impersonate a host or
/// open its replica from the CLI. Older hubs reject the type, older hosts ignore it.
pub async fn request_path(
    client: &crate::client::Client,
    project: &str,
    host: &str,
    path: &str,
    decide: Option<Decide>,
) -> Result<crate::event::WorktreePathRetireResult> {
    let canonical =
        std::fs::canonicalize(path).with_context(|| format!("cannot canonicalize {path}"))?;
    let canonical = canonical
        .to_str()
        .context("worktree path is not UTF-8")?
        .to_string();
    let state = client
        .state()
        .await
        .context("cannot read hub for path retirement")?;
    creation_proven(&state, host, &canonical)?;
    let marker = crate::scan::marked_agent(&canonical).context("empty creation marker")?;
    let servers: std::collections::BTreeSet<_> = state
        .spawns
        .values()
        .filter(|sp| {
            sp.request.host == host
                && sp.request.agent == marker
                && !sp.request.in_place
                && sp.request.worktree.is_none()
                && sp.request.replaces.is_none()
                && !crate::review::borrowed(&state, sp)
                && sp.result().is_some_and(|r| {
                    r.ok && r
                        .worktree
                        .as_deref()
                        .and_then(|p| std::fs::canonicalize(p).ok())
                        .as_deref()
                        == Some(Path::new(&canonical))
                })
        })
        .map(|sp| sp.request.session.clone())
        .collect();
    let server = match servers.iter().collect::<Vec<_>>().as_slice() {
        [server] if !server.is_empty() => (*server).clone(),
        _ => bail!("the worktree's creating server is ambiguous or unknown"),
    };
    let event = Envelope::new(
        crate::event::Actor {
            kind: crate::event::ActorKind::Human,
            id: "human:operator".into(),
        },
        project,
        crate::event::Known::WorktreePathRetireRequested(
            crate::event::WorktreePathRetireRequested {
                host: host.into(),
                server,
                path: canonical,
                decide: decide.map(|d| d.to_string()),
            },
        ),
    );
    let id = event.id.clone();
    client.write_unspooled(&event).await.with_context(|| format!(
        "path retirement was not confirmed; the hub may not support this protocol (request {id})"
    ))?;
    let started = tokio::time::Instant::now();
    let mut running = false;
    loop {
        let state = client
            .state()
            .await
            .context("cannot read path retirement result")?;
        match state.path_retires.get(&id).map(|r| &r.phase) {
            Some(crate::state::PathRetirePhase::Finished { result }) => return Ok(result.clone()),
            Some(crate::state::PathRetirePhase::Running { .. }) => running = true,
            _ => {}
        }
        if (!running && started.elapsed() >= Duration::from_secs(30))
            || started.elapsed() >= Duration::from_secs(15 * 60)
        {
            bail!(
                "path retirement {id} has no confirmed answer; the host may be unavailable or not support this protocol; its outcome may be unknown"
            );
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// What `run_path` needs: the caller's view of fleet state, where the machine's registered
/// checkouts live and the instance's data dir (stash patches land there when fleet.toml does
/// not name `retire_patches`).
pub struct PathArgs<'a> {
    pub state: &'a crate::state::State,
    pub wt: &'a str,
    pub host: &'a str,
    pub decide: Option<Decide>,
    pub machine: Option<PathBuf>,
    pub data_dir: &'a Path,
}

/// Retire a path through a live host. This owns a fresh claim; it never borrows one.
pub(crate) async fn run_path_with_host(host: &crate::host::Host, args: &PathArgs<'_>) -> Done {
    run_path_with_request(host, args, None, &mut None).await
}

async fn run_path_with_request(
    host: &crate::host::Host,
    args: &PathArgs<'_>,
    request: Option<&str>,
    started: &mut Option<chrono::DateTime<chrono::Utc>>,
) -> Done {
    if args.host != host.cfg.host {
        return done(RetireOutcome::Refused, "worktree belongs to another host");
    }
    if args.decide == Some(Decide::Keep) {
        return done(RetireOutcome::Kept, "decided keep; nothing removed");
    }
    let path = match std::fs::canonicalize(args.wt) {
        Ok(p) => p.to_string_lossy().into_owned(),
        Err(e) => {
            return done(
                RetireOutcome::Refused,
                format!("cannot canonicalize worktree: {e}"),
            );
        }
    };
    if request.is_some() && path != args.wt {
        return done(
            RetireOutcome::Refused,
            "worktree path changed since the request",
        );
    }
    let before = match host.view() {
        Ok(v) => v,
        Err(e) => {
            return done(
                RetireOutcome::Refused,
                format!("fleet state unavailable: {e:#}"),
            );
        }
    };
    if let Err(e) = creation_proven(&before.state, &host.cfg.host, &path) {
        return done(RetireOutcome::Refused, format!("{e:#}"));
    }
    let marker = crate::scan::marked_agent(&path);
    let attempt = chrono::Utc::now();
    let live = match host
        .claim_tree_for_request(
            &path,
            attempt,
            marker.as_deref(),
            &[],
            Duration::MAX,
            request,
        )
        .await
    {
        Ok(live) => live,
        Err(e) => return done(RetireOutcome::Refused, e),
    };
    *started = Some(attempt);
    let result = match host.view() {
        Ok(view) => {
            let fresh = PathArgs {
                state: &view.state,
                wt: &path,
                host: &host.cfg.host,
                decide: args.decide,
                machine: args.machine.clone(),
                data_dir: args.data_dir,
            };
            let check = || claim_recheck(host, &path, attempt, marker.as_deref(), "");
            let lease = Lease {
                host,
                tree: &path,
                attempt,
                marker: marker.as_deref(),
                owner: "",
                request,
            };
            match try_path(&fresh, None, Some(&check), Some(&lease)).await {
                Ok(d) => d,
                Err(e) => done(RetireOutcome::Refused, format!("{e:#}")),
            }
        }
        Err(e) => done(
            RetireOutcome::Refused,
            format!("fleet state unavailable: {e:#}"),
        ),
    };
    host.end_retire(
        &path,
        attempt,
        matches!(
            result.outcome,
            RetireOutcome::Retired | RetireOutcome::Stashed | RetireOutcome::Gone
        ),
    )
    .await;
    drop(live);
    result
}

/// Sweep candidates through individually confirmed journal claims.
async fn sweep_host(
    host: &crate::host::Host,
    state: &crate::state::State,
    clones: &[PathBuf],
    agent: &str,
) -> (bool, String) {
    let blind = clones
        .iter()
        .any(|c| git(c, &["worktree", "list", "--porcelain"]).is_none());
    let candidates = extras(state, clones, "", agent);
    let mut taken = Vec::new();
    let mut kept = Vec::new();
    for tree in candidates {
        let path = tree.to_string_lossy().into_owned();
        let args = PathArgs {
            state,
            wt: &path,
            host: &host.cfg.host,
            decide: None,
            machine: host.cfg.config_dir.clone(),
            data_dir: &host.cfg.data_dir,
        };
        let result = run_path_with_host(host, &args).await;
        if result.ok {
            taken.push(path);
        } else {
            kept.push(format!("{path} ({})", result.text));
        }
    }
    let mut parts = Vec::new();
    if !taken.is_empty() {
        parts.push(format!("worktrees taken: {}", taken.join(", ")));
    }
    if !kept.is_empty() {
        parts.push(format!("worktrees left: {}", kept.join(", ")));
    }
    if blind {
        parts.push("some clones could not be listed".into());
    }
    if parts.is_empty() {
        parts.push("none of its trees here".into());
    }
    (!blind, parts.join("; "))
}

/// An up agent on this host whose spawn record no longer proves a tree (it aged out, or is not
/// the one that made the tree), and the tree its first cwd is in: a linked worktree whose spawn
/// marker names this agent (#390).
#[derive(Debug)]
pub struct Unrecorded {
    pub agent: String,
    pub pane: Option<String>,
    pub tree: String,
}

/// The `Unrecorded` that `name` (full id or short name) on `host` proves; `Ok(None)` when no
/// tree the fleet made for it can be shown (the retire answers as it would without this), and
/// `Err` when a short name names more than one up agent here.
pub fn unrecorded(
    state: &crate::state::State,
    name: &str,
    host: &str,
) -> std::result::Result<Option<Unrecorded>, String> {
    let found: Vec<_> = state
        .agents
        .iter()
        .filter(|(id, a)| {
            a.host == host && (id.as_str() == name || crate::spawn::short(id) == name)
        })
        .collect();
    let (id, a) = match found[..] {
        [] => return Ok(None),
        [one] => one,
        _ => {
            let ids: Vec<&str> = found.iter().map(|(id, _)| id.as_str()).collect();
            return Err(format!(
                "{name} names {} agents ({}): use the full id",
                ids.len(),
                ids.join(", ")
            ));
        }
    };
    let Some(cwd) = state.first_cwd.get(id) else {
        return Ok(None);
    };
    // The first cwd may sit inside the tree: the marker is on the tree's root.
    let tree = git(Path::new(cwd), &["rev-parse", "--show-toplevel"])
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| cwd.clone());
    let marked = crate::scan::marked_agent(&tree);
    let proven = marked
        .as_ref()
        .is_some_and(|m| m == id || handed_to(state, id, host, &tree));
    Ok(proven.then(|| Unrecorded {
        agent: id.clone(),
        pane: a.pane.clone(),
        tree,
    }))
}

/// The `retire.requested` `agent-fleet retire <name>` writes. Every retire by agent name goes
/// through the hub, also on the agent's own host: the hub's fold pins the life the request is
/// about, and only that host may answer it. `fallback_project` is the CLI's project for an
/// unrecorded agent, whose spawn record (and its project) is gone.
pub fn request(
    state: &crate::state::State,
    name: &str,
    here: &str,
    decide: Option<Decide>,
    replace_lead: Option<&str>,
    fallback_project: &str,
) -> Result<(String, crate::event::RetireRequested)> {
    let decide = decide.map(|d| d.to_string());
    let replace_lead = replace_lead.map(str::to_string);
    if let Some(sp) = crate::spawn::find_spawn(state, name) {
        // A short name is reused across hosts: never retire an agent by a name that also names
        // another one.
        let mut same: Vec<&str> = state
            .spawns
            .values()
            .filter(|o| crate::spawn::short(&o.request.agent) == name)
            .map(|o| o.request.agent.as_str())
            .collect();
        same.sort();
        same.dedup();
        if same.len() > 1 {
            bail!(
                "{name} names {} agents ({}): use the full id",
                same.len(),
                same.join(", ")
            );
        }
        return Ok((
            sp.project.clone(),
            crate::event::RetireRequested {
                agent: sp.request.agent.clone(),
                host: sp.request.host.clone(),
                decide,
                rule: None,
                replace_lead,
            },
        ));
    }
    // The record aged out (#390): an up agent here whose first cwd is a tree the fleet made for
    // it still retires by name. The host proves it again when it serves the request.
    let Some(u) = unrecorded(state, name, here).map_err(anyhow::Error::msg)? else {
        bail!(
            "{name} has no spawn record and no tree the fleet made for it can be shown here; `agent-fleet retire --worktree <path>` retires a tree by path"
        );
    };
    Ok((
        fallback_project.to_string(),
        crate::event::RetireRequested {
            agent: u.agent,
            host: here.to_string(),
            decide,
            rule: None,
            replace_lead,
        },
    ))
}

/// Why `retire <name>` must not ask `host` now: only its host agent can answer, and it has sent
/// no health lately. `agent` is the full id, which names the server to restart it for.
pub fn unheard(
    state: &crate::state::State,
    agent: &str,
    host: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<String> {
    if state
        .hosts
        .get(host)
        .is_some_and(|h| now - h.ts <= chrono::Duration::minutes(3))
    {
        return None;
    }
    let session = agent.split('/').nth(1).unwrap_or("<server>");
    Some(format!(
        "no health from {host} in 3 min, so nothing was asked. Restart its host agent on {host} (its service, or `agent-fleet host --opencode-url <url> --session {session}`), then run this again"
    ))
}

/// Whether the latest ok spawn of `agent` on `host` handed it `tree` from a predecessor, and no
/// newer spawn handed it on to another. With the marker (which names the chain's first agent,
/// whose record may be gone) this shows the fleet's own tree now belongs to `agent` (#507).
fn handed_to(state: &crate::state::State, agent: &str, host: &str, tree: &str) -> bool {
    let tree = crate::scan::real(tree);
    let names = |w: &str| crate::scan::real(w) == tree;
    let Some(mine) = state
        .spawns
        .values()
        .filter(|s| s.request.host == host && s.request.agent == agent)
        .filter(|s| s.result().is_some_and(|r| r.ok))
        .max_by_key(|s| s.since)
    else {
        return false;
    };
    mine.request.replaces.is_some()
        && !mine.request.in_place
        // A handed-on reviewer works in its author's tree (#569): never its own.
        && !crate::review::borrowed(state, mine)
        && mine.result().and_then(|r| r.worktree.as_deref()).is_some_and(names)
        && !state.held_by_another(agent, mine.since, names)
}

/// Without a surviving spawn, only the verified current session may be
/// archived. Recheck the request under the host's lock before any action.
async fn run_unrecorded_rechecked(
    u: &Unrecorded,
    h: &PathArgs<'_>,
    oc: Option<&crate::opencode::Oc>,
    recheck: Option<Recheck<'_>>,
    lease: Option<&Lease<'_>>,
) -> Done {
    if matches!(
        h.state.roles.get(&u.agent).map(|r| r.level),
        Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
    ) {
        return done(
            RetireOutcome::Refused,
            "standing lead; leads are not retired (its spawn record aged out, so not by name even with --replace-lead)",
        );
    }
    match try_path(h, Some((u, oc)), recheck, lease).await {
        Ok(d) => d,
        Err(e) => done(RetireOutcome::Refused, format!("{e:#}")),
    }
}

/// With no surviving creation proof, retire only the verified current session.
/// The worktree and every other resource remain untouched.
async fn retire_unrecorded_session_only(
    u: &Unrecorded,
    h: &PathArgs<'_>,
    oc: Option<&crate::opencode::Oc>,
    recheck: Recheck<'_>,
) -> Done {
    if matches!(
        h.state.roles.get(&u.agent).map(|r| r.level),
        Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
    ) {
        return done(RetireOutcome::Refused, "standing lead; nothing archived");
    }
    if h.decide == Some(Decide::Keep) {
        return done(
            RetireOutcome::Kept,
            "decided keep; session and worktree unchanged",
        );
    }
    if let Some(why) = recheck() {
        return done(RetireOutcome::Refused, format!("not retired: {why}"));
    }
    match close_unrecorded(u, oc, &u.tree, h.state, Some(recheck)).await {
        Ok(()) => done(
            RetireOutcome::Retired,
            "current session archived; worktree left alone because creation ownership is unproven",
        ),
        Err(e) => done(RetireOutcome::Refused, format!("{e:#}")),
    }
}

/// Closes the pane of an `Unrecorded` agent, or says why nothing is removed.
async fn close_unrecorded(
    u: &Unrecorded,
    oc: Option<&crate::opencode::Oc>,
    wt: &str,
    state: &crate::state::State,
    recheck: Option<Recheck<'_>>,
) -> Result<()> {
    let (p, s) = match (u.pane.as_deref(), oc) {
        (Some(p), Some(s)) => (p, s),
        (None, _) => bail!(
            "refusing to retire {wt}: {} is up and its presence names no pane; nothing removed",
            u.agent
        ),
        (_, None) => bail!(
            "refusing to retire {wt}: {} is up and no OpenCode client is available; nothing removed",
            u.agent
        ),
    };
    archive_session(
        s,
        p,
        &u.agent,
        None,
        Some(wt),
        archive_proof(state, &u.agent, recheck)?,
    )
    .await
    .with_context(|| {
        format!("refusing to retire {wt}: session {p} was not archived; nothing removed")
    })?;
    Ok(())
}

async fn try_path(
    h: &PathArgs<'_>,
    up: Option<(&Unrecorded, Option<&crate::opencode::Oc>)>,
    recheck: Option<Recheck<'_>>,
    lease: Option<&Lease<'_>>,
) -> Result<Done> {
    let me = up.map(|(u, _)| u.agent.as_str());
    if h.wt.trim().is_empty() {
        bail!("--worktree needs a path");
    }
    let tree = Path::new(h.wt);
    if !tree.exists() {
        // The tree went since `unrecorded` read its marker: the agent's pane is still up.
        let mut notes = Vec::new();
        if let Some((u, sock)) = up {
            if let Some(d) = refused_by(recheck) {
                return Ok(d);
            }
            close_unrecorded(u, sock, h.wt, h.state, recheck).await?;
            notes = stop_detached(h.state, h.host, &u.agent).await;
        }
        return Ok(gone_done(h.wt, &notes.join("; ")));
    }
    // The tree's own checkout answers for it: `git-common-dir` of a linked worktree is the
    // main checkout's `.git`; of a plain checkout it is the path's own `.git` — never retired.
    let common = git(
        tree,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .with_context(|| format!("{} is not a git worktree", h.wt))?;
    let Some(repo) = Path::new(common.trim()).parent().map(Path::to_path_buf) else {
        bail!("{} is not a git worktree", h.wt);
    };
    if crate::scan::real(&repo.to_string_lossy()) == crate::scan::real(h.wt) {
        bail!(
            "{} is a main checkout: a retire only removes a linked worktree",
            h.wt
        );
    }
    let listed = git(&repo, &["worktree", "list", "--porcelain"])
        .map(|s| crate::scan::parse_worktrees(&s))
        .unwrap_or_default();
    if !listed
        .iter()
        .any(|(p, _, _)| crate::scan::real(p) == crate::scan::real(h.wt))
    {
        bail!("{} is no worktree of {}", h.wt, repo.display());
    }
    let wt = crate::scan::real(h.wt);
    creation_proven(h.state, h.host, &wt)?;
    // Nobody up may claim it: not an agent's assigned worktree (its first cwd may sit inside
    // the tree), and no agent's usage puts it inside either — a live agent's tree is refused,
    // whoever made it.
    if let Some((who, _)) = h
        .state
        .assigned_worktrees(h.host)
        .into_iter()
        .filter(|(who, _)| Some(who.as_str()) != me)
        .find(|(_, t)| {
            t.as_deref().is_some_and(|a| {
                let a = crate::scan::real(a);
                crate::scan::inside(&a, &wt)
            })
        })
    {
        bail!("{wt} is {who}'s worktree, and {who} is up; nothing removed");
    }
    if let Some(who) = h.state.agents.iter().find_map(|(id, a)| {
        if Some(id.as_str()) == me {
            return None;
        }
        a.usage
            .as_ref()
            .and_then(|u| u.cwd.as_deref())
            .is_some_and(|c| crate::scan::inside(&crate::scan::real(c), &wt))
            .then_some(id)
    }) {
        bail!("{wt} is {who}'s worktree, and {who} is up; nothing removed");
    }
    // A spawn in flight keeps its claim too: a handoff's request names the tree; a fresh
    // spawn's marker names the agent while its path is still unrecorded; and an answered
    // spawn whose agent is not up yet has a tree still being landed in. An agent `State::life`
    // reads dead since that record lands no more: its stale claim blocks nothing (#438,
    // #534). One that was down BEFORE the spawn is still claimed: a respawn was asked for.
    let marked = crate::scan::marked_agent(&wt);
    let now = chrono::Utc::now();
    let dead = |s: &crate::state::Spawn| {
        use crate::presence::Life;
        match h.state.life(&s.request.agent, now) {
            // Dead since this record, not an earlier life.
            Life::Down { since } | Life::Gone { since } => since >= s.answered().unwrap_or(s.since),
            Life::Retired => true,
            Life::Unknown | Life::Requested { .. } | Life::Up => false,
        }
    };
    if let Some(s) = h.state.spawns.values().find(|s| match s.result() {
        None => {
            !dead(s)
                && (s
                    .request
                    .worktree
                    .as_deref()
                    .is_some_and(|w| crate::scan::real(w) == wt)
                    || marked.as_deref() == Some(s.request.agent.as_str()))
        }
        Some(r) if r.ok => {
            !h.state.agents.contains_key(&s.request.agent)
                && !dead(s)
                && (marked.as_deref() == Some(s.request.agent.as_str())
                    || r.worktree
                        .as_deref()
                        .is_some_and(|w| crate::scan::real(w) == wt))
        }
        Some(_) => false,
    }) {
        bail!(
            "a spawn in flight ({}) already claims {wt}; nothing removed",
            s.request.agent
        );
    }
    // Only a tree the fleet made is retired by path — a spawn's record names it, or the
    // marker a spawn left in its git admin dir is there (the proof `dead_worktrees` trusts).
    // On a worktree nobody spawned — the user's own — a retire would still stop his
    // reparented dev servers: refuse before any check that could clear the way.
    if !crate::scan::fleet_marked(&wt, Some(&repo.to_string_lossy())) {
        bail!("{wt} is no worktree the fleet made: no spawn record or marker names it");
    }
    // A worktree of a plain repo (no fleet.toml anywhere) retires with the defaults:
    // `git worktree remove`, base origin/main, patches in the instance's data dir. A fleet.toml
    // that exists but does not parse is still an error, not silently skipped.
    let cfg = if repo.join(".agent-fleet/fleet.toml").exists()
        || h.machine
            .as_deref()
            .is_some_and(|m| m.join("fleet.toml").exists())
    {
        Some(crate::spawn::load_in(&repo, h.machine.as_deref())?.0)
    } else {
        None
    };
    let base = cfg
        .as_ref()
        .map_or_else(|| "origin/main".to_string(), |c| c.base.clone());
    let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
    let patches = patches_dir(
        cfg.as_ref().and_then(|c| c.retire_patches.as_deref()),
        home.as_deref(),
        h.data_dir,
    )?;
    // The agent being retired, else the marker's: a handoff chain's marker names its first.
    let owner = me.or(marked.as_deref());
    let cache = match (crate::cache::root(), owner) {
        (Some(root), Some(agent)) => crate::cache::owned_by(h.state, h.host, &root, agent, false),
        _ => Vec::new(),
    };
    let extra = owner
        .map(|agent| extras(h.state, &clones(h.state, h.host, &repo), &wt, agent))
        .unwrap_or_default();
    let cmd = format!("agent-fleet retire --worktree {}", h.wt);
    // The spawn whose record names the tree, else the one its marker names: it is the
    // reviewer's answer and the profile `[retire] transcripts` is read from.
    let maker = h
        .state
        .spawns
        .values()
        .filter(|s| {
            !crate::review::borrowed(h.state, s)
                && s.result()
                    .and_then(|r| r.worktree.as_deref())
                    .is_some_and(|w| crate::scan::real(w) == wt)
        })
        .max_by_key(|s| s.since)
        .or_else(|| {
            marked
                .as_deref()
                .and_then(|a| crate::spawn::find_spawn(h.state, a))
        });
    let reviewer = maker.is_some_and(crate::review::made);
    let transcripts = cfg
        .as_ref()
        .map(|c| {
            crate::transcripts::for_agent_here(c, maker.map(|s| s.request.profile.as_str()), &wt)
        })
        .unwrap_or_default();
    // A sweep claims one path at a time without an operator request ID.
    // Neither form of path retirement owns neighbouring trees or shared caches.
    let single_path = up.is_none() || lease.is_some_and(|l| l.request.is_some());
    let plan = Plan {
        checkout: &repo,
        script: if single_path {
            None
        } else {
            cfg.as_ref().and_then(|c| c.retire_script())
        },
        base: &base,
        patches: &patches,
        decide_cmd: &cmd,
        cache: if single_path { &[] } else { &cache },
        extra: if single_path { &[] } else { &extra },
        reviewer,
        transcripts: if single_path { &[] } else { &transcripts },
    };
    require_claim(h.state, h.host, &wt, marked.as_deref())?;
    if recheck.is_none() {
        bail!("cannot recheck worktree.retiring against the live journal");
    }
    require_owned_tree(Path::new(&wt))?;
    let (outcome, clean) = match up {
        None => {
            let (_a, b) = locks(&repo, Path::new(&wt), WAIT).await?;
            if let Some(d) = refused_by(recheck) {
                return Ok(d);
            }
            require_owned_tree(Path::new(&wt))?;
            match assess(&plan, &wt, h.decide) {
                Ready::Gone => (Outcome::Gone, Clean::default()),
                Ready::Kept => (Outcome::Kept, Clean::default()),
                Ready::Refused(why) => (Outcome::Refused(why), Clean::default()),
                Ready::Go => finish(&plan, &wt, h.decide, &b, recheck, lease).await?,
            }
        }
        // As `try_here`: locked and read before the pane closes, so a refusal leaves it up.
        Some((u, sock)) => {
            let (_a, b) = locks(&repo, Path::new(&wt), WAIT).await?;
            match assess(&plan, &wt, h.decide) {
                Ready::Gone => {
                    if let Some(d) = refused_by(recheck) {
                        return Ok(d);
                    }
                    close_unrecorded(u, sock, &wt, h.state, recheck).await?;
                    let clean = Clean {
                        stopped: stop_detached(h.state, h.host, &u.agent).await.join("; "),
                        ..Clean::default()
                    };
                    (Outcome::Gone, clean)
                }
                Ready::Kept => (Outcome::Kept, Clean::default()),
                Ready::Refused(why) => (Outcome::Refused(why), Clean::default()),
                Ready::Go => {
                    if let Some(d) = refused_by(recheck) {
                        return Ok(d);
                    }
                    close_unrecorded(u, sock, &wt, h.state, recheck).await?;
                    // The retiring agent's detached jobs go before the tree (#449).
                    let notes = stop_detached(h.state, h.host, &u.agent).await;
                    // No record is left for the host's close-retire to try again.
                    let (o, mut clean) = finish(&plan, &wt, h.decide, &b, recheck, lease)
                        .await
                        .with_context(|| {
                            format!(
                                "{}'s pane is closed but {wt} was not removed; retry with `agent-fleet retire --worktree {wt}`",
                                u.agent
                            )
                        })?;
                    if !notes.is_empty() {
                        clean.stopped = match (notes.join("; "), clean.stopped) {
                            (n, s) if s.is_empty() => n,
                            (n, s) => format!("{n}; {s}"),
                        };
                    }
                    (o, clean)
                }
            }
        }
    };
    let tail = match clean.text() {
        t if t.is_empty() => String::new(),
        t => format!(" ({t})"),
    };
    Ok(match outcome {
        Outcome::Retired => done(RetireOutcome::Retired, format!("retired {wt}{tail}")),
        Outcome::Stashed(f) => done(
            RetireOutcome::Stashed,
            format!(
                "stashed {wt}'s uncommitted changes in {} (on this host)\nretired {wt}{tail}",
                f.display()
            ),
        ),
        Outcome::Kept => done(
            RetireOutcome::Kept,
            format!("kept {wt}: decided keep, nothing removed"),
        ),
        Outcome::Gone => gone_done(&wt, &clean.stopped),
        Outcome::Refused(why) => done(RetireOutcome::Refused, why),
    })
}

/// After `agent` retired on `here`: one `trees.requested` for each other host up (a
/// `host.health` in the last 3 minutes), to take the trees the agent left there. None unless
/// `outcome` removed it: a kept or refused agent still uses its trees.
pub fn sweep_requests(
    s: &crate::state::State,
    agent: &str,
    repo: &str,
    here: &str,
    now: chrono::DateTime<chrono::Utc>,
    outcome: RetireOutcome,
) -> Vec<crate::event::TreesRequested> {
    if !outcome.removed() {
        return Vec::new();
    }
    s.hosts
        .iter()
        .filter(|(h, x)| h.as_str() != here && now - x.ts <= chrono::Duration::minutes(3))
        .map(|(h, _)| crate::event::TreesRequested {
            agent: agent.to_string(),
            host: h.clone(),
            repo: repo.to_string(),
        })
        .collect()
}

/// Each asked host's answer to its `trees.requested` (`asked`: host, request id), as
/// `on <host>: <text>`, waiting up to 30 s; a host that has not answered by then is named so.
pub async fn wait_sweeps(
    client: &crate::client::Client,
    asked: &[(String, String)],
) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let s = client.state().await.ok();
        let answer = |id: &str| s.as_ref()?.sweeps.get(id)?.result.clone();
        if asked.iter().all(|(_, id)| answer(id).is_some())
            || tokio::time::Instant::now() >= deadline
        {
            return asked
                .iter()
                .map(|(h, id)| match answer(id) {
                    Some(r) => format!("on {h}: {}", r.text),
                    None => format!("on {h}: no answer within 30 s (trees.requested {id})"),
                })
                .collect();
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The host's side of `trees.requested`: each asked of this host, unanswered and young, once.
/// Its clones of the repository are its connected checkout and every main checkout its worktree
/// reports name (`clones`); an answer says what went and what stayed.
pub async fn serve_sweeps(host: &crate::host::Host, seen: &mut std::collections::HashSet<String>) {
    let Ok(view) = host.view() else { return };
    let state = &view.state;
    let now = chrono::Utc::now();
    seen.retain(|id| state.sweeps.get(id).is_some_and(|w| w.result.is_none()));
    let due: Vec<(String, crate::event::TreesRequested)> = state
        .sweeps
        .iter()
        .filter(|(id, w)| {
            w.request.host == host.cfg.host
                && w.result.is_none()
                && now - w.since <= crate::spawn::REQUEST_MAX_AGE
                && seen.insert((*id).clone())
        })
        .map(|(id, w)| (id.clone(), w.request.clone()))
        .collect();
    for (id, req) in due {
        // Two host agents (server labels) on one machine both see the request: one machine
        // lock, and a request already answered when it is taken is left alone.
        let lock = std::env::temp_dir().join("agent-fleet-trees.lock");
        let Ok(_held) = lock_file(&lock, Duration::ZERO, "another host agent's sweep").await else {
            seen.remove(&id);
            continue;
        };
        if host
            .view()
            .is_ok_and(|v| v.state.sweeps.get(&id).is_some_and(|w| w.result.is_some()))
        {
            continue;
        }
        let Some(_busy) = host.busy_guard(format!("tree sweep of {}", req.agent)) else {
            seen.remove(&id);
            continue;
        };
        let connected = host
            .cfg
            .checkouts_now()
            .ok()
            .and_then(|mut c| c.remove(&req.repo));
        // No connected checkout: a clone the host's worktree reports name for the repository.
        let start = connected.or_else(|| {
            state
                .worktrees
                .values()
                .filter(|w| w.state.host == host.cfg.host)
                .map(|w| PathBuf::from(&w.state.repo))
                .find(|p| crate::spawn::slug_of(p).as_deref() == Some(req.repo.as_str()))
        });
        let (ok, text) = match start {
            None => (false, format!("no clone of {} on this host", req.repo)),
            Some(c) => {
                let clones = clones(state, &host.cfg.host, &c);
                sweep_host(host, state, &clones, &req.agent).await
            }
        };
        host.publish(
            host.presence(crate::event::Known::TreesResult(
                crate::event::TreesResult {
                    agent: req.agent.clone(),
                    ok,
                    text,
                },
            ))
            .re(&id),
        )
        .await;
    }
}

/// Follows the hub until the request's `retire.result` arrives. A retire waits on locks (90 s)
/// and the repository's hook, so the wait is longer than a spawn's poll interval suggests.
pub async fn wait_result(client: &crate::client::Client, id: &str) -> Result<RetireResult> {
    let deadline = tokio::time::Instant::now()
        + crate::spawn::REQUEST_MAX_AGE
            .to_std()
            .unwrap_or(Duration::from_secs(900));
    loop {
        match client.state().await {
            Ok(s) => {
                if let Some(r) = s.retires.get(id)
                    && let Some((outcome, text)) = r.closed()
                {
                    let agent = r.request.agent.clone();
                    return Ok(RetireResult::new(agent, outcome, text.to_string()));
                }
            }
            Err(e) if e.downcast_ref::<crate::client::Refused>().is_some() => {
                bail!("waiting for the retire result: {e:#}");
            }
            Err(_) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "no retire.result for {id} within 15 min — the agent's host may be down (or too old an agent-fleet to answer retire requests)"
            );
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Why an open request must not run any more: the agent it was asked of is not the one there
/// now, or an idle rule's agent got work since.
pub fn stale(state: &crate::state::State, r: &crate::retire_state::Retire) -> Option<String> {
    let agent = &r.request.agent;
    let up = state.agents.get(agent);
    if r.newer_life(up.map(|a| a.life.as_str())) || state.respawned_since(agent, r.since) {
        return Some(format!(
            "{agent} began a newer life after this retire was asked"
        ));
    }
    let idle_rule = r.request.rule.as_deref() == Some(crate::idle::AUTO_RETIRE_RULE);
    // Judged over the whole idle stretch the rule relied on, not from `r.since`: work can
    // arrive between the decision and the request.
    let new_work = up.is_some_and(|a| {
        let stretch = a.worked.unwrap_or(a.since);
        a.state == crate::event::AgentState::Working
            || a.worked
                .is_some_and(|t| t > r.since - crate::idle::RETIRE_AFTER)
            || crate::idle::told_unanswered(state, agent, a)
            || state.tasks.values().any(|t| {
                !t.state().is_terminal()
                    && t.owner() == Some(agent.as_str())
                    && t.assigned_at().is_some_and(|at| at > stretch)
            })
    });
    (idle_rule && new_work).then(|| format!("{agent} has new work since it was idle"))
}

/// Why the run of `id` must not close anything any more.
fn void(state: &crate::state::State, id: &str) -> Option<String> {
    match state.retires.get(id).filter(|r| r.open()) {
        Some(r) => stale(state, r),
        None => Some("this retire was answered elsewhere".into()),
    }
}

fn expired(r: &crate::retire_state::Retire, now: chrono::DateTime<chrono::Utc>) -> bool {
    now - r.since > crate::spawn::REQUEST_MAX_AGE
}

/// The open `retire.requested` ids this host should answer: its own, not seen before. One
/// older than a spawn request may be is answered `expired`, not run.
pub fn due(
    state: &crate::state::State,
    host: &str,
    session: &str,
    seen: &mut std::collections::HashSet<String>,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<String> {
    seen.retain(|id| state.retires.get(id).is_some_and(|r| r.open()));
    state
        .retires
        .iter()
        .filter(|(id, r)| {
            r.request.host == host
                // One host agent per server label: pane ids repeat across sessions, so only the
                // session the agent runs in may close its pane.
                // Much later any session may answer `expired`: that touches no pane, and the
                // agent's session or spawn record may be gone. Not at once: the owner may still
                // be running a retire it took just before the request expired.
                && (now - r.since > crate::spawn::REQUEST_MAX_AGE * 2
                    || crate::spawn::find_spawn(state, &r.request.agent)
                        .is_some_and(|sp| sp.request.session == session)
                    // The record may have aged out: the full agent id still names its server
                    // session (`agent:<host>/<session>/<name>`).
                    || r.request.agent.split('/').nth(1) == Some(session))
                && r.open()
                && seen.insert((*id).clone())
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// The host's retire journal directory, under the instance data dir.
const SPOOL_DIR: &str = "retire-spool";
const SPOOL_MAX_AGE: chrono::Duration = chrono::Duration::hours(24);

/// What is durable about one taken request. `running` (with the tree of an unrecorded agent,
/// once known: a rerun can no longer find it after the pane closed) is replaced by `answer`
/// before anything is published; a restart then sends the same events again instead of running
/// the retire again. A file still `running` after a crash means no answer was completed, so the
/// request is taken up again.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
enum SpoolEntry {
    Running {
        tree: Option<String>,
    },
    Answer {
        id: String,
        /// Not yet accepted: the follow-ups (the lead's BLOCKED, sweep requests), then the
        /// `retire.result`.
        send: Vec<Envelope<crate::event::Known>>,
    },
}

fn spool_file(root: &Path, id: &str) -> PathBuf {
    let safe: String = id
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' => c,
            _ => '_',
        })
        .collect();
    root.join(SPOOL_DIR).join(format!("{safe}.json"))
}

fn read_spool(file: &Path) -> Result<SpoolEntry> {
    Ok(serde_json::from_slice(&std::fs::read(file)?)?)
}

fn write_spool(root: &Path, id: &str, entry: &SpoolEntry) -> Result<()> {
    let file = spool_file(root, id);
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = file.with_extension("tmp");
    std::fs::File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(&serde_json::to_vec(entry)?)?;
            f.sync_all()
        })
        .with_context(|| format!("write {}", tmp.display()))?;
    std::fs::rename(&tmp, &file).with_context(|| format!("replace {}", file.display()))?;
    Ok(())
}

/// What `serve` remembers between ticks: the requests it has taken up, and the events the hub
/// did not take. `dir` is the instance data dir whose retire spool survives a host restart.
pub struct Served {
    seen: std::collections::HashSet<String>,
    unsent: Vec<(String, Vec<Envelope<crate::event::Known>>)>,
    dir: PathBuf,
}

impl Served {
    /// Loads what a previous host process completed but could not send. Running entries are
    /// deliberately not taken from here: their work may have stopped halfway, so the ordinary
    /// request path runs them again.
    pub fn load(data_dir: &Path) -> Self {
        let mut unsent = Vec::new();
        if let Ok(files) = std::fs::read_dir(data_dir.join(SPOOL_DIR)) {
            for file in files.flatten().map(|f| f.path()) {
                if file.extension().and_then(|x| x.to_str()) != Some("json") {
                    continue;
                }
                match read_spool(&file) {
                    Ok(SpoolEntry::Answer { id, send }) => unsent.push((id, send)),
                    Ok(SpoolEntry::Running { .. }) => {}
                    Err(e) => eprintln!(
                        "agent-fleet host: retire spool {} is unreadable ({e:#}); ignored",
                        file.display()
                    ),
                }
            }
        }
        // Also taken: a request whose answer still waits must not run again while the hub
        // refuses it, though the fold still holds it open.
        Self {
            seen: unsent.iter().map(|(id, _)| id.clone()).collect(),
            unsent,
            dir: data_dir.to_path_buf(),
        }
    }

    /// `Some` when an earlier run of `id` stopped before its answer: the tree it had found.
    fn interrupted(&self, id: &str) -> Option<Option<String>> {
        match read_spool(&spool_file(&self.dir, id)) {
            Ok(SpoolEntry::Running { tree }) => Some(tree),
            _ => None,
        }
    }

    fn write(&self, id: &str, entry: &SpoolEntry) -> Result<()> {
        write_spool(&self.dir, id, entry)
            .inspect_err(|e| eprintln!("agent-fleet host: retire {id}: could not journal: {e:#}"))
    }

    /// Journals `send`, publishes it in order, and keeps what the hub refused for the next
    /// tick (and, journaled, for the next process). A journal write that failed is retried then.
    async fn deliver(
        &mut self,
        host: &crate::host::Host,
        id: String,
        send: Vec<Envelope<crate::event::Known>>,
    ) {
        let entry = |send: &Vec<_>| SpoolEntry::Answer {
            id: id.clone(),
            send: send.clone(),
        };
        let _ = self.write(&id, &entry(&send));
        let mut left = Vec::new();
        for e in send {
            if host.publish(e.clone()).await {
                continue;
            }
            if chrono::Utc::now() - e.ts > SPOOL_MAX_AGE {
                eprintln!(
                    "agent-fleet host: retire {id}: giving up on {} after {} h refused",
                    e.body.type_name(),
                    SPOOL_MAX_AGE.num_hours()
                );
            } else {
                left.push(e);
            }
        }
        if left.is_empty() {
            self.clear(&id);
        } else {
            let _ = self.write(&id, &entry(&left));
            self.unsent.push((id, left));
        }
    }

    /// Removes old `running` files whose request will not be taken up again.
    fn prune(&self, state: &crate::state::State) {
        let Ok(files) = std::fs::read_dir(self.dir.join(SPOOL_DIR)) else {
            return;
        };
        for file in files.flatten().map(|f| f.path()) {
            let id = file.file_stem().and_then(|x| x.to_str()).unwrap_or("");
            let old = std::fs::metadata(&file)
                .and_then(|m| m.modified())
                .is_ok_and(|t| {
                    chrono::Utc::now() - chrono::DateTime::<chrono::Utc>::from(t) > SPOOL_MAX_AGE
                });
            if old
                && !state.retires.get(id).is_some_and(|r| r.open())
                && matches!(read_spool(&file), Ok(SpoolEntry::Running { .. }))
            {
                self.clear(id);
            }
        }
    }

    fn clear(&self, id: &str) {
        let file = spool_file(&self.dir, id);
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => eprintln!(
                "agent-fleet host: retire {id}: could not remove {}: {e:#}",
                file.display()
            ),
        }
    }
}

/// Serve only the new path-scoped protocol. A linked worktree.retiring is the durable
/// start record: a Running request is never executed again, including after restart.
async fn serve_path_requests(host: &crate::host::Host) {
    let Ok(state) = host.client.state().await else {
        return;
    };
    let requests: Vec<_> = state
        .path_retires
        .iter()
        .filter(|(_, r)| {
            r.request.host == host.cfg.host
                && r.request.server == host.cfg.session
                && matches!(r.phase, crate::state::PathRetirePhase::Requested)
        })
        .map(|(id, r)| (id.clone(), r.clone()))
        .collect();
    for (id, record) in requests {
        // Never append a linked start ahead of its request in the local fold.
        // The host's normal sync loop will bring it in on a later tick.
        if !host
            .view()
            .is_ok_and(|v| v.state.path_retires.get(&id) == Some(&record))
        {
            continue;
        }
        let Some(_busy) = host.busy_guard(format!("path retire {}", record.request.path)) else {
            continue;
        };
        let now = chrono::Utc::now();
        let mut started = None;
        let result = if now - record.since > chrono::Duration::minutes(15)
            || now < record.since - chrono::Duration::minutes(1)
        {
            done(RetireOutcome::Refused, "path retirement request expired")
        } else {
            let view = match host.view() {
                Ok(view) => view,
                Err(_) => continue,
            };
            let decide = record
                .request
                .decide
                .as_deref()
                .and_then(|v| v.parse().ok());
            let args = PathArgs {
                state: &view.state,
                wt: &record.request.path,
                host: &host.cfg.host,
                decide,
                machine: host.cfg.config_dir.clone(),
                data_dir: &host.cfg.data_dir,
            };
            run_path_with_request(host, &args, Some(&id), &mut started).await
        };
        // A rival may have won while this host was acquiring the claim. Its attempt
        // is never answered on its behalf; the hub also checks the exact attempt.
        let event = host
            .presence(crate::event::Known::WorktreePathRetireResult(
                crate::event::WorktreePathRetireResult {
                    host: host.cfg.host.clone(),
                    path: record.request.path.clone(),
                    ok: result.ok,
                    text: result.text,
                    attempt: started,
                },
            ))
            .re(&id);
        if let Err(e) = host.client.write_exclusive(&event).await {
            eprintln!("agent-fleet host: path retire {id} result not confirmed: {e:#}");
        }
    }
}

/// The host's side: run each retire asked of this host and answer it. Runs on the spawn loop's
/// tick, one at a time, so a retire never overlaps another on this host.
pub async fn serve(host: &crate::host::Host, served: &mut Served) {
    serve_path_requests(host).await;
    let Ok(view) = host.view() else { return };
    served.prune(&view.state);
    // What the hub did not take is sent again, never worked out again: the retire ran.
    for (id, mut send) in std::mem::take(&mut served.unsent) {
        // An answer to a request that no longer takes one is dropped; the follow-ups are not.
        if !view.state.retires.get(&id).is_some_and(|r| r.answerable()) {
            send.retain(|e| !matches!(e.body, crate::event::Known::RetireResult(_)));
        }
        served.deliver(host, id, send).await;
    }
    let ids = due(
        &view.state,
        &host.cfg.host,
        &host.cfg.session,
        &mut served.seen,
        chrono::Utc::now(),
    );
    for id in ids {
        // Read again for each: an earlier retire can take minutes, and `stale` must see now.
        let Ok(view) = host.view() else {
            served.seen.remove(&id);
            continue;
        };
        let state = &view.state;
        let Some(req) = state.retires.get(&id).filter(|r| r.open()) else {
            continue;
        };
        // A self-update drain waits for this: a restart mid-hook would kill it half done.
        let Some(_busy) = host.busy_guard(format!("retire of {}", req.request.agent)) else {
            served.seen.remove(&id);
            continue;
        };
        // Nothing irreversible runs before the journal can say this host took the request:
        // without even that local write it is refused rather than run untracked.
        let interrupted = served.interrupted(&id);
        let journaled = interrupted.clone().flatten();
        let found = match crate::spawn::find_spawn(state, &req.request.agent) {
            Some(_) => None,
            None => unrecorded(state, &req.request.agent, &host.cfg.host)
                .ok()
                .flatten()
                .map(|u| u.tree),
        };
        let tree = found.or_else(|| journaled.clone());
        let unjournaled = served
            .write(&id, &SpoolEntry::Running { tree: tree.clone() })
            .err();
        let refusal = if let Some(e) = unjournaled {
            Some(done(
                RetireOutcome::Refused,
                format!("not run: this host cannot journal the retire ({e:#})"),
            ))
        } else if expired(req, chrono::Utc::now()) {
            let why = "older than a retire request may be; ask again";
            let text = match interrupted {
                None => format!("not run: {why}"),
                Some(_) => {
                    let next = tree
                        .clone()
                        .or_else(|| {
                            crate::spawn::find_spawn(state, &req.request.agent)?
                                .result()?
                                .worktree
                                .clone()
                        })
                        .filter(|t| Path::new(t).exists())
                        .map(|t| {
                            format!(
                                ", or run `agent-fleet retire --worktree {t}` on {}",
                                host.cfg.host
                            )
                        })
                        .unwrap_or_default();
                    format!(
                        "a host restart interrupted it, so it may have run in part: {why}{next}"
                    )
                }
            };
            Some(done(RetireOutcome::Expired, text))
        } else {
            stale(state, req).map(|why| done(RetireOutcome::Refused, format!("not retired: {why}")))
        };
        let mut owned = None;
        let mut claim_refusal = None;
        if refusal.is_none() && req.request.decide.as_deref() != Some("keep") {
            let known = crate::spawn::find_spawn(state, &req.request.agent);
            let unrecorded_session_only = known.is_none()
                && unrecorded(state, &req.request.agent, &host.cfg.host)
                    .ok()
                    .flatten()
                    .is_some_and(|u| creation_proven(state, &host.cfg.host, &u.tree).is_err());
            let session_only = unrecorded_session_only
                || known
                    .is_some_and(|sp| sp.request.in_place || crate::review::borrowed(state, sp));
            let target = if session_only {
                None
            } else {
                state
                    .retire_target(&req.request.agent, &host.cfg.host)
                    .map(|(_, wt, _)| wt)
                    .or_else(|| {
                        unrecorded(state, &req.request.agent, &host.cfg.host)
                            .ok()
                            .flatten()
                            .map(|u| u.tree)
                    })
            };
            if let Some(wt) = target
                && Path::new(&wt).exists()
            {
                match std::fs::canonicalize(&wt) {
                    Ok(path) => {
                        let path = path.to_string_lossy().into_owned();
                        let marker = crate::scan::marked_agent(&path);
                        let attempt = chrono::Utc::now();
                        match creation_proven(state, &host.cfg.host, &path) {
                            Err(e) => {
                                claim_refusal = Some(done(RetireOutcome::Refused, format!("{e:#}")))
                            }
                            Ok(()) => match host
                                .claim_tree(
                                    &path,
                                    attempt,
                                    marker.as_deref(),
                                    std::slice::from_ref(&req.request.agent),
                                    Duration::MAX,
                                )
                                .await
                            {
                                Ok(live) => owned = Some((path, attempt, marker, live)),
                                Err(e) => claim_refusal = Some(done(RetireOutcome::Refused, e)),
                            },
                        }
                    }
                    Err(e) => {
                        claim_refusal = Some(done(
                            RetireOutcome::Refused,
                            format!("cannot canonicalize worktree: {e}"),
                        ))
                    }
                }
            }
        }
        let current = match host.view() {
            Ok(v) => v,
            Err(_) => {
                if let Some((path, attempt, _, live)) = owned {
                    host.end_retire(&path, attempt, false).await;
                    drop(live);
                }
                served.seen.remove(&id);
                continue;
            }
        };
        let state = &current.state;
        let Some(req) = state.retires.get(&id).filter(|r| r.open()) else {
            if let Some((path, attempt, _, live)) = owned {
                host.end_retire(&path, attempt, false).await;
                drop(live);
            }
            continue;
        };
        let refusal = refusal.or(claim_refusal);
        let expected_session = state.agents.get(&req.request.agent);
        let lease = owned.as_ref().map(|(path, attempt, marker, _)| Lease {
            host,
            tree: path,
            attempt: *attempt,
            marker: marker.as_deref(),
            owner: &req.request.agent,
            request: None,
        });
        let (done, project) = match crate::spawn::find_spawn(state, &req.request.agent) {
            _ if refusal.is_some() => (refusal.expect("checked"), req.project.clone()),
            None => {
                let decide = req
                    .request
                    .decide
                    .as_deref()
                    .and_then(|d| d.parse::<Decide>().ok());
                match unrecorded(state, &req.request.agent, &host.cfg.host) {
                    Ok(Some(u)) => {
                        let session_only = owned.is_none()
                            && creation_proven(state, &host.cfg.host, &u.tree).is_err();
                        let recheck = || match host.view() {
                            Ok(v) => void(&v.state, &id)
                                .or_else(|| {
                                    session_changed(expected_session, &v.state, &req.request.agent)
                                })
                                .or_else(|| match owned.as_ref() {
                                    Some((path, attempt, marker, _)) => claim_recheck(
                                        host,
                                        path,
                                        *attempt,
                                        marker.as_deref(),
                                        &u.agent,
                                    ),
                                    None if session_only => None,
                                    None => Some("this retire has no worktree claim".into()),
                                }),
                            Err(e) => Some(format!("the fleet state cannot be read: {e:#}")),
                        };
                        let args = PathArgs {
                            state,
                            wt: &u.tree,
                            host: &host.cfg.host,
                            decide,
                            machine: host.cfg.config_dir.clone(),
                            data_dir: &host.cfg.data_dir,
                        };
                        (
                            if session_only {
                                retire_unrecorded_session_only(
                                    &u,
                                    &args,
                                    Some(&host.cfg.oc),
                                    &recheck,
                                )
                                .await
                            } else {
                                run_unrecorded_rechecked(
                                    &u,
                                    &args,
                                    Some(&host.cfg.oc),
                                    Some(&recheck),
                                    lease.as_ref(),
                                )
                                .await
                            },
                            req.project.clone(),
                        )
                    }
                    Ok(None) if journaled.is_some() => {
                        let tree = journaled.expect("checked");
                        let done = if Path::new(&tree).exists() {
                            done(
                                RetireOutcome::Refused,
                                format!(
                                    "a host restart interrupted this retire after its pane closed: run `agent-fleet retire --worktree {tree}` on {}",
                                    host.cfg.host
                                ),
                            )
                        } else {
                            done(
                                RetireOutcome::Gone,
                                format!("{tree} was retired before a host restart"),
                            )
                        };
                        (done, req.project.clone())
                    }
                    Ok(None) => (
                        done(
                            RetireOutcome::Refused,
                            format!("{} has no spawn record", req.request.agent),
                        ),
                        req.project.clone(),
                    ),
                    Err(why) => (
                        done(RetireOutcome::Refused, format!("not retired: {why}")),
                        req.project.clone(),
                    ),
                }
            }
            Some(sp) => {
                let decide = req
                    .request
                    .decide
                    .as_deref()
                    .and_then(|d| d.parse::<Decide>().ok());
                let recheck = || match host.view() {
                    Ok(v) => void(&v.state, &id)
                        .or_else(|| session_changed(expected_session, &v.state, &req.request.agent))
                        .or_else(|| {
                            owned.as_ref().and_then(|(path, attempt, marker, _)| {
                                claim_recheck(
                                    host,
                                    path,
                                    *attempt,
                                    marker.as_deref(),
                                    &req.request.agent,
                                )
                            })
                        }),
                    Err(e) => Some(format!("the fleet state cannot be read: {e:#}")),
                };
                let here = Here {
                    recheck: Some(&recheck),
                    lease: lease.as_ref(),
                    state,
                    sp,
                    host: &host.cfg.host,
                    decide,
                    replace_lead: req.request.replace_lead.as_deref(),
                    machine: host.cfg.config_dir.clone(),
                    // The host's `--repo` flags too, as a spawn resolves its checkout.
                    cwd_checkout: host
                        .cfg
                        .checkouts_now()
                        .ok()
                        .and_then(|mut c| c.remove(&sp.request.repo)),
                    data_dir: &host.cfg.data_dir,
                    oc: Some(host.cfg.oc.clone()),
                };
                (run_here(&here).await, req.project.clone())
            }
        };
        if let Some((path, attempt, _, live)) = owned {
            host.end_retire(
                &path,
                attempt,
                matches!(
                    done.outcome,
                    RetireOutcome::Retired | RetireOutcome::Stashed | RetireOutcome::Gone
                ),
            )
            .await;
            drop(live);
        }
        let mut done = done;
        let session_only = crate::spawn::find_spawn(state, &req.request.agent)
            .is_some_and(|sp| sp.request.in_place || crate::review::borrowed(state, sp));
        if done.ok
            && !session_only
            && matches!(
                done.outcome,
                RetireOutcome::Retired | RetireOutcome::Stashed | RetireOutcome::Gone
            )
            && let Some(sp) = crate::spawn::find_spawn(state, &req.request.agent)
            && let Some(checkout) = host
                .cfg
                .checkouts_now()
                .ok()
                .and_then(|mut c| c.remove(&sp.request.repo))
        {
            let found = clones(state, &host.cfg.host, &checkout);
            let (_, details) = sweep_host(host, state, &found, &req.request.agent).await;
            if details != "none of its trees here" {
                done.text.push_str(&format!("; {details}"));
            }
        }
        let mut send = Vec::new();
        if let Some(body) = done.blocked {
            send.push(Envelope::new(
                host.actor(),
                &project,
                crate::event::Known::MsgSent(body),
            ));
        }
        // Without a spawn record there is no repository to look for on other hosts.
        if !session_only && let Some(sp) = crate::spawn::find_spawn(state, &req.request.agent) {
            for r in sweep_requests(
                state,
                &req.request.agent,
                &sp.request.repo,
                &host.cfg.host,
                chrono::Utc::now(),
                done.outcome,
            ) {
                send.push(host.presence(crate::event::Known::TreesRequested(r)));
            }
        }
        let answer = RetireResult::new(req.request.agent.clone(), done.outcome, done.text);
        send.push(
            host.presence(crate::event::Known::RetireResult(answer))
                .re(&id),
        );
        served.deliver(host, id, send).await;
    }
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn path_request_is_never_queued_for_later_execution() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        let client = crate::client::Client::new("http://127.0.0.1:1", "t".into(), spool.clone());
        let event = Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Human,
                id: "human:operator".into(),
            },
            "p",
            crate::event::Known::WorktreePathRetireRequested(
                crate::event::WorktreePathRetireRequested {
                    host: "h".into(),
                    server: "s".into(),
                    path: "/w/t".into(),
                    decide: None,
                },
            ),
        );
        assert!(client.queue(&event).is_err());
        assert!(client.write(&event).await.is_err());
        assert!(!spool.exists());
    }

    #[tokio::test]
    async fn path_cli_sends_operator_request_and_waits_for_the_live_host() {
        let f = fx();
        let agent = "agent:h/s/t-1";
        f.mark(agent);
        sh(&f.co, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        let (_, spawn) = spawned_in(&f, agent);
        let hub_path = f.co.parent().unwrap().join("cli-hub.db");
        let hub_store = crate::store::Store::open(&hub_path).unwrap();
        wrote_spawn(&hub_store, &spawn);
        let hub = crate::hub::Hub::new(hub_store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host_of(&f, oc, base);
        wrote_spawn(&replica, &spawn);
        let cli = request_path(&host.client, "p", "h", f.wt(), None);
        let serve = async {
            loop {
                let events = crate::store::Store::open(&hub_path).unwrap().all().unwrap();
                if let Some(request) = events.iter().find(|e| {
                    matches!(
                        e.body,
                        crate::event::Body::Known(
                            crate::event::Known::WorktreePathRetireRequested(_)
                        )
                    )
                }) {
                    assert_eq!(request.actor.id, "human:operator");
                    replica.append(request).unwrap();
                    serve_path_requests(&host).await;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(cli, serve) })
                .await
                .unwrap();
        assert!(result.unwrap().ok);
        assert!(!f.wt.exists());
    }

    #[tokio::test]
    async fn restart_never_reexecutes_a_running_path_request() {
        let f = fx();
        let agent = "agent:h/s/t-1";
        f.mark(agent);
        let (_, spawn) = spawned_in(&f, agent);
        let hub_store =
            crate::store::Store::open(&f.co.parent().unwrap().join("restart-hub.db")).unwrap();
        wrote_spawn(&hub_store, &spawn);
        let hub = crate::hub::Hub::new(hub_store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host_of(&f, oc.clone(), base.clone());
        wrote_spawn(&replica, &spawn);
        let request = Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Human,
                id: "human:operator".into(),
            },
            "p",
            crate::event::Known::WorktreePathRetireRequested(
                crate::event::WorktreePathRetireRequested {
                    host: "h".into(),
                    server: "s".into(),
                    path: f.wt().into(),
                    decide: None,
                },
            ),
        );
        let id = request.id.clone();
        host.client.write_unspooled(&request).await.unwrap();
        replica.append(&request.into_event()).unwrap();
        let attempt = chrono::Utc::now();
        let live = host
            .claim_tree_for_request(f.wt(), attempt, Some(agent), &[], Duration::MAX, Some(&id))
            .await
            .unwrap();
        drop(live);
        drop(replica);
        drop(host);
        let (restarted, _) = serving_host_of(&f, oc, base);
        serve_path_requests(&restarted).await;
        assert!(f.wt.exists(), "a running request must not be replayed");
        assert!(
            matches!(restarted.client.state().await.unwrap().path_retires[&id].phase,
            crate::state::PathRetirePhase::Running { at } if at == attempt)
        );
        restarted.end_retire(f.wt(), attempt, false).await;
    }

    #[tokio::test]
    async fn path_request_removes_only_the_claimed_tree_and_is_not_replayed() {
        let f = fx();
        let agent = "agent:h/s/t-1";
        f.mark(agent);
        sh(&f.co, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        let neighbour = f.co.parent().unwrap().join("neighbour");
        std::fs::create_dir(&neighbour).unwrap();
        std::fs::write(neighbour.join("keep"), "untouched").unwrap();
        let (_, spawn) = spawned_in(&f, agent);
        let hub_path = f.co.parent().unwrap().join("hub-path.db");
        let hub_store = crate::store::Store::open(&hub_path).unwrap();
        wrote_spawn(&hub_store, &spawn);
        let hub = crate::hub::Hub::new(hub_store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host_of(&f, oc, base);
        wrote_spawn(&replica, &spawn);
        let request = Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Human,
                id: "human:operator".into(),
            },
            "p",
            crate::event::Known::WorktreePathRetireRequested(
                crate::event::WorktreePathRetireRequested {
                    host: "h".into(),
                    server: "s".into(),
                    path: f.wt().into(),
                    decide: None,
                },
            ),
        );
        let id = request.id.clone();
        host.client.write_unspooled(&request).await.unwrap();
        replica.append(&request.into_event()).unwrap();
        serve_path_requests(&host).await;
        let state = host.client.state().await.unwrap();
        assert!(matches!(&state.path_retires[&id].phase,
            crate::state::PathRetirePhase::Finished { result } if result.ok));
        assert!(!f.wt.exists());
        assert_eq!(
            std::fs::read_to_string(neighbour.join("keep")).unwrap(),
            "untouched"
        );
        let before = crate::store::Store::open(&hub_path).unwrap().len().unwrap();
        serve_path_requests(&host).await;
        assert_eq!(
            crate::store::Store::open(&hub_path).unwrap().len().unwrap(),
            before
        );
        assert!(host.client.state().await.unwrap().tasks.is_empty());
    }

    #[tokio::test]
    async fn path_cli_refuses_old_hub_without_touching_the_path() {
        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        let f = fx();
        f.mark("agent:h/s/t-1");
        let (state, _) = spawned_in(&f, "agent:h/s/t-1");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route(
                "/state",
                get(move || {
                    let state = state.clone();
                    async move { Json(state) }
                }),
            )
            .route("/events", post(|| async { StatusCode::BAD_REQUEST }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client =
            crate::client::Client::new(&base, "t".into(), f.co.parent().unwrap().join("spool"));
        let err = request_path(&client, "p", "h", f.wt(), None)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("may not support this protocol"));
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn archived_status_is_queried_only_for_overlapping_locations() {
        use axum::{
            Json, Router,
            extract::{Path as AxPath, State},
            routing::get,
        };
        use serde_json::json;
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let tree = root.join("tree");
        let other = root.join("other");
        std::fs::create_dir(&tree).unwrap();
        std::fs::create_dir(&other).unwrap();
        let calls: Arc<Mutex<Vec<String>>> = Default::default();
        let listing = json!({"data":[
            {"id":"ses_parent","title":"main","location":{"directory":root},"time":{"archived":null}},
            {"id":"ses_remote","title":"remote","location":{"directory":"/unavailable/remote"},"metadata":{"fleet":{"instance":"test","host":"other","server":"s","name":"x","agent":"agent:other/s/x","spawn":null,"run":null,"level":null,"lead":null,"role":null}},"time":{"archived":null}},
            {"id":"ses_other","title":"other","location":{"directory":other},"time":{"archived":1}},
            {"id":"ses_here","title":"here","location":{"directory":tree},"time":{"archived":1}}
        ],"cursor":{}});
        let app =
            Router::new()
                .route(
                    "/api/session",
                    get(move || {
                        let listing = listing.clone();
                        async move { Json(listing) }
                    }),
                )
                .route(
                    "/api/session/active",
                    get(|| async { Json(json!({"data":{}})) }),
                )
                .route(
                    "/api/session/{id}/permission",
                    get(
                        |State(calls): State<Arc<Mutex<Vec<String>>>>,
                         AxPath(id): AxPath<String>| async move {
                            calls.lock().unwrap().push(id);
                            Json(json!({"data":[]}))
                        },
                    ),
                )
                .route(
                    "/api/session/{id}/form",
                    get(|| async { Json(json!({"data":[]})) }),
                )
                .route(
                    "/api/session/{id}",
                    get(|AxPath(id): AxPath<String>| async move {
                        Json(json!({"data":{"id":id,"outcome":"failed"}}))
                    }),
                )
                .with_state(calls.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let oc = crate::opencode::Oc::new(format!("http://{address}"), "test", "s");
        check_session_occupancy(&oc, &tree, None, "", "h")
            .await
            .unwrap();
        assert_eq!(*calls.lock().unwrap(), ["ses_here"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn occupancy_keeps_symlinked_tree_and_unresolved_local_location() {
        use axum::{Json, Router, routing::get};
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let tree = root.join("tree");
        std::fs::create_dir(&tree).unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&tree, &alias).unwrap();
        let broken = root.join("broken");
        std::os::unix::fs::symlink(root.join("missing"), &broken).unwrap();
        for (location, remote, allowed) in [
            (alias.clone(), false, false),
            (broken.clone(), false, false),
            (alias, true, false),
            (broken, true, true),
        ] {
            let fleet = remote.then(|| json!({"instance":"test","host":"other","server":"s","name":"x","agent":"agent:other/s/x","spawn":null,"run":null,"level":null,"lead":null,"role":null}));
            let listing = json!({"data":[{"id":"ses_x","title":"x","location":{"directory":location},"metadata":{"fleet":fleet},"time":{"archived":null}}],"cursor":{}});
            let app = Router::new().route(
                "/api/session",
                get(move || {
                    let listing = listing.clone();
                    async move { Json(listing) }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let oc = crate::opencode::Oc::new(format!("http://{address}"), "test", "s");
            assert_eq!(
                check_session_occupancy(&oc, &tree, None, "", "h")
                    .await
                    .is_ok(),
                allowed
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn location_resolution_handles_missing_tails_and_rejects_ambiguity() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let other = root.join("other");
        std::fs::create_dir(&other).unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&other, &alias).unwrap();
        assert_eq!(
            resolve_location(&alias.join("missing/child")).unwrap(),
            other.join("missing/child")
        );
        assert!(resolve_location(Path::new("relative/path")).is_err());
        assert!(resolve_location(&root.join("other/../unknown")).is_err());
        let broken = root.join("broken");
        std::os::unix::fs::symlink(root.join("absent"), &broken).unwrap();
        assert!(resolve_location(&broken.join("child")).is_err());
    }

    #[tokio::test]
    async fn claims_are_exclusive_and_lease_checks_the_exact_attempt_on_hub() {
        let f = fx();
        let agent = "agent:h/s/t-1";
        f.mark(agent);
        let (_, spawn) = spawned_in(&f, agent);
        let hub_store = crate::store::Store::open(&f.co.parent().unwrap().join("hub.db")).unwrap();
        wrote_spawn(&hub_store, &spawn);
        let hub = crate::hub::Hub::new(hub_store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = crate::hub::router(hub, "t".into());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host_of(&f, oc, url);
        wrote_spawn(&replica, &spawn);

        let attempt = chrono::Utc::now();
        let live = host
            .claim_tree(f.wt(), attempt, Some(agent), &[], Duration::MAX)
            .await
            .unwrap();
        let lease = Lease {
            host: &host,
            tree: f.wt(),
            attempt,
            marker: Some(agent),
            owner: "",
            request: None,
        };
        lease.verify().await.unwrap();
        let other = attempt + chrono::Duration::milliseconds(1);
        assert!(
            host.claim_tree(f.wt(), other, Some(agent), &[], Duration::MAX)
                .await
                .is_err()
        );
        lease.verify().await.unwrap();
        host.end_retire(f.wt(), attempt, false).await;
        drop(live);
        assert!(lease.verify().await.is_err());
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn an_unreachable_hub_never_grants_a_local_retire_claim() {
        let f = fx();
        let agent = "agent:h/s/t-1";
        f.mark(agent);
        let (_, spawn) = spawned_in(&f, agent);
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host(&f, oc);
        wrote_spawn(&replica, &spawn);
        let result = host
            .claim_tree(f.wt(), chrono::Utc::now(), Some(agent), &[], Duration::MAX)
            .await;
        assert!(result.is_err());
        assert!(host.view().unwrap().state.retiring.is_empty());
        assert!(f.wt.exists());
    }

    #[test]
    fn creation_requires_marker_and_matching_fresh_successful_spawn() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let (mut state, _) = spawned_in(&f, id);
        assert!(creation_proven(&state, "h", f.wt()).is_err());
        f.mark(id);
        assert!(creation_proven(&state, "h", f.wt()).is_ok());
        assert!(creation_proven(&state, "other", f.wt()).is_err());
        let sp = state.spawns.get_mut("e1").unwrap();
        sp.request.in_place = true;
        assert!(creation_proven(&state, "h", f.wt()).is_err());
        let sp = state.spawns.get_mut("e1").unwrap();
        sp.request.in_place = false;
        sp.request.worktree = Some(f.wt().into());
        assert!(creation_proven(&state, "h", f.wt()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn another_live_agent_through_a_symlink_blocks_the_attempt() {
        let f = fx();
        let owner = "agent:h/s/t-1";
        let (mut state, _) = spawned_in(&f, owner);
        let link = f.co.parent().unwrap().join("alias");
        std::os::unix::fs::symlink(&f.wt, &link).unwrap();
        add_up(&mut state, "agent:h/s/other", &link.to_string_lossy());
        let reason = new_occupant(&state, "h", f.wt(), owner);
        assert!(reason.is_some_and(|r| r.contains("agent:h/s/other")));
    }

    #[test]
    fn an_agent_in_the_parent_directory_does_not_occupy_a_child_worktree() {
        let f = fx();
        let mut state = crate::state::State::default();
        add_up(
            &mut state,
            "agent:h/s/other",
            f.co.parent().unwrap().to_str().unwrap(),
        );
        assert!(new_occupant(&state, "h", f.wt(), "").is_none());
    }

    #[tokio::test]
    async fn v2_archive_requires_matching_fleet_identity_and_location() {
        let f = fx();
        let (oc, calls) = oc_fake(f.co.parent().unwrap());
        let mut state = up_in("agent:h/s/t-1", f.wt());
        let current = state.agents.get_mut("agent:h/s/t-1").unwrap();
        current.life = "life-1".into();
        current.pane = Some("ses_check".into());
        let recheck = || None;
        assert!(
            archive_session(
                &oc,
                "ses_check",
                "agent:h/s/wrong",
                Some("spawn"),
                Some(f.wt()),
                (current, &recheck),
            )
            .await
            .is_err()
        );
        assert!(calls.lock().unwrap().is_empty());
        assert!(
            archive_session(
                &oc,
                "ses_check",
                "agent:h/s/t-1",
                Some("spawn"),
                Some(f.co.to_str().unwrap()),
                (current, &recheck),
            )
            .await
            .is_err()
        );
        assert!(calls.lock().unwrap().is_empty());
        archive_session(
            &oc,
            "ses_check",
            "agent:h/s/t-1",
            Some("spawn"),
            Some(f.wt()),
            (current, &recheck),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[tokio::test]
    async fn in_place_retire_archives_current_rotated_failed_session_without_deleting_tree() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let (mut state, mut spawn) = spawned_in(&f, id);
        spawn.request.in_place = true;
        let mut result = spawn.result().unwrap().clone();
        result.worktree = None;
        result.pane = Some("ses_old".into());
        spawn.set_result_for_test(Some(result));
        state.spawns.clear();
        state.spawns.insert("spawn".into(), spawn);
        let current = state.agents.get_mut(id).unwrap();
        current.life = "life-1".into();
        current.pane = Some("ses_current".into());
        let (oc, calls) = oc_replying(f.co.parent().unwrap(), "failed_turn");
        let recheck = || None;
        let here = Here {
            state: &state,
            sp: &state.spawns["spawn"],
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: None,
            data_dir: f.co.parent().unwrap(),
            oc: Some(oc),
            recheck: Some(&recheck),
            lease: None,
        };
        let result = run_here(&here).await;
        assert!(result.ok, "{}", result.text);
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        assert!(f.wt.exists(), "in-place retirement never deletes a tree");
    }

    #[tokio::test]
    async fn unrecorded_current_session_can_archive_but_changed_generation_cannot() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let mut state = up_in(id, f.wt());
        let current = state.agents.get_mut(id).unwrap();
        current.life = "life-1".into();
        current.pane = Some("ses_current".into());
        let u = Unrecorded {
            agent: id.into(),
            pane: Some("ses_current".into()),
            tree: f.wt().into(),
        };
        let (oc, calls) = oc_fake(f.co.parent().unwrap());
        let changed = || Some("current session changed".to_string());
        assert!(
            close_unrecorded(&u, Some(&oc), f.wt(), &state, Some(&changed))
                .await
                .is_err()
        );
        assert!(calls.lock().unwrap().is_empty());
        let unchanged = || None;
        let args = PathArgs {
            state: &state,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        };
        let result = retire_unrecorded_session_only(&u, &args, Some(&oc), &unchanged).await;
        assert!(result.ok, "{}", result.text);
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        assert!(f.wt.exists(), "archiving alone never deletes a tree");
    }

    #[test]
    fn tree_requires_creation_mark_and_journal_claim_at_canonical_path() {
        let f = fx();
        assert!(require_owned_tree(&f.wt).is_err());
        f.mark("agent:h/s/t-1");
        let canonical = require_owned_tree(&f.wt).unwrap();
        let mut state = crate::state::State::default();
        assert!(require_claim(&state, "h", f.wt(), Some("agent:h/s/t-1")).is_err());
        state.retiring.insert(
            crate::state::worktree_key("h", &canonical.to_string_lossy()),
            crate::state::RetiringTree {
                by: "h".into(),
                at: chrono::Utc::now(),
                agent: Some("agent:h/s/t-1".into()),
            },
        );
        assert!(require_claim(&state, "h", f.wt(), Some("agent:h/s/t-1")).is_ok());
        assert!(require_claim(&state, "h", f.wt(), Some("agent:h/s/other")).is_err());
    }

    #[tokio::test]
    async fn retire_of_an_in_place_agent_succeeds_and_touches_no_tree() {
        use crate::state::State;
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "r-1", "agent": "agent:h/s/r-1", "host": "h", "session": "s", "repo": "o/r",
            "branch": "r-1", "profile": "p", "brief": "x", "why": "t", "in_place": true
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "agent:h/s/me".into(),
            "p".into(),
            chrono::Utc::now(),
        );
        let state = State::default(); // agent not up: nothing to close
        let data = std::env::temp_dir();
        let here = Here {
            state: &state,
            sp: &sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: None,
            data_dir: &data,
            oc: None,
            recheck: None,
            lease: None,
        };
        let d = run_here(&here).await;
        assert!(d.ok, "{}", d.text);
        assert!(d.text.contains("left alone"));
    }

    /// #569: a READY reviewer in its author's tree closes its pane and leaves the tree, even
    /// with the author down, where the tree would otherwise look like the reviewer's own.
    #[tokio::test]
    async fn retire_of_a_reviewer_in_its_author_s_tree_closes_the_pane_and_keeps_the_tree() {
        use crate::state::State;
        let tree = tempfile::tempdir().unwrap();
        let wt = tree.path().to_string_lossy().into_owned();
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv12-01234567", "agent": "agent:h/s/s-rv12-01234567", "host": "h",
            "session": "s", "repo": "o/r", "branch": "dv-7", "profile": "sonnet", "brief": "x",
            "worktree": wt,
            "why": "agent:h/s/dv-7 READY o/r#12 at 01234567; profile devin has review = \"sonnet\""
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "host:h".into(),
            "r".into(),
            chrono::Utc::now(),
        )
        .with_answer_for_test(
            Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/s-rv12-01234567".into(),
                ok: true,
                pane: None,
                worktree: Some(wt.clone()),
                error: None,
            }),
            None,
        );
        assert!(crate::review::borrowed(
            &crate::state::State::default(),
            &sp
        ));
        let state = State::default(); // author and reviewer down
        let data = std::env::temp_dir();
        let here = Here {
            state: &state,
            sp: &sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: None,
            data_dir: &data,
            oc: None,
            recheck: None,
            lease: None,
        };
        let d = run_here(&here).await;
        assert!(d.ok, "{}", d.text);
        assert!(d.text.contains("its author's tree"), "{}", d.text);
        assert!(
            d.text.contains("no pane to close"),
            "nothing was up: {}",
            d.text
        );
        assert!(tree.path().exists(), "the author's tree stays");
        // Not answered yet: its pane may still come up, so it is not called retired.
        let mut flight = sp.clone();
        flight.set_result_for_test(None);
        let d = run_here(&Here {
            sp: &flight,
            ..here
        })
        .await;
        assert!(!d.ok, "{}", d.text);
        assert!(d.text.contains("not answered yet"), "{}", d.text);
    }

    fn standing_in_place(level: crate::event::Level) -> (crate::state::Spawn, crate::state::State) {
        use crate::state::{Role, State};
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "lead", "agent": "agent:h/s/lead", "host": "h", "session": "s", "repo": "o/r",
            "branch": "lead", "profile": "p", "brief": "x", "why": "t", "in_place": true
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "agent:h/s/me".into(),
            "p".into(),
            chrono::Utc::now(),
        );
        let mut state = State::default();
        state.roles.insert(
            sp.request.agent.clone(),
            Role {
                model_role: None,
                level,
                lead: None,
                domain: None,
                by: "agent:h/s/me".into(),
                since: chrono::Utc::now(),
            },
        );
        (sp, state)
    }

    fn lead_here<'a>(
        state: &'a crate::state::State,
        sp: &'a crate::state::Spawn,
        replace_lead: Option<&'a str>,
        data: &'a Path,
    ) -> Here<'a> {
        Here {
            state,
            sp,
            host: "h",
            decide: None,
            replace_lead,
            machine: None,
            cwd_checkout: None,
            data_dir: data,
            oc: None,
            recheck: None,
            lease: None,
        }
    }

    #[tokio::test]
    async fn a_standing_lead_refuses_retire_without_replace_lead() {
        for level in [
            crate::event::Level::DomainLead,
            crate::event::Level::RootCoordinator,
        ] {
            let (sp, state) = standing_in_place(level);
            let data = std::env::temp_dir();
            let d = run_here(&lead_here(&state, &sp, None, &data)).await;
            assert!(!d.ok, "{level:?}");
            assert_eq!(d.text, "standing lead; leads are not retired", "{level:?}");
        }
    }

    #[tokio::test]
    async fn replace_lead_lets_a_standing_lead_retire() {
        for level in [
            crate::event::Level::DomainLead,
            crate::event::Level::RootCoordinator,
        ] {
            let (sp, state) = standing_in_place(level);
            let data = std::env::temp_dir();
            let d = run_here(&lead_here(&state, &sp, Some("broken pane"), &data)).await;
            assert!(d.ok, "{level:?}: {}", d.text);
        }
    }

    #[test]
    fn the_replace_lead_reason_is_in_the_retire_request_event() {
        let body = crate::event::RetireRequested {
            agent: "agent:h/s/lead".into(),
            host: "h".into(),
            decide: None,
            rule: None,
            replace_lead: Some("broken pane".into()),
        };
        let json = serde_json::to_value(body).unwrap();
        assert_eq!(json["replace_lead"], "broken pane");
    }

    #[test]
    fn a_host_runs_only_its_own_unanswered_retires_once() {
        use crate::event::RetireRequested;
        use crate::state::{Retire, State};
        let now = chrono::Utc::now();
        let mut state = State::default();
        let mut add = |id: &str, host: &str, age_min: i64, answered: bool| {
            let r = Retire::requested(
                RetireRequested {
                    agent: "agent:kir/s/a".into(),
                    host: host.into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                },
                "agent:mac/s/me".into(),
                "p".into(),
                now - chrono::Duration::minutes(age_min),
                None,
            );
            let r = match answered {
                true => r.answered(crate::event::RetireOutcome::Retired),
                false => r,
            };
            state.retires.insert(id.into(), r);
        };
        add("mine", "kir", 1, false);
        add("theirs", "mac", 1, false);
        add("done", "kir", 1, true);
        add("old", "kir", 60, false);
        state.spawns.insert(
            "sp".into(),
            crate::state::Spawn::requested(
                crate::event::SpawnRequested {
                    model_role: None,
                    expect: None,
                    name: "a".into(),
                    agent: "agent:kir/s/a".into(),
                    host: "kir".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: None,
                    branch: "b".into(),
                    profile: "p".into(),
                    brief: String::new(),
                    level: None,
                    lead: None,
                    worktree: None,
                    replaces: None,
                    handoff: None,
                    in_place: false,
                    why: String::new(),
                },
                "x".into(),
                "p".into(),
                now,
            ),
        );
        let mut seen = std::collections::HashSet::new();
        // "old" is due too: `serve` answers it `expired` instead of running it.
        assert_eq!(
            due(&state, "kir", "s", &mut seen, now),
            vec!["mine".to_string(), "old".to_string()]
        );
        assert!(expired(&state.retires["old"], now) && !expired(&state.retires["mine"], now));
        assert!(
            due(&state, "kir", "s", &mut seen, now).is_empty(),
            "not twice"
        );
        assert_eq!(
            due(&state, "kir", "other", &mut Default::default(), now),
            ["old"],
            "another session's host leaves a live one alone and only expires"
        );
    }
    use super::*;
    use crate::retire_state::Retire;

    fn sh(dir: &Path, args: &[&str]) {
        let ok = Command::new("git")
            .args(["-c", "user.email=t@t", "-c", "user.name=t"])
            .args(args)
            .current_dir(dir)
            .env_remove("GIT_DIR")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    }

    /// A checkout `co` on `main` with `a.txt`, a worktree `wt` on `feat`, and a hook `x.sh` that
    /// records its arguments and whether it inherited the lock fd, then removes the tree.
    struct Fx {
        _d: tempfile::TempDir,
        co: PathBuf,
        wt: PathBuf,
        patches: PathBuf,
    }
    fn fx() -> Fx {
        fx_hook("")
    }
    /// `fx` with `extra` shell run by the hook before it removes the tree.
    fn fx_hook(extra: &str) -> Fx {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        let (co, wt) = (root.join("co"), root.join("wt"));
        std::fs::create_dir(&co).unwrap();
        sh(&co, &["init", "-q", "-b", "main"]);
        std::fs::write(co.join("a.txt"), "a\n").unwrap();
        sh(&co, &["add", "a.txt"]);
        sh(&co, &["commit", "-qm", "init"]);
        // The initial commit is published; later commits remain unpushed unless a test pushes.
        sh(&co, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        sh(
            &co,
            &["worktree", "add", "-q", wt.to_str().unwrap(), "-b", "feat"],
        );
        let hook = co.join("x.sh");
        crate::write_script(
            &hook,
            &format!(
                "#!/bin/sh\necho \"$@\" >> {log}/hook-args\n[ -n \"${LOCK_FD_ENV}\" ] && [ -e \"/dev/fd/${LOCK_FD_ENV}\" ] && echo inherited >> {log}/hook-fd\n{extra}\ngit worktree remove --force \"$1\"\n",
                log = root.display(),
                extra = extra
            ),
        );
        let patches = root.join("patches");
        Fx {
            _d: d,
            co,
            wt,
            patches,
        }
    }
    impl Fx {
        fn plan(&self) -> Plan<'_> {
            Plan {
                checkout: &self.co,
                script: Some("x.sh"),
                base: "main",
                patches: &self.patches,
                decide_cmd: "agent-fleet retire dv-1",
                cache: &[],
                extra: &[],
                reviewer: false,
                transcripts: &[],
            }
        }
        fn wt(&self) -> &str {
            self.wt.to_str().unwrap()
        }
        fn read(&self, f: &str) -> String {
            std::fs::read_to_string(self.co.parent().unwrap().join(f)).unwrap_or_default()
        }
        fn dirty(&self) {
            std::fs::write(self.wt.join("a.txt"), "edited, nowhere else\n").unwrap();
            std::fs::write(self.wt.join("new.txt"), "untracked\n").unwrap();
        }
        /// The marker a spawn would have left — the tree's "the fleet made me" proof.
        fn mark(&self, agent: &str) {
            let gd = crate::scan::worktree_gitdir(self.wt()).unwrap();
            std::fs::write(gd.join(crate::scan::SPAWN_MARK), agent).unwrap();
        }
    }

    /// Exercise the production guard against an actual temporary hub and its own claim.
    pub(super) async fn guarded_fixture(
        plan: &Plan<'_>,
        wt: &str,
        decide: Option<Decide>,
        wait: Duration,
    ) -> Result<(Outcome, Clean)> {
        if !Path::new(wt).exists() {
            return Ok((Outcome::Gone, Clean::default()));
        }
        let tree = std::fs::canonicalize(wt)?;
        let path = tree.to_str().context("test worktree path is not UTF-8")?;
        let gitdir = crate::scan::worktree_gitdir(path).context("test worktree has no gitdir")?;
        let marker_path = gitdir.join(crate::scan::SPAWN_MARK);
        if !marker_path.exists() {
            std::fs::write(&marker_path, "agent:h/s/fixture")?;
        }
        let agent = crate::scan::marked_agent(path).context("test marker is invalid")?;
        let temporary = tempfile::tempdir()?;
        let hub_store = crate::store::Store::open(&temporary.path().join("hub.db"))?;
        let replica = crate::store::Store::open(&temporary.path().join("replica.db"))?;
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": crate::spawn::short(&agent), "agent": agent.as_str(), "host": "h", "session": "s",
            "repo": "o/r", "branch": "feat", "profile": "p", "brief": "x", "why": "fixture"
        }))?;
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Agent,
            id: "agent:h/s/lead".into(),
        };
        let requested = Envelope::new(
            actor,
            "p",
            crate::event::Known::SpawnRequested(Box::new(request)),
        )
        .into_event();
        let answered = Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            crate::event::Known::SpawnResult(crate::event::SpawnResult {
                detail: None,
                agent: agent.clone(),
                ok: true,
                pane: None,
                worktree: Some(path.to_string()),
                error: None,
            }),
        )
        .re(&requested.id)
        .into_event();
        for store in [&hub_store, &replica] {
            store.append(&requested)?;
            store.append(&answered)?;
        }
        let hub = crate::hub::Hub::new(hub_store)?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let hub_url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move {
            let _ = axum::serve(listener, crate::hub::router(hub, "t".into())).await;
        });
        let sessions = axum::Router::new().route(
            "/api/session",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"data":[], "cursor":{}}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let oc_url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move {
            let _ = axum::serve(listener, sessions).await;
        });
        let cfg = crate::host::Config {
            host: "h".into(),
            session: "s".into(),
            oc: crate::opencode::Oc::new(oc_url, "test", "s"),
            replica: temporary.path().join("replica.db"),
            data_dir: temporary.path().into(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = crate::host::Host::new(
            cfg,
            crate::client::Client::new(&hub_url, "t".into(), temporary.path().join("spool.jsonl")),
            replica,
        );
        let attempt = chrono::Utc::now();
        let live = match host
            .claim_tree(path, attempt, Some(&agent), &[], Duration::MAX)
            .await
        {
            Ok(live) => live,
            Err(_) if !tree.exists() => return Ok((Outcome::Gone, Clean::default())),
            Err(e) => bail!("test hub did not grant worktree claim: {e}"),
        };
        let lease = Lease {
            host: &host,
            tree: path,
            attempt,
            marker: Some(&agent),
            owner: "",
            request: None,
        };
        let recheck = || claim_recheck(&host, path, attempt, Some(&agent), "");
        let result = match guarded_claimed(plan, path, decide, wait, &recheck, &lease).await {
            Err(_) if !tree.exists() => Ok((Outcome::Gone, Clean::default())),
            result => result,
        };
        let removed = matches!(
            &result,
            Ok((Outcome::Retired | Outcome::Stashed(_) | Outcome::Gone, _))
        );
        host.end_retire(path, attempt, removed).await;
        drop(live);
        result
    }

    #[tokio::test]
    async fn a_handoff_chain_needs_fresh_creation_proof_before_retiring_the_tree() {
        // #507: the record that made the tree aged out, and the marker names that first agent.
        let f = fx();
        let id = "agent:h/s/t-4";
        f.mark("agent:h/s/t-1");
        let mut s = up_in(id, f.wt());
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "t-4", "agent": id, "host": "h", "session": "s", "repo": "o/r",
            "branch": "feat", "profile": "p", "brief": "x", "why": "t", "worktree": f.wt(),
            "replaces": "agent:h/s/t-3"
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "agent:h/s/me".into(),
            "p".into(),
            chrono::Utc::now(),
        )
        .with_answer_for_test(
            Some(crate::event::SpawnResult {
                detail: None,
                agent: id.into(),
                ok: true,
                pane: Some("ses_p1".into()),
                worktree: Some(f.wt().into()),
                error: None,
            }),
            None,
        );
        s.spawns.insert("e1".into(), sp);
        let u = unrecorded(&s, id, "h")
            .unwrap()
            .expect("the handoff proves it");
        assert_eq!(u.agent, id);
        // A handoff on to another agent that failed changes nothing; a pending one holds it.
        let mut next = s.spawns["e1"].clone();
        next.request.agent = "agent:h/s/t-5".into();
        next.since += chrono::Duration::seconds(1);
        next.result_mut_for_test().unwrap().ok = false;
        s.spawns.insert("e2".into(), next);
        assert!(unrecorded(&s, id, "h").unwrap().is_some());
        s.spawns.get_mut("e2").unwrap().set_result_for_test(None);
        assert!(unrecorded(&s, id, "h").unwrap().is_none());
        // One that succeeded took the tree with it: it is no longer this agent's.
        let ok = s.spawns["e1"].result().cloned();
        s.spawns.get_mut("e2").unwrap().set_result_for_test(ok);
        assert!(unrecorded(&s, id, "h").unwrap().is_none());
        s.spawns.remove("e2");
        // Without the handoff the marker's name still has to match.
        let mut plain = s.clone();
        plain.spawns.get_mut("e1").unwrap().request.replaces = None;
        assert!(unrecorded(&plain, id, "h").unwrap().is_none());
        // A handoff record naming another tree proves nothing about this one.
        let mut other = s.clone();
        let r = other
            .spawns
            .get_mut("e1")
            .unwrap()
            .result_mut_for_test()
            .unwrap();
        r.worktree = Some(f.co.to_string_lossy().into_owned());
        assert!(unrecorded(&other, id, "h").unwrap().is_none());
        // With no marker the record alone proves nothing, and in place hands on no tree.
        let gitdir = crate::scan::worktree_gitdir(f.wt()).unwrap();
        std::fs::remove_file(gitdir.join(crate::scan::SPAWN_MARK)).unwrap();
        assert!(unrecorded(&s, id, "h").unwrap().is_none());
        f.mark("agent:h/s/t-1");
        let mut here = s.clone();
        here.spawns.get_mut("e1").unwrap().request.in_place = true;
        assert!(unrecorded(&here, id, "h").unwrap().is_none());
        // A reviewer that borrowed the tree (#569) and went down hands nothing on.
        let mut rv = s.spawns["e1"].clone();
        rv.request.agent = "agent:h/s/s-rv1-01234567".into();
        rv.request.replaces = None;
        rv.request.why = format!("{id} READY o/r#1 at 01234567; profile p has review = \"sonnet\"");
        rv.by = "host:h".into();
        rv.since += chrono::Duration::seconds(5);
        rv.set_answered_for_test(Some(rv.since));
        assert!(crate::review::borrowed(&s, &rv));
        s.spawns.insert("rv".into(), rv);
        assert!(unrecorded(&s, id, "h").unwrap().is_none(), "not down yet");
        s.agents.insert_away(
            "agent:h/s/s-rv1-01234567".into(),
            chrono::Utc::now() + chrono::Duration::seconds(10),
        );
        // An older handoff record and a marker are not proof of a fresh creation.
        let mut first = s.spawns["e1"].clone();
        first.request.agent = "agent:h/s/t-1".into();
        first.request.replaces = None;
        first.since -= chrono::Duration::hours(1);
        first.set_answered_for_test(Some(first.since));
        s.spawns.insert("e0".into(), first);
        s.agents
            .insert_away("agent:h/s/t-1".into(), chrono::Utc::now());
        assert!(creation_proven(&s, "h", f.wt()).is_err());
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let done = retire_unrecorded(&f, &s, id, &sock).await;
        assert_eq!(done.outcome, RetireOutcome::Refused, "{}", done.text);
        assert!(calls.lock().unwrap().is_empty());
        assert!(f.wt.exists());
    }

    #[test]
    fn a_stale_retire_is_refused_but_a_fresh_one_runs() {
        let now = chrono::Utc::now();
        let id = "agent:h/s/a";
        let asked = |rule: Option<&str>, life: Option<&str>| {
            Retire::requested(
                crate::event::RetireRequested {
                    agent: id.into(),
                    host: "h".into(),
                    decide: None,
                    rule: rule.map(Into::into),
                    replace_lead: None,
                },
                "host:h".into(),
                "p".into(),
                now,
                life.map(Into::into),
            )
        };
        let mut s = up_in(id, "/");
        s.agents.get_mut(id).unwrap().life = "up-1".into();
        assert!(stale(&s, &asked(None, Some("up-1"))).is_none());
        assert!(stale(&s, &asked(None, Some("up-0"))).is_some());
        // It worked after it was asked, and is idle again: still the idle rule's new work.
        s.agents.get_mut(id).unwrap().worked = Some(now + chrono::Duration::seconds(1));
        assert!(
            stale(
                &s,
                &asked(Some(crate::idle::AUTO_RETIRE_RULE), Some("up-1"))
            )
            .is_some()
        );
        assert!(stale(&s, &asked(None, Some("up-1"))).is_none());
        s.agents.get_mut(id).unwrap().worked = None;
        // So is a task assigned after it was asked, with no tell.
        let mut t = s.clone();
        let assigned = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Agent,
                id: "agent:h/s/me".into(),
            },
            "p",
            crate::event::Known::TaskAssigned(crate::event::TaskAssigned {
                expect: None,
                agent: id.into(),
                lead: None,
            }),
        );
        let mut assigned = assigned.into_event();
        assigned.task = Some("task:p/1".into());
        assigned.ts = now + chrono::Duration::seconds(1);
        t.apply(&assigned);
        assert!(
            stale(
                &t,
                &asked(Some(crate::idle::AUTO_RETIRE_RULE), Some("up-1"))
            )
            .is_some()
        );
        // A tell from after the request voids only the idle rule's ask.
        s.told.insert(id.into(), now + chrono::Duration::seconds(1));
        assert!(stale(&s, &asked(None, Some("up-1"))).is_none());
        let idle = Some(crate::idle::AUTO_RETIRE_RULE);
        assert!(stale(&s, &asked(idle, Some("up-1"))).is_some());
    }

    fn spawned_in(f: &Fx, id: &str) -> (crate::state::State, crate::state::Spawn) {
        let s = up_in(id, f.wt());
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "t-1", "agent": id, "host": "h", "session": "s", "repo": "o/r",
            "branch": "feat", "profile": "p", "brief": "x", "why": "t"
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "agent:h/s/me".into(),
            "p".into(),
            chrono::Utc::now(),
        )
        .with_answer_for_test(
            Some(crate::event::SpawnResult {
                detail: None,
                agent: id.into(),
                ok: true,
                pane: Some("ses_p1".into()),
                worktree: Some(f.wt().into()),
                error: None,
            }),
            None,
        );
        let mut s = s;
        s.spawns.insert("e1".into(), sp.clone());
        (s, sp)
    }

    #[tokio::test]
    async fn an_unrecorded_agent_whose_tree_is_gone_has_its_pane_closed_first() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let mut s = up_in(id, f.wt());
        unstoppable(&mut s, id);
        let u = unrecorded(&s, id, "h").unwrap().unwrap();
        sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let path = PathArgs {
            state: &s,
            wt: &u.tree,
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        };
        let d = run_unrecorded_rechecked(&u, &path, Some(&sock), Some(&|| None), None).await;
        assert_eq!(d.outcome, RetireOutcome::Gone, "{}", d.text);
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        assert!(
            !d.text.contains("group 4000000"),
            "an unverified PID is not reported: {}",
            d.text
        );
        let marks = |pid| {
            (pid == 4_000_000).then_some(crate::scan::Marks {
                agent: Some(id.into()),
                pane: None,
            })
        };
        let notes = stop_detached_in(&s, "h", id, &marks).await;
        assert!(
            notes.iter().any(|n| n.contains("group 4000000")
                && n.contains("automatic process stopping is disabled")),
            "{notes:?}"
        );
    }

    /// A detached job no process has: its mark cannot be read, so it is reported, not signalled.
    fn unstoppable(s: &mut crate::state::State, agent: &str) {
        s.detached.insert(
            "h:4000000".into(),
            crate::state::Detached {
                host: "h".into(),
                pid: 4_000_000,
                agent: agent.into(),
                cmd: None,
                started: Default::default(),
                since: chrono::Utc::now(),
            },
        );
    }

    #[tokio::test]
    async fn a_gone_tree_whose_pane_will_not_close_is_refused() {
        let f = fx();
        let (s, sp) = spawned_in(&f, "agent:h/s/t-1");
        sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
        let reply = r#"{"id":"fleet","error":{"message":"no"}}"#;
        let (sock, calls) = oc_replying(f.co.parent().unwrap(), reply);
        let d = run_here(&here_with(&f, &s, &sp, sock, &|| None)).await;
        assert_eq!(d.outcome, RetireOutcome::Refused, "{}", d.text);
        assert_eq!(
            *calls.lock().unwrap(),
            ["archive"],
            "refusal must come from the V2 archive"
        );
    }

    #[tokio::test]
    async fn a_gone_answer_says_which_processes_it_could_not_stop() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let (mut s, sp) = spawned_in(&f, id);
        unstoppable(&mut s, id);
        sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
        let (sock, _) = oc_fake(f.co.parent().unwrap());
        let d = run_here(&here_with(&f, &s, &sp, sock, &|| None)).await;
        assert_eq!(d.outcome, RetireOutcome::Gone, "{}", d.text);
        assert!(
            !d.text.contains("group 4000000"),
            "an unverified PID is not reported: {}",
            d.text
        );
        let marks = |pid| {
            (pid == 4_000_000).then_some(crate::scan::Marks {
                agent: Some(id.into()),
                pane: None,
            })
        };
        let notes = stop_detached_in(&s, "h", id, &marks).await;
        assert!(
            notes.iter().any(|n| n.contains("group 4000000")
                && n.contains("automatic process stopping is disabled")),
            "{notes:?}"
        );
    }

    const FLEET_TOML: &str = r#"
server = "s"
brief = "b.md"
base = "main"
[profiles.p]
kind = "opencode"
agent = "build"
prefix = "t-"
[[rules]]
profile = "p"
"#;

    fn configure(f: &Fx) {
        std::fs::create_dir_all(f.co.join(".agent-fleet")).unwrap();
        std::fs::write(f.co.join(".agent-fleet/fleet.toml"), FLEET_TOML).unwrap();
        let url = "https://github.com/o/r.git";
        sh(&f.co, &["remote", "add", "origin", url]);
    }

    #[tokio::test]
    async fn keep_answers_kept_and_touches_no_pane() {
        for in_place in [true, false] {
            let f = fx();
            let id = "agent:h/s/t-1";
            let (s, mut sp) = spawned_in(&f, id);
            sp.request.in_place = in_place;
            let (sock, calls) = oc_fake(f.co.parent().unwrap());
            let mut here = here_with(&f, &s, &sp, sock, &|| None);
            here.decide = Some(Decide::Keep);
            let d = run_here(&here).await;
            assert_eq!(d.outcome, RetireOutcome::Kept, "{}", d.text);
            assert!(calls.lock().unwrap().is_empty() && f.wt.exists());
        }
    }

    /// A host over `f`'s checkout whose hub is unreachable: its writes spool and reach its own
    /// replica, so the view shows what `serve` answered.
    fn serving_host(f: &Fx, sock: crate::opencode::Oc) -> (crate::host::Host, crate::store::Store) {
        serving_host_of(f, sock, "http://127.0.0.1:1".into())
    }

    fn serving_host_of(
        f: &Fx,
        sock: crate::opencode::Oc,
        hub: String,
    ) -> (crate::host::Host, crate::store::Store) {
        let dir = f.co.parent().unwrap();
        let cfg = crate::host::Config {
            host: "h".into(),
            session: "s".into(),
            oc: sock,
            replica: dir.join("replica.db"),
            data_dir: dir.to_path_buf(),
            repos: Vec::new(),
            checkouts: [("o/r".to_string(), f.co.clone())].into_iter().collect(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = crate::host::Host::new(
            cfg,
            crate::client::Client::new(&hub, "t".into(), dir.join("spool.jsonl")),
            crate::store::Store::open(&dir.join("replica.db")).unwrap(),
        );
        let store = crate::store::Store::open(&dir.join("replica.db")).unwrap();
        (host, store)
    }

    /// Appends `body` as written `age_min` ago; returns the event id.
    fn wrote(store: &crate::store::Store, body: crate::event::Known, age_min: i64) -> String {
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Agent,
            id: "agent:h/s/me".into(),
        };
        let mut e = Envelope::new(actor, "p", body).into_event();
        e.ts = chrono::Utc::now() - chrono::Duration::minutes(age_min);
        store.append(&e).unwrap();
        e.id
    }

    fn asked(decide: Option<&str>) -> crate::event::Known {
        crate::event::Known::RetireRequested(crate::event::RetireRequested {
            agent: "agent:h/s/t-1".into(),
            host: "h".into(),
            decide: decide.map(Into::into),
            rule: None,
            replace_lead: None,
        })
    }

    /// The spawn's two events, so the host knows the agent, its session and its tree.
    fn wrote_spawn(store: &crate::store::Store, sp: &crate::state::Spawn) -> String {
        let re = wrote(
            store,
            crate::event::Known::SpawnRequested(Box::new(sp.request.clone())),
            90,
        );
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Host,
            id: "host:h".into(),
        };
        let result = crate::event::Known::SpawnResult(sp.result().cloned().unwrap());
        let mut e = Envelope::new(actor, "p", result).re(&re).into_event();
        e.ts = chrono::Utc::now() - chrono::Duration::minutes(89);
        store.append(&e).unwrap();
        re
    }

    fn wrote_current_agent(store: &crate::store::Store, agent: &str, cwd: &str) {
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Host,
            id: "host:h".into(),
        };
        let up = Envelope::new(
            actor.clone(),
            "p",
            crate::event::Known::AgentUp(crate::event::AgentUp {
                agent: agent.into(),
                host: "h".into(),
                kind: None,
                state: crate::event::AgentState::Idle,
                pane: Some("ses_p1".into()),
            }),
        )
        .into_event();
        let generation = up.id.clone();
        store.append(&up).unwrap();
        let usage = Envelope::new(
            actor,
            "p",
            crate::event::Known::AgentUsage(crate::event::AgentUsage {
                agent: agent.into(),
                session: Some(generation),
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some(cwd.into()),
            }),
        )
        .into_event();
        store.append(&usage).unwrap();
    }

    /// Seed a real hub with the replica's facts before allowing it to grant claims.
    async fn confirm_hub(f: &Fx, host: &mut crate::host::Host, replica: &crate::store::Store) {
        let dir = f.co.parent().unwrap();
        let store = crate::store::Store::open(&dir.join("retire-test-hub.db")).unwrap();
        for event in replica.all().unwrap() {
            store.append(&event).unwrap();
        }
        let hub = crate::hub::Hub::new(store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap();
        });
        host.client = crate::client::Client::new(&url, "t".into(), dir.join("hub-spool.jsonl"));
    }

    /// A stateful V2 session whose immutable spawn ID is the actual hub request.
    async fn recorded_oc(f: &Fx, spawn: &str) -> (crate::opencode::Oc, Calls) {
        use axum::{Json, Router, extract::State, routing::get};
        use serde_json::{Value, json};
        #[derive(Clone)]
        struct Session {
            calls: Calls,
            spawn: String,
            directory: String,
            archived: std::sync::Arc<std::sync::Mutex<bool>>,
        }
        fn row(s: &Session) -> Value {
            json!({"id":"ses_p1","title":"t-1","agent":"build",
                "location":{"directory":&s.directory},
                "metadata":{"fleet":{"instance":"test","host":"h","server":"s",
                    "name":"t-1","agent":"agent:h/s/t-1","spawn":&s.spawn,"run":null,
                    "level":null,"lead":null,"role":null}},
                "time":{"archived":if *s.archived.lock().unwrap() { Some(1) } else { None }}})
        }
        async fn list(State(s): State<Session>) -> Json<Value> {
            Json(json!({"data":[row(&s)],"cursor":{}}))
        }
        async fn get_session(State(s): State<Session>) -> Json<Value> {
            Json(json!({"data":row(&s)}))
        }
        async fn archive(State(s): State<Session>) -> Json<Value> {
            s.calls.lock().unwrap().push("archive".into());
            *s.archived.lock().unwrap() = true;
            Json(json!({"data":row(&s)}))
        }
        async fn empty() -> Json<Value> {
            Json(json!({"data":[]}))
        }
        async fn active() -> Json<Value> {
            Json(json!({"data":{}}))
        }
        let calls = Calls::default();
        let state = Session {
            calls: calls.clone(),
            spawn: spawn.into(),
            directory: f.wt().into(),
            archived: Default::default(),
        };
        let app = Router::new()
            .route("/api/session", get(list))
            .route("/api/session/active", get(active))
            .route("/api/session/{id}", get(get_session).patch(archive))
            .route("/api/session/{id}/permission", get(empty))
            .route("/api/session/{id}/form", get(empty))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (crate::opencode::Oc::new(base, "test", "s"), calls)
    }

    #[tokio::test]
    async fn serve_answers_expired_respawned_and_keep_without_touching_the_pane() {
        for (age, decide, respawn, want) in [
            (60, None, false, RetireOutcome::Expired),
            (1, None, true, RetireOutcome::Refused),
            (1, Some("keep"), false, RetireOutcome::Kept),
        ] {
            let f = fx();
            let (sock, calls) = oc_fake(f.co.parent().unwrap());
            let (host, store) = serving_host(&f, sock);
            let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
            wrote_spawn(&store, &sp);
            let id = wrote(&store, asked(decide), age);
            if respawn {
                let again = crate::event::Known::SpawnRequested(Box::new(sp.request.clone()));
                wrote(&store, again, 0);
            }
            serve(&host, &mut Served::load(f.co.parent().unwrap())).await;
            let view = host.view().unwrap();
            let closed = view.state.retires[&id].closed();
            assert_eq!(closed.map(|c| c.0), Some(want), "{closed:?}");
            assert!(calls.lock().unwrap().is_empty() && f.wt.exists());
        }
    }

    /// Another host that reported just now: the one a removal asks to sweep its trees.
    fn wrote_peer(store: &crate::store::Store) {
        let health = serde_json::from_value(serde_json::json!({
            "host": "h2", "disk_free": 1, "disk_total": 1, "agents": 0
        }))
        .unwrap();
        wrote(store, crate::event::Known::HostHealth(Box::new(health)), 0);
    }

    #[tokio::test]
    async fn serve_asks_other_hosts_for_trees_only_after_a_removal() {
        for (decide, asked_of) in [(None, vec!["h2"]), (Some("keep"), Vec::new())] {
            let f = fx();
            configure(&f);
            f.mark("agent:h/s/t-1");
            let (sock, _) = oc_fake(f.co.parent().unwrap());
            let (mut host, store) = serving_host(&f, sock);
            let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
            wrote_spawn(&store, &sp);
            wrote_peer(&store);
            wrote(&store, asked(decide), 1);
            confirm_hub(&f, &mut host, &store).await;
            serve(&host, &mut Served::load(f.co.parent().unwrap())).await;
            let state = host.client.state().await.unwrap();
            let hosts: Vec<_> = state.sweeps.values().map(|s| &s.request.host).collect();
            assert_eq!(hosts, asked_of, "{decide:?}");
            assert_eq!(
                f.wt.exists(),
                decide.is_some(),
                "keep leaves the tree; retirement removes it"
            );
        }
    }

    async fn hub_refusing_once() -> String {
        hub_refusing(1).await
    }

    /// A hub that refuses the first `n` writes and accepts every later one.
    async fn hub_refusing(mut n: u32) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let status = if n > 0 { "400 Bad Request" } else { "200 OK" };
                n = n.saturating_sub(1);
                let mut req = Vec::new();
                let mut buf = [0; 4096];
                // A retire answer fits one request: read until its JSON body closes.
                while !req.ends_with(b"}") {
                    match c.read(&mut buf).await {
                        Ok(n) if n > 0 => req.extend_from_slice(&buf[..n]),
                        _ => break,
                    }
                }
                let body = r#"{"error":"no"}"#;
                let res = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = c.write_all(res.as_bytes()).await;
            }
        });
        url
    }

    #[tokio::test]
    async fn an_answer_the_hub_refused_survives_a_host_restart_without_running_again() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, calls) = oc_fake(&data);
        let (mut host, store) = serving_host(&f, sock);
        wrote_current_agent(&store, "agent:h/s/t-1", f.wt());
        let id = wrote(&store, asked(None), 1);
        confirm_hub(&f, &mut host, &store).await;
        let authority = host.client.state().await.unwrap();
        let current = authority.agents.get("agent:h/s/t-1").unwrap();
        let recheck = || session_changed(Some(current), &authority, "agent:h/s/t-1");
        archive_session(
            &host.cfg.oc,
            "ses_p1",
            "agent:h/s/t-1",
            None,
            Some(f.wt()),
            (current, &recheck),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        let refusing = hub_refusing_once().await;
        host.client =
            crate::client::Client::new(&refusing, "t".into(), data.join("refusing-spool.jsonl"));
        let answer = host
            .presence(crate::event::Known::RetireResult(RetireResult::new(
                "agent:h/s/t-1".into(),
                RetireOutcome::Retired,
                "session archived; tree retained".into(),
            )))
            .re(&id);
        let answer_id = answer.id.clone();
        Served::load(&data)
            .deliver(&host, id.clone(), vec![answer])
            .await;
        assert!(host.view().unwrap().state.retires[&id].open());
        let journal = data.join(SPOOL_DIR).join(format!("{id}.json"));
        let journaled: SpoolEntry =
            serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
        let SpoolEntry::Answer { send, .. } = journaled else {
            panic!("the completed answer is journaled before its publish is tried");
        };
        // Reconstruct the host as well as the delivery worker; only disk state survives.
        confirm_hub(&f, &mut host, &store).await;
        let host =
            crate::host::Host::new(host.cfg, host.client, host.replica.into_inner().unwrap());
        serve(&host, &mut Served::load(&data)).await;
        let closed = host.client.state().await.unwrap().retires[&id]
            .closed()
            .map(|c| c.0);
        assert_eq!(closed, Some(RetireOutcome::Retired));
        let results: Vec<_> = host
            .client
            .all_events()
            .await
            .unwrap()
            .into_iter()
            .filter(|e| {
                matches!(
                    e.body,
                    crate::event::Body::Known(crate::event::Known::RetireResult(_))
                )
            })
            .map(|e| e.id)
            .collect();
        let answer = &send.last().unwrap().id;
        assert_eq!(answer, &answer_id);
        assert_eq!(
            results,
            std::slice::from_ref(answer),
            "the same answer, not a second run's"
        );
        assert_eq!(
            *calls.lock().unwrap(),
            ["archive"],
            "replay must not repeat the archive"
        );
        assert!(f.wt.exists(), "replay must not remove the tree");
        assert!(!journal.exists());
    }

    #[tokio::test]
    async fn a_restart_with_the_hub_still_down_keeps_the_journaled_answer() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, calls) = oc_fake(&data);
        let (host, store) = serving_host_of(&f, sock, hub_refusing(100).await);
        let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
        wrote_spawn(&store, &sp);
        let id = wrote(&store, asked(None), 1);
        sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
        let journal = data.join(SPOOL_DIR).join(format!("{id}.json"));
        serve(&host, &mut Served::load(&data)).await;
        let first = std::fs::read(&journal).unwrap();
        serve(&host, &mut Served::load(&data)).await;
        assert_eq!(std::fs::read(&journal).unwrap(), first, "ran again");
        assert!(calls.lock().unwrap().len() <= 1);
    }

    #[tokio::test]
    async fn a_running_journal_is_retaken_after_a_crash_before_the_answer() {
        let f = fx();
        configure(&f);
        f.mark("agent:h/s/t-1");
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, _) = oc_fake(&data);
        let (mut host, store) = serving_host(&f, sock);
        let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
        let spawn = wrote_spawn(&store, &sp);
        let (oc, calls) = recorded_oc(&f, &spawn).await;
        host.cfg.oc = oc;
        wrote_current_agent(&store, "agent:h/s/t-1", f.wt());
        let id = wrote(&store, asked(None), 1);
        write_spool(&data, &id, &SpoolEntry::Running { tree: None }).unwrap();
        confirm_hub(&f, &mut host, &store).await;
        serve(&host, &mut Served::load(&data)).await;
        let view = host.view().unwrap();
        let closed = view.state.retires[&id].closed().map(|c| c.0);
        assert_eq!(
            closed,
            Some(RetireOutcome::Retired),
            "{:?}",
            view.state.retires[&id]
        );
        assert_eq!(
            *calls.lock().unwrap(),
            ["archive"],
            "recovery archives the proven current session once"
        );
        assert!(
            !f.wt.exists(),
            "a recovered attempt removes only its proven tree"
        );
        assert_eq!(
            host.client.state().await.unwrap().retires[&id]
                .closed()
                .unwrap()
                .0,
            RetireOutcome::Retired
        );
        let answers = host
            .client
            .all_events()
            .await
            .unwrap()
            .into_iter()
            .filter(|e| {
                e.re.as_deref() == Some(id.as_str())
                    && matches!(
                        e.body,
                        crate::event::Body::Known(crate::event::Known::RetireResult(_))
                    )
            })
            .count();
        assert_eq!(
            answers, 1,
            "the recovered request receives exactly one hub-confirmed answer"
        );
        assert!(
            !spool_file(&data, &id).exists(),
            "the completed journal is cleared"
        );
    }

    #[tokio::test]
    async fn an_unrecorded_retire_interrupted_after_its_pane_closed_is_still_answered() {
        for (removed, want) in [(true, RetireOutcome::Gone), (false, RetireOutcome::Refused)] {
            let f = fx();
            let data = f.co.parent().unwrap().to_path_buf();
            let (sock, _) = oc_fake(&data);
            let (host, store) = serving_host(&f, sock);
            let id = wrote(&store, asked(None), 1);
            let tree = Some(f.wt().to_string());
            write_spool(&data, &id, &SpoolEntry::Running { tree }).unwrap();
            if removed {
                sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
            }
            serve(&host, &mut Served::load(&data)).await;
            let view = host.view().unwrap();
            let closed = view.state.retires[&id].closed().unwrap();
            assert_eq!(closed.0, want);
            assert!(closed.1.contains(f.wt()), "{}", closed.1);
        }
    }

    #[tokio::test]
    async fn an_expired_interrupted_retire_names_the_worktree_command() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, _) = oc_fake(&data);
        let (host, store) = serving_host(&f, sock);
        let id = wrote(&store, asked(None), 20);
        let tree = Some(f.wt().to_string());
        write_spool(&data, &id, &SpoolEntry::Running { tree }).unwrap();
        serve(&host, &mut Served::load(&data)).await;
        let view = host.view().unwrap();
        let closed = view.state.retires[&id].closed().unwrap();
        assert_eq!(closed.0, RetireOutcome::Expired);
        let want = format!("agent-fleet retire --worktree {}", f.wt());
        assert!(closed.1.contains(&want), "{}", closed.1);
    }

    #[tokio::test]
    async fn the_spool_drops_what_is_too_old_to_matter() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, _) = oc_fake(&data);
        let (host, _) = serving_host_of(&f, sock, hub_refusing(100).await);
        let old = chrono::Utc::now() - SPOOL_MAX_AGE - chrono::Duration::hours(1);
        let running = |id: &str| write_spool(&data, id, &SpoolEntry::Running { tree: None });
        running("stale").unwrap();
        running("fresh").unwrap();
        std::fs::File::options()
            .write(true)
            .open(spool_file(&data, "stale"))
            .unwrap()
            .set_modified(old.into())
            .unwrap();
        let mut follow = host.presence(crate::event::Known::TreesRequested(
            crate::event::TreesRequested {
                agent: "agent:h/s/t-1".into(),
                host: "h2".into(),
                repo: "o/r".into(),
            },
        ));
        follow.ts = old;
        let entry = SpoolEntry::Answer {
            id: "refused".into(),
            send: vec![follow],
        };
        write_spool(&data, "refused", &entry).unwrap();
        serve(&host, &mut Served::load(&data)).await;
        assert!(!spool_file(&data, "stale").exists());
        assert!(spool_file(&data, "fresh").exists());
        assert!(!spool_file(&data, "refused").exists());
    }

    #[tokio::test]
    async fn a_restart_sends_the_journaled_follow_ups_too() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, _) = oc_fake(&data);
        let (host, store) = serving_host(&f, sock);
        let id = wrote(&store, asked(None), 1);
        let sweep = host.presence(crate::event::Known::TreesRequested(
            crate::event::TreesRequested {
                agent: "agent:h/s/t-1".into(),
                host: "h2".into(),
                repo: "o/r".into(),
            },
        ));
        let answer = RetireResult::new("agent:h/s/t-1".into(), RetireOutcome::Gone, "gone".into());
        let answer = host
            .presence(crate::event::Known::RetireResult(answer))
            .re(&id);
        let entry = SpoolEntry::Answer {
            id: id.clone(),
            send: vec![sweep, answer],
        };
        write_spool(&data, &id, &entry).unwrap();
        serve(&host, &mut Served::load(&data)).await;
        let view = host.view().unwrap();
        assert_eq!(view.state.sweeps.len(), 1);
        assert_eq!(
            view.state.retires[&id].closed().unwrap().0,
            RetireOutcome::Gone
        );
        assert!(!spool_file(&data, &id).exists());
    }

    #[tokio::test]
    async fn a_host_that_cannot_journal_refuses_the_retire_and_runs_nothing() {
        let f = fx();
        let data = f.co.parent().unwrap().to_path_buf();
        std::fs::write(data.join(SPOOL_DIR), "not a directory").unwrap();
        let (sock, calls) = oc_fake(&data);
        let (host, store) = serving_host(&f, sock);
        let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
        wrote_spawn(&store, &sp);
        let id = wrote(&store, asked(None), 1);
        serve(&host, &mut Served::load(&data)).await;
        let view = host.view().unwrap();
        let closed = view.state.retires[&id].closed().unwrap();
        assert_eq!(closed.0, RetireOutcome::Refused);
        assert!(closed.1.contains("cannot journal"), "{}", closed.1);
        assert!(calls.lock().unwrap().is_empty());
        assert!(f.wt.exists());
    }

    #[test]
    fn a_local_recorded_retire_is_a_host_request_not_a_local_run() {
        let f = fx();
        let (s, _) = spawned_in(&f, "agent:h/s/t-1");
        let (project, req) = request(&s, "t-1", "h", None, None, "fallback").unwrap();
        assert_eq!(project, "p");
        assert_eq!(req.agent, "agent:h/s/t-1");
        assert_eq!(req.host, "h");
    }

    #[test]
    fn an_unrecorded_local_retire_is_a_host_request_too() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let s = up_in(id, f.wt());
        let (project, req) = request(&s, "t-1", "h", None, None, "fallback").unwrap();
        assert_eq!(project, "fallback");
        assert_eq!(req.agent, id);
        assert_eq!(req.host, "h");
    }

    #[test]
    fn an_unrecorded_agent_in_this_session_is_due_now() {
        let now = chrono::Utc::now();
        let mut s = crate::state::State::default();
        let r = Retire::requested(
            crate::event::RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "agent:h/s/me".into(),
            "p".into(),
            now,
            None,
        );
        s.retires.insert("r".into(), r);
        assert_eq!(due(&s, "h", "s", &mut Default::default(), now), ["r"]);
        assert!(due(&s, "h", "other", &mut Default::default(), now).is_empty());
    }

    #[tokio::test]
    async fn serve_runs_an_unrecorded_retire_and_answers_it() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let data = f.co.parent().unwrap().to_path_buf();
        let (sock, calls) = oc_fake(&data);
        let (mut host, store) = serving_host(&f, sock);
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Host,
            id: "host:h".into(),
        };
        let up = Envelope::new(
            actor.clone(),
            "s",
            crate::event::Known::AgentUp(crate::event::AgentUp {
                agent: id.into(),
                host: "h".into(),
                kind: None,
                state: crate::event::AgentState::Idle,
                pane: Some("ses_p1".into()),
            }),
        )
        .into_event();
        store.append(&up).unwrap();
        let usage = Envelope::new(
            actor,
            "s",
            crate::event::Known::AgentUsage(crate::event::AgentUsage {
                agent: id.into(),
                session: None,
                rss_kb: None,
                cpu_pct: None,
                procs: None,
                cwd: Some(f.wt().into()),
            }),
        )
        .into_event();
        store.append(&usage).unwrap();
        wrote_peer(&store);
        let rid = wrote(&store, asked(None), 1);
        confirm_hub(&f, &mut host, &store).await;
        serve(&host, &mut Served::load(&data)).await;
        assert!(
            host.view().unwrap().state.sweeps.is_empty(),
            "no repo to sweep"
        );
        let view = host.view().unwrap();
        let closed = view.state.retires[&rid].closed().map(|c| c.0);
        assert_eq!(closed, Some(RetireOutcome::Retired));
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        assert!(f.wt.exists(), "unrecorded ownership permits archiving only");
        assert_eq!(
            host.client.state().await.unwrap().retires[&rid]
                .closed()
                .unwrap()
                .0,
            RetireOutcome::Retired
        );
    }

    #[tokio::test]
    async fn serve_rechecks_the_request_after_the_lock_wait() {
        let f = fx();
        configure(&f);
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let (host, store) = serving_host(&f, sock);
        let (_, sp) = spawned_in(&f, "agent:h/s/t-1");
        wrote_spawn(&store, &sp);
        let id = wrote(&store, asked(None), 1);
        let held = locks(&f.co, &f.wt, WAIT).await.unwrap();
        let mut served = Served::load(f.co.parent().unwrap());
        tokio::join!(serve(&host, &mut served), async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let again = crate::event::Known::SpawnRequested(Box::new(sp.request.clone()));
            wrote(&store, again, 0);
            drop(held);
        });
        let view = host.view().unwrap();
        let closed = view.state.retires[&id].closed();
        assert_eq!(
            closed.map(|c| c.0),
            Some(RetireOutcome::Refused),
            "{closed:?}"
        );
        assert!(calls.lock().unwrap().is_empty() && f.wt.exists());
    }

    #[test]
    fn a_spawn_since_the_ask_spares_the_agent_unless_it_failed() {
        for (ok, removed) in [(None, false), (Some(true), false), (Some(false), true)] {
            let f = fx();
            let id = "agent:h/s/t-1";
            let (mut s, mut sp) = spawned_in(&f, id);
            let now = chrono::Utc::now();
            // The agent's own spawn is older than the request; the one under test is newer.
            s.spawns.get_mut("e1").unwrap().since = now - chrono::Duration::hours(1);
            let r = Retire::requested(
                crate::event::RetireRequested {
                    agent: id.into(),
                    host: "h".into(),
                    decide: None,
                    rule: None,
                    replace_lead: None,
                },
                "host:h".into(),
                "p".into(),
                now - chrono::Duration::minutes(5),
                None,
            );
            sp.since = now;
            match ok {
                Some(ok) => sp.result_mut_for_test().unwrap().ok = ok,
                None => sp.set_result_for_test(None),
            }
            s.spawns.insert("e2".into(), sp);
            s.retires.insert("r".into(), r);
            let actor = crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            };
            let answer = RetireResult::new(id.into(), RetireOutcome::Retired, String::new());
            let e = Envelope::new(actor, "p", crate::event::Known::RetireResult(answer)).re("r");
            s.apply(&e.into_event());
            assert_eq!(s.retires["r"].removed(), removed, "{ok:?}");
        }
    }

    #[test]
    fn a_re_up_in_the_same_pane_keeps_the_agents_life() {
        let mut s = crate::state::State::default();
        let up = || {
            let actor = crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            };
            let body = crate::event::Known::AgentUp(crate::event::AgentUp {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                kind: None,
                state: crate::event::AgentState::Idle,
                pane: Some("ses_p1".into()),
            });
            Envelope::new(actor, "p", body).into_event()
        };
        let first = up();
        s.apply(&first);
        s.apply(&up());
        assert_eq!(s.agents["agent:h/s/a"].life, first.id);
    }

    #[tokio::test]
    async fn a_missing_tree_with_the_agent_up_closes_the_pane_before_saying_gone() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let (s, sp) = spawned_in(&f, id);
        sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let d = run_here(&Here {
            state: &s,
            sp: &sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: None,
            data_dir: f.co.parent().unwrap(),
            oc: Some(sock),
            recheck: Some(&|| None),
            lease: None,
        })
        .await;
        assert_eq!(d.outcome, RetireOutcome::Gone, "{}", d.text);
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[test]
    fn a_request_whose_spawn_record_is_gone_still_comes_due_to_expire() {
        let now = chrono::Utc::now();
        let mut s = crate::state::State::default();
        let r = Retire::requested(
            crate::event::RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "host:h".into(),
            "p".into(),
            now - chrono::Duration::hours(1),
            None,
        );
        s.retires.insert("r".into(), r);
        let mut seen = Default::default();
        assert_eq!(due(&s, "h", "s", &mut seen, now), ["r"]);
    }

    #[test]
    fn a_request_answered_elsewhere_voids_the_run_and_others_wait_to_expire_it() {
        let now = chrono::Utc::now();
        let mut s = crate::state::State::default();
        let r = Retire::requested(
            crate::event::RetireRequested {
                agent: "agent:h/s/a".into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "host:h".into(),
            "p".into(),
            now - chrono::Duration::minutes(20),
            None,
        );
        // No spawn record: this session may not be the one running it, which may still be.
        s.retires.insert("r".into(), r.clone());
        assert!(due(&s, "h", "other", &mut Default::default(), now).is_empty());
        assert!(void(&s, "r").is_none());
        s.retires
            .insert("r".into(), r.answered(RetireOutcome::Expired));
        assert!(void(&s, "r").is_some());
        assert!(void(&s, "pruned").is_some());
    }

    #[tokio::test]
    async fn work_that_arrives_during_the_lock_wait_stops_the_retire() {
        let f = fx();
        let id = "agent:h/s/t-1";
        configure(&f);
        f.mark(id);
        let (_, sp) = spawned_in(&f, id);
        let (sock, _) = oc_fake(f.co.parent().unwrap());
        let (mut host, store) = serving_host(&f, sock);
        let spawn = wrote_spawn(&store, &sp);
        let (sock, calls) = recorded_oc(&f, &spawn).await;
        host.cfg.oc = sock.clone();
        wrote_current_agent(&store, id, f.wt());
        confirm_hub(&f, &mut host, &store).await;
        let attempt = chrono::Utc::now();
        let live = host
            .claim_tree(f.wt(), attempt, Some(id), &[id.into()], Duration::MAX)
            .await
            .unwrap();
        let view = host.view().unwrap();
        let sp = view
            .state
            .spawns
            .values()
            .find(|s| s.request.agent == id)
            .unwrap();
        let lease = Lease {
            host: &host,
            tree: f.wt(),
            attempt,
            marker: Some(id),
            owner: id,
            request: None,
        };
        let recheck = || Some("it has new work".to_string());
        let d = run_here(&Here {
            state: &view.state,
            sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: Some(f.co.clone()),
            data_dir: f.co.parent().unwrap(),
            oc: Some(sock),
            recheck: Some(&recheck),
            lease: Some(&lease),
        })
        .await;
        assert_eq!(d.text, "not retired: it has new work");
        assert!(f.wt.exists());
        assert!(calls.lock().unwrap().is_empty());
        host.end_retire(f.wt(), attempt, false).await;
        drop(live);
    }

    fn here_with<'a>(
        f: &'a Fx,
        s: &'a crate::state::State,
        sp: &'a crate::state::Spawn,
        sock: crate::opencode::Oc,
        recheck: Recheck<'a>,
    ) -> Here<'a> {
        Here {
            state: s,
            sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: Some(f.co.clone()),
            data_dir: f.co.parent().unwrap(),
            oc: Some(sock),
            recheck: Some(recheck),
            lease: None,
        }
    }

    #[tokio::test]
    async fn a_tree_that_goes_during_the_lock_wait_is_not_archived_on_stale_proof() {
        let f = fx();
        let id = "agent:h/s/t-1";
        configure(&f);
        f.mark(id);
        let (_, sp) = spawned_in(&f, id);
        let (sock, _) = oc_fake(f.co.parent().unwrap());
        let (mut host, store) = serving_host(&f, sock);
        let spawn = wrote_spawn(&store, &sp);
        let (sock, calls) = recorded_oc(&f, &spawn).await;
        host.cfg.oc = sock.clone();
        wrote_current_agent(&store, id, f.wt());
        confirm_hub(&f, &mut host, &store).await;
        let attempt = chrono::Utc::now();
        let live = host
            .claim_tree(f.wt(), attempt, Some(id), &[id.into()], Duration::MAX)
            .await
            .unwrap();
        let view = host.view().unwrap();
        let sp = view
            .state
            .spawns
            .values()
            .find(|s| s.request.agent == id)
            .unwrap();
        let lease = Lease {
            host: &host,
            tree: f.wt(),
            attempt,
            marker: Some(id),
            owner: id,
            request: None,
        };
        let held = locks(&f.co, &f.wt, WAIT).await.unwrap();
        let expected = view.state.agents.get(id).unwrap().clone();
        let authority = host.client.state().await.unwrap();
        assert!(session_changed(Some(&expected), &authority, id).is_none());
        let recheck = || match host.view() {
            Ok(current) => session_changed(Some(&expected), &current.state, id),
            Err(e) => Some(format!("cannot recheck agent generation: {e:#}")),
        };
        let here = Here {
            state: &view.state,
            sp,
            host: "h",
            decide: None,
            replace_lead: None,
            machine: None,
            cwd_checkout: Some(f.co.clone()),
            data_dir: f.co.parent().unwrap(),
            oc: Some(sock),
            recheck: Some(&recheck),
            lease: Some(&lease),
        };
        let started = tokio::sync::Notify::new();
        let (d, ()) = tokio::join!(
            async {
                started.notify_one();
                run_here(&here).await
            },
            async {
                started.notified().await;
                sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
                drop(held);
            }
        );
        assert_eq!(d.outcome, RetireOutcome::Refused, "{}", d.text);
        assert!(
            d.text.contains("cannot canonicalize worktree"),
            "{}",
            d.text
        );
        assert!(!f.wt.exists());
        assert!(
            calls.lock().unwrap().is_empty(),
            "stale ownership must not archive a session"
        );
        let retried = run_here(&here).await;
        assert_eq!(retried.outcome, RetireOutcome::Gone, "{}", retried.text);
        assert_eq!(
            *calls.lock().unwrap(),
            ["archive"],
            "a fresh proof archives the current session once"
        );
        host.end_retire(f.wt(), attempt, false).await;
        drop(live);
    }

    #[tokio::test]
    async fn new_work_stops_the_pane_close_of_an_in_place_or_treeless_retire() {
        for in_place in [true, false] {
            let f = fx();
            let id = "agent:h/s/t-1";
            let (mut s, mut sp) = spawned_in(&f, id);
            sp.request.in_place = in_place;
            s.spawns.insert("e1".into(), sp.clone());
            if !in_place {
                sh(&f.co, &["worktree", "remove", "--force", f.wt()]);
            }
            let (sock, calls) = oc_fake(f.co.parent().unwrap());
            let recheck = || Some("it has new work".to_string());
            let d = run_here(&here_with(&f, &s, &sp, sock, &recheck)).await;
            assert_eq!(d.text, "not retired: it has new work", "{in_place}");
            assert!(calls.lock().unwrap().is_empty(), "{in_place}");
        }
    }

    #[test]
    fn work_from_before_an_idle_request_was_written_still_voids_it() {
        let now = chrono::Utc::now();
        let ago = |m| now - chrono::Duration::minutes(m);
        let id = "agent:h/s/a";
        let r = Retire::requested(
            crate::event::RetireRequested {
                agent: id.into(),
                host: "h".into(),
                decide: None,
                rule: Some(crate::idle::AUTO_RETIRE_RULE.into()),
                replace_lead: None,
            },
            "host:h".into(),
            "p".into(),
            now,
            Some("up-1".into()),
        );
        let mut s = up_in(id, "/");
        let a = s.agents.get_mut(id).unwrap();
        (a.life, a.since, a.worked) = ("up-1".into(), ago(60), Some(ago(61)));
        assert!(stale(&s, &r).is_none());
        // Assigned while the idle decision was still reading the screen.
        let mut t = s.clone();
        let mut assigned = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Agent,
                id: "agent:h/s/me".into(),
            },
            "p",
            crate::event::Known::TaskAssigned(crate::event::TaskAssigned {
                expect: None,
                agent: id.into(),
                lead: None,
            }),
        )
        .into_event();
        assigned.task = Some("task:p/1".into());
        assigned.ts = ago(1);
        t.apply(&assigned);
        assert!(stale(&t, &r).is_some(), "assigned");
        let mut t = s.clone();
        t.told.insert(id.into(), ago(1));
        assert!(stale(&t, &r).is_some(), "told");
        s.agents.get_mut(id).unwrap().worked = Some(ago(1));
        assert!(stale(&s, &r).is_some(), "worked");
    }

    #[test]
    fn an_expired_request_of_a_lost_session_is_due_to_any_session() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let (mut s, _) = spawned_in(&f, id);
        let now = chrono::Utc::now();
        let r = Retire::requested(
            crate::event::RetireRequested {
                agent: id.into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "host:h".into(),
            "p".into(),
            now - chrono::Duration::hours(1),
            None,
        );
        s.spawns.get_mut("e1").unwrap().request.session = "gone".into();
        s.retires.insert("r".into(), r);
        assert_eq!(due(&s, "h", "s", &mut Default::default(), now), ["r"]);
    }

    #[test]
    fn changes_label_each_path_by_where_its_content_already_lives() {
        let f = fx();
        // main moves on with b.txt; the tree holds the same bytes uncommitted
        std::fs::write(f.co.join("b.txt"), "landed\n").unwrap();
        sh(&f.co, &["add", "b.txt"]);
        sh(&f.co, &["commit", "-qm", "b"]);
        std::fs::write(f.wt.join("b.txt"), "landed\n").unwrap();
        f.dirty();
        std::fs::create_dir(f.wt.join("dir")).unwrap();
        std::fs::write(f.wt.join("dir/x"), "x\n").unwrap();
        let mut got: Vec<(String, String)> = changes(&f.wt, "main", "feat", false)
            .unwrap()
            .into_iter()
            .map(|c| (c.path, c.kind))
            .collect();
        got.sort();
        let w = |p: &str, k: &str| (p.to_string(), k.to_string());
        assert_eq!(
            got,
            vec![
                w("a.txt", "work"),
                w("b.txt", "in main"),
                w("dir/", "work"),
                w("new.txt", "work")
            ]
        );
    }

    #[tokio::test]
    async fn a_clean_tree_is_retired_by_the_hook_with_no_decision_and_the_lock_fd() {
        let f = fx();
        assert_eq!(
            guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Retired
        );
        assert_eq!(f.read("hook-args").trim(), f.wt());
        assert_eq!(f.read("hook-fd").trim(), "inherited");
        assert!(!f.wt.exists());
    }

    #[tokio::test]
    async fn the_hook_runs_once_a_closed_panes_lingering_process_has_left_the_tree() {
        // The hook refuses while the lingering process lives, as a repository's hook refuses a
        // tree with processes in it.
        let f = fx_hook(
            "kill -0 $(cat \"$1/../linger.pid\") 2>/dev/null && { echo \"still has processes\" >&2; exit 1; }",
        );
        // Detached, so init reaps it the moment it ends: a pane's statusline hook outliving it.
        let ok = std::process::Command::new("sh")
            .args(["-c", "(sleep 2 & echo $! > ../linger.pid)"])
            .current_dir(&f.wt)
            .status()
            .unwrap()
            .success();
        assert!(ok);
        assert_eq!(
            guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Retired
        );
    }

    #[tokio::test]
    async fn real_changes_stop_the_retire_before_the_hook_and_say_what_they_are() {
        let f = fx();
        f.dirty();
        let Outcome::Refused(why) = guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0 else {
            panic!("not refused")
        };
        for want in [
            "a.txt — work",
            "new.txt — work",
            "1 file changed",
            "decide: agent-fleet retire dv-1 --decide=delete|keep|stash",
        ] {
            assert!(why.contains(want), "missing {want:?} in:\n{why}");
        }
        assert_eq!(f.read("hook-args"), "", "the hook ran");
        assert!(f.wt.join("new.txt").exists());
    }

    #[tokio::test]
    async fn no_retire_hook_removes_the_worktree_with_git_build_output_and_all() {
        let f = fx();
        with_origin(&f);
        // Build output git ignores goes with the tree: `target/` is what a cargo repo leaves.
        std::fs::write(f.wt.join(".gitignore"), "target/\n").unwrap();
        sh(&f.wt, &["add", ".gitignore"]);
        sh(&f.wt, &["commit", "-qm", "ignore"]);
        sh(&f.wt, &["push", "-q", "origin", "HEAD:refs/heads/feat"]);
        std::fs::create_dir(f.wt.join("target")).unwrap();
        std::fs::write(f.wt.join("target/bin"), "built\n").unwrap();
        let plan = no_hook(&f);
        assert_eq!(
            guarded(&plan, f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Retired
        );
        assert!(!f.wt.exists());
        assert_eq!(f.read("hook-args"), "", "the configured hook ran");
    }

    #[tokio::test]
    async fn a_retire_removes_the_agents_named_cache_dirs_with_the_tree() {
        let f = fx();
        let cache_root = f.co.parent().unwrap().join("cache-root");
        for dir in ["dv-1-shots", "dv-1.old", "dv-10"] {
            std::fs::create_dir_all(cache_root.join(dir)).unwrap();
            std::fs::write(cache_root.join(dir).join("x"), vec![0u8; 11]).unwrap();
        }
        let dirs = [cache_root.join("dv-1-shots"), cache_root.join("dv-1.old")];
        let mut plan = f.plan();
        plan.cache = &dirs;
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        assert!(!cache_root.join("dv-1-shots").exists());
        assert!(!cache_root.join("dv-1.old").exists());
        assert!(
            cache_root.join("dv-10").exists(),
            "another agent's cache stays"
        );
        assert!(clean.cache_freed >= 22, "{clean:?}");
        assert!(clean.text().contains("cache freed"), "{}", clean.text());
    }

    /// `f` with a bare `origin` holding `main`, so a tree off main has nothing unpushed.
    fn with_origin(f: &Fx) {
        let o = f.co.parent().unwrap().join("o.git");
        sh(f.co.parent().unwrap(), &["init", "-q", "--bare", "o.git"]);
        sh(&f.co, &["remote", "add", "origin", o.to_str().unwrap()]);
        sh(&f.co, &["push", "-q", "origin", "main"]);
    }
    /// A linked worktree of `f.co` at `rel` (under the temp root), detached at main.
    fn extra_tree(f: &Fx, rel: &str) -> PathBuf {
        let p = f.co.parent().unwrap().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        sh(
            &f.co,
            &[
                "worktree",
                "add",
                "-q",
                "--detach",
                p.to_str().unwrap(),
                "main",
            ],
        );
        p
    }

    /// An extra tree needs both its creation marker and a successful fresh spawn.
    fn prove_extra(f: &Fx, state: &mut crate::state::State, tree: &Path, agent: &str) {
        let gd = crate::scan::worktree_gitdir(tree.to_str().unwrap()).unwrap();
        std::fs::write(gd.join(crate::scan::SPAWN_MARK), agent).unwrap();
        let (_, mut sp) = spawned_in(f, agent);
        sp.result_mut_for_test().unwrap().worktree = Some(tree.to_string_lossy().into_owned());
        state.spawns.insert(format!("extra-{}", tree.display()), sp);
        assert!(creation_proven(state, "h", tree.to_str().unwrap()).is_ok());
    }
    fn listed(f: &Fx, p: &Path) -> bool {
        git(&f.co, &["worktree", "list", "--porcelain"])
            .unwrap()
            .contains(&format!("worktree {}\n", p.display()))
    }

    #[test]
    fn extras_are_the_agents_named_linked_trees_and_not_another_up_agents() {
        let f = fx();
        let mine = ["dv-1-check", "cache/dv-1-gates", "co-check-dv-1"].map(|r| extra_tree(&f, r));
        for r in ["dv-10-check", "dv-1-x-check", "dv-1-x"] {
            extra_tree(&f, r);
        }
        let mut s = crate::state::State::default();
        s.spawned.insert("agent:h/s/dv-1".into());
        assert!(
            extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1").is_empty(),
            "names alone do not prove creation"
        );
        let gd = crate::scan::worktree_gitdir(mine[0].to_str().unwrap()).unwrap();
        std::fs::write(gd.join(crate::scan::SPAWN_MARK), "agent:h/s/dv-1").unwrap();
        assert!(
            extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1").is_empty(),
            "a marker without a successful spawn is insufficient"
        );
        for tree in &mine {
            prove_extra(&f, &mut s, tree, "agent:h/s/dv-1");
        }
        // An up agent whose name also claims `dv-1-x-check`, and whose own tree is `dv-1-x`.
        s.agents.insert(
            "agent:h/s/dv-1-x".into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Idle,
                since: chrono::Utc::now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        let mut got = extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1");
        got.sort();
        let mut want = mine.to_vec();
        want.sort();
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn a_retire_keeps_all_extra_trees_without_their_own_claims() {
        let f = fx();
        with_origin(&f);
        let [check, gates, held, unpushed, merged] = [
            "dv-1-check",
            "cache/dv-1-gates",
            "dv-1-held",
            "dv-1-ahead",
            "dv-1-merged",
        ]
        .map(|r| extra_tree(&f, r));
        // Ignored build output, as a gate checkout's `target/` is: not work.
        std::fs::write(f.co.join(".git/info/exclude"), "big\n").unwrap();
        std::fs::write(gates.join("big"), vec![0u8; 4096]).unwrap();
        for t in [&unpushed, &merged] {
            let msg = t.file_name().unwrap().to_str().unwrap();
            sh(t, &["commit", "-q", "--allow-empty", "-m", msg]);
        }
        let mut sleeper = Command::new("sleep")
            .arg("30")
            .current_dir(&held)
            .spawn()
            .unwrap();
        let trees = [
            check.clone(),
            gates.clone(),
            held.clone(),
            unpushed.clone(),
            merged.clone(),
        ];
        let mut plan = no_hook(&f);
        plan.extra = &trees;
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert!(
            sleeper.try_wait().unwrap().is_none(),
            "retire must not signal the process"
        );
        let _ = sleeper.kill();
        let _ = sleeper.wait();
        assert_eq!(outcome, Outcome::Retired);
        assert!(!f.wt.exists(), "only the claimed tree is retired");
        for t in [&check, &gates, &held, &unpushed, &merged] {
            assert!(
                t.exists(),
                "{} kept without an individual claim",
                t.display()
            );
            assert!(listed(&f, t), "{} remains registered", t.display());
        }
        assert_eq!(std::fs::metadata(gates.join("big")).unwrap().len(), 4096);
        assert_eq!(clean.extra_freed, 0);
        assert!(clean.extra_taken.is_empty(), "{clean:?}");
    }

    #[tokio::test]
    async fn no_retire_hook_keeps_a_repository_an_ignored_dir_holds_with_unpushed_work() {
        let f = fx();
        // Plain `git worktree remove` takes ignored files with the tree, a repo among them.
        std::fs::write(f.co.join(".git/info/exclude"), "deps/\n").unwrap();
        let r = f.wt.join("deps/r");
        std::fs::create_dir_all(&r).unwrap();
        sh(&r, &["init", "-q", "-b", "main"]);
        sh(&r, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        assert_eq!(status(&f.wt).as_deref(), Some(""), "ignored: not a change");
        let e = guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap_err();
        let e = format!("{e:#}");
        assert!(e.contains("on no remote") && e.contains("only here"), "{e}");
        assert!(r.join(".git").is_dir());
    }

    #[tokio::test]
    async fn no_retire_hook_never_forces_past_a_deinited_submodules_commit() {
        let f = fx();
        with_origin(&f);
        with_submodule(&f);
        let up = f.co.parent().unwrap().join("up-b");
        std::fs::create_dir(&up).unwrap();
        sh(&up, &["init", "-q", "-b", "main"]);
        sh(&up, &["commit", "-q", "--allow-empty", "-m", "up"]);
        let url = up.to_str().unwrap();
        let add = [
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            url,
            "b",
        ];
        sh(&f.wt, &add);
        sh(&f.wt, &["commit", "-qm", "b"]);
        sh(&f.wt, &["push", "-q", "origin", "HEAD:refs/heads/feat"]);
        let b = f.wt.join("b");
        sh(&b, &["checkout", "-q", "-b", "side"]);
        sh(&b, &["commit", "-q", "--allow-empty", "-m", "side"]);
        sh(&b, &["checkout", "-q", "-"]);
        sh(&f.wt, &["submodule", "deinit", "-q", "b"]);
        // Clean `s` alone is checked, and asks for `--force`, which deletes `b`'s git dir too.
        assert_eq!(submodules_pushed(&f.wt, false), Some(true));
        let e = guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap_err();
        let e = format!("{e:#}");
        assert!(e.contains("on no remote"), "{e}");
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn an_extra_tree_keeps_a_commit_only_a_deinited_submodule_holds() {
        let f = fx();
        with_origin(&f);
        let x = extra_tree(&f, "dv-1-check");
        let up = f.co.parent().unwrap().join("up-x");
        std::fs::create_dir(&up).unwrap();
        sh(&up, &["init", "-q", "-b", "main"]);
        sh(&up, &["commit", "-q", "--allow-empty", "-m", "up"]);
        let url = up.to_str().unwrap();
        let add = [
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            url,
            "s",
        ];
        sh(&x, &add);
        sh(&x, &["commit", "-qm", "sub"]);
        let s = x.join("s");
        sh(&s, &["checkout", "-q", "-b", "side"]);
        sh(&s, &["commit", "-q", "--allow-empty", "-m", "side"]);
        sh(&s, &["checkout", "-q", "-"]);
        sh(&x, &["submodule", "deinit", "-q", "s"]);
        // Deinited: the per-submodule check no longer sees it; `--force` would delete its git dir.
        assert_eq!(submodules_pushed(&x, false), None);
        let trees = [x.clone()];
        let mut plan = no_hook(&f);
        plan.extra = &trees;
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        assert!(
            x.exists() && listed(&f, &x),
            "extra has no claim: {clean:?}"
        );
        assert_eq!(
            submodules_pushed(&x, false),
            None,
            "the deinited repository is preserved"
        );
        assert!(clean.extra_taken.is_empty(), "{clean:?}");
    }

    #[tokio::test]
    async fn a_dirty_extra_tree_stops_the_retire_and_says_what_it_holds() {
        let f = fx();
        with_origin(&f);
        let check = extra_tree(&f, "dv-1-check");
        std::fs::write(check.join("new.txt"), "work\n").unwrap();
        let trees = [check.clone()];
        let mut plan = no_hook(&f);
        plan.extra = &trees;
        let (outcome, _) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        let Outcome::Refused(why) = outcome else {
            panic!("{outcome:?}")
        };
        assert!(
            why.contains("new.txt") && why.contains(&check.display().to_string()),
            "{why}"
        );
        assert!(f.wt.exists() && check.exists(), "nothing removed");
    }

    #[test]
    fn extras_never_claim_the_agents_own_tree_a_spawned_tree_or_during_a_respawn() {
        let f = fx();
        let check = extra_tree(&f, "dv-1-check");
        let other = extra_tree(&f, "x-dv-1");
        let mut s = crate::state::State::default();
        s.spawned.insert("agent:h/s/dv-1".into());
        assert!(extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1").is_empty());
        prove_extra(&f, &mut s, &check, "agent:h/s/dv-1");
        let mut sp: crate::state::Spawn = serde_json::from_value(serde_json::json!({
            "request": {"name": "x-dv-1", "agent": "agent:h/s/x-dv-1", "host": "h",
                "session": "s", "repo": "o/r", "branch": "b", "profile": "p", "brief": "x",
                "why": "t"},
            "by": "x", "project": "p", "since": chrono::Utc::now(),
            "result": {"agent": "agent:h/s/x-dv-1", "ok": true,
                "worktree": other.to_str().unwrap()}
        }))
        .unwrap();
        s.spawns.insert("a".into(), sp.clone());
        assert_eq!(
            extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1"),
            std::slice::from_ref(&check),
            "another agent's recorded tree is never an extra"
        );
        assert!(
            extras(
                &s,
                std::slice::from_ref(&f.co),
                check.to_str().unwrap(),
                "agent:h/s/dv-1"
            )
            .is_empty(),
            "the agent's own tree is not an extra of itself"
        );
        // A tree a spawn marker gives to another agent, and one a down agent's longer name
        // (`dv-1-shots`, known only by its compact spawn proof) claims too.
        let marked = extra_tree(&f, "dv-1-marked");
        let gd = crate::scan::worktree_gitdir(marked.to_str().unwrap()).unwrap();
        std::fs::write(gd.join(crate::scan::SPAWN_MARK), "agent:h/s/zz-9").unwrap();
        extra_tree(&f, "dv-1-shots-check");
        s.spawned.insert("agent:h/s/dv-1-shots".into());
        assert_eq!(
            extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1"),
            std::slice::from_ref(&check),
            "another agent's marked tree, or one a down agent's name claims too"
        );
        sp.request.agent = "agent:h/s/dv-1".into();
        sp.set_result_for_test(None);
        s.spawns.insert("b".into(), sp);
        assert!(
            extras(&s, std::slice::from_ref(&f.co), f.wt(), "agent:h/s/dv-1").is_empty(),
            "a respawn in flight reuses them"
        );
    }

    #[tokio::test]
    async fn a_decision_does_not_authorize_removing_a_dirty_extra_tree() {
        for decide in [Decide::Delete, Decide::Stash, Decide::Keep] {
            let f = fx();
            with_origin(&f);
            f.dirty();
            let check = extra_tree(&f, "dv-1-check");
            std::fs::write(check.join("new.txt"), "work\n").unwrap();
            let trees = [check.clone()];
            let mut plan = no_hook(&f);
            plan.extra = &trees;
            let Outcome::Refused(why) = guarded(&plan, f.wt(), None, WAIT).await.unwrap().0 else {
                panic!("dirt stops it")
            };
            assert!(
                why.contains(f.wt()) && why.contains(&check.display().to_string()),
                "both trees' dirt in one refusal: {why}"
            );
            let (outcome, clean) = guarded(&plan, f.wt(), Some(decide), WAIT).await.unwrap();
            match decide {
                Decide::Keep => {
                    assert_eq!(outcome, Outcome::Kept);
                    assert!(check.join("new.txt").exists());
                }
                Decide::Delete => {
                    assert_eq!(outcome, Outcome::Retired);
                    assert!(!f.wt.exists());
                    assert!(
                        check.join("new.txt").exists() && listed(&f, &check),
                        "{clean:?}"
                    );
                }
                Decide::Stash => {
                    assert!(matches!(outcome, Outcome::Stashed(_)), "{outcome:?}");
                    assert!(!f.wt.exists());
                    assert_eq!(
                        std::fs::read_to_string(check.join("new.txt")).unwrap(),
                        "work\n"
                    );
                    assert!(listed(&f, &check), "{clean:?}");
                    let Outcome::Stashed(patch) = outcome else {
                        unreachable!()
                    };
                    assert!(std::fs::read_to_string(patch).unwrap().contains("a.txt"));
                }
            }
        }
    }

    #[tokio::test]
    async fn an_extra_tree_that_is_also_a_cache_dir_is_kept_without_a_claim() {
        let f = fx();
        with_origin(&f);
        let gates = extra_tree(&f, "cache/dv-1-gates");
        let trees = [gates.clone()];
        let mut plan = no_hook(&f);
        plan.extra = &trees;
        plan.cache = &trees;
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        assert!(!f.wt.exists());
        assert!(gates.exists() && listed(&f, &gates));
        assert!(clean.cache_notes.is_empty(), "{clean:?}");
        assert!(clean.extra_taken.is_empty(), "{clean:?}");
    }

    #[tokio::test]
    async fn a_retire_reports_the_disk_the_tree_freed() {
        let f = fx();
        let (outcome, clean) = guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        assert!(clean.freed.is_some_and(|b| b > 0), "{clean:?}");
        assert_eq!(
            clean.text(),
            format!("freed {}", crate::scan::bytes(clean.freed.unwrap()))
        );
    }

    #[tokio::test]
    async fn a_retire_keeps_a_tree_with_a_live_leftover_process() {
        let f = fx();
        // The leftover a timed-out tool call used to leave: a process rooted in the tree,
        // reparented to init — nobody's agent, nobody's pane, not the caller's tree. The
        // subshell's own stdio must close too: bash does not exec `a && b &`'s last command,
        // so an unwrapped job would hold this stdout open for the whole sleep.
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "(cd {} && exec sleep 60) </dev/null >/dev/null 2>&1 & echo $!",
                f.wt.display()
            ))
            .output()
            .unwrap();
        let stray: i32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        let (outcome, clean) = guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap();
        assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
        assert!(f.wt.exists());
        assert!(clean.stopped.is_empty());
        assert!(crate::scan::alive(stray as u32));
        // Only the test cleans up its own child.
        unsafe { libc::kill(stray, libc::SIGKILL) };
    }

    /// The retire's stop honors the protection proof it is handed: another agent's live keep
    /// is no leftover the retiring agent may take, so the stop refuses before any signal.
    #[tokio::test]
    async fn a_retire_never_stops_a_leftover_another_agents_keep_covers() {
        let f = fx();
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "(cd {} && exec sleep 60) </dev/null >/dev/null 2>&1 & echo $!",
                f.wt.display()
            ))
            .output()
            .unwrap();
        let stray: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        let mut started = None;
        for _ in 0..50 {
            let procs = crate::scan::Procs::read();
            if procs
                .0
                .get(&stray)
                .is_some_and(|p| crate::scan::reparented(&procs, stray) && p.started.is_some())
            {
                started = procs.0.get(&stray).and_then(|p| p.started);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let started = started.expect("the leftover is reparented in the process table");
        let now = chrono::Utc::now();
        let mut state = crate::state::State::default();
        state.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: stray,
            agent: "agent:h/s/other".into(),
            by: "agent:h/s/other".into(),
            why: "review server".into(),
            until: Some(now + chrono::Duration::hours(1)),
            started,
            cwd: Some(f.wt().into()),
            since: started,
        });
        assert_eq!(state.keep("h", stray).unwrap().agent, "agent:h/s/other");
        assert!(
            crate::scan::keep_covers(&state, &crate::scan::Procs::read(), "h", stray, now),
            "the other agent's keep really covers this process generation"
        );
        let plan = no_hook(&f);
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert!(
            matches!(outcome, Outcome::Refused(_)),
            "a covered process refuses the retire: {outcome:?}"
        );
        assert!(clean.stopped.is_empty(), "{clean:?}");
        assert!(
            crate::scan::alive(stray),
            "the other agent's covered process was never signalled"
        );
        // cleanup: the test's own leftover, no longer protected here.
        unsafe { libc::kill(stray as i32, libc::SIGKILL) };
    }

    #[tokio::test]
    async fn a_retire_by_worktree_path_keeps_a_tree_no_spawn_record_knows() {
        let f = fx();
        f.mark("agent:h/s/t-1");
        let s = crate::state::State::default();
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok, "{}", done.text);
        assert!(done.text.contains("live host"), "{}", done.text);
        assert!(f.wt.exists());
    }

    /// An up agent on host `h` with pane `p1` whose first cwd is `cwd`.
    fn up_in(id: &str, cwd: &str) -> crate::state::State {
        let mut s = crate::state::State::default();
        add_up(&mut s, id, cwd);
        s.first_cwd.insert(id.into(), cwd.into());
        s
    }

    /// `id` up on host `h` in pane `p1`, its process reporting `cwd`.
    fn add_up(s: &mut crate::state::State, id: &str, cwd: &str) {
        let generation = crate::event::new_id();
        let host = crate::state::agent_host(id).unwrap_or("h");
        s.agents.insert(
            id.into(),
            crate::state::Agent {
                life: generation.clone(),
                host: host.into(),
                kind: None,
                pane: Some("ses_p1".into()),
                state: crate::event::AgentState::Idle,
                since: chrono::Utc::now(),
                worked: None,
                finished: None,
                session: generation,
                usage: Some(crate::state::Usage {
                    rss_kb: None,
                    cpu_pct: None,
                    procs: None,
                    cwd: Some(cwd.into()),
                    ts: chrono::Utc::now(),
                }),
            },
        );
    }

    type Calls = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

    /// A small V2 test server recording archive requests.
    fn oc_replying(dir: &Path, reply: &'static str) -> (crate::opencode::Oc, Calls) {
        use axum::{
            Json, Router,
            extract::{Path as AxPath, State},
            http::StatusCode,
            routing::get,
        };
        use serde_json::{Value, json};
        #[derive(Clone)]
        struct Fake {
            calls: Calls,
            directory: String,
            fail: bool,
            failed_turn: bool,
            archived: std::sync::Arc<std::sync::Mutex<bool>>,
        }
        async fn get_session(State(f): State<Fake>, AxPath(id): AxPath<String>) -> Json<Value> {
            let archived = *f.archived.lock().unwrap();
            Json(
                json!({"data":{"id":id,"title":"agent","location":{"directory":f.directory},
                "metadata":{"fleet":{"instance":"test","host":"h","server":"s",
                "name":"t-1","agent":"agent:h/s/t-1","spawn":"spawn","run":null,
                "level":null,"lead":null,"role":null}},
                "time":{"archived":if archived {Some(1)} else {None}},
                "outcome":if f.failed_turn {Some("failed")} else {None}}}),
            )
        }
        async fn archive(State(f): State<Fake>) -> Result<Json<Value>, StatusCode> {
            f.calls.lock().unwrap().push("archive".into());
            if f.fail {
                return Err(StatusCode::CONFLICT);
            }
            *f.archived.lock().unwrap() = true;
            Ok(Json(json!({"data":{}})))
        }
        async fn empty() -> Json<Value> {
            Json(json!({"data":[]}))
        }
        async fn interrupt(State(f): State<Fake>) -> Json<Value> {
            f.calls.lock().unwrap().push("interrupt".into());
            Json(json!({"data":{}}))
        }
        async fn sessions() -> Json<Value> {
            Json(json!({"data":[],"cursor":{}}))
        }
        async fn active() -> Json<Value> {
            Json(json!({"data":{}}))
        }
        let calls = Calls::default();
        let f = Fake {
            calls: calls.clone(),
            directory: dir.join("wt").to_string_lossy().into_owned(),
            fail: reply.contains("error"),
            failed_turn: reply.contains("failed_turn"),
            archived: Default::default(),
        };
        let app = Router::new()
            .route("/api/session", get(sessions))
            .route("/api/session/{id}", get(get_session).patch(archive))
            .route("/api/session/{id}/permission", get(empty))
            .route("/api/session/{id}/form", get(empty))
            .route(
                "/api/session/{id}/interrupt",
                axum::routing::post(interrupt),
            )
            .route("/api/session/active", get(active))
            .with_state(f);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, app).await.unwrap();
        });
        (
            crate::opencode::Oc::new(format!("http://{addr}"), "test", "s"),
            calls,
        )
    }

    fn oc_fake(dir: &Path) -> (crate::opencode::Oc, Calls) {
        oc_replying(dir, "{}")
    }

    /// Archive only the current unrecorded session after reading its generation from a real hub.
    async fn retire_unrecorded(
        f: &Fx,
        s: &crate::state::State,
        name: &str,
        sock: &crate::opencode::Oc,
    ) -> Done {
        let u = unrecorded(s, name, "h")
            .unwrap()
            .expect("the marked first cwd identifies the session");
        let store = crate::store::Store::memory().unwrap();
        for (id, agent) in &s.agents {
            let mut up = Envelope::new(
                crate::event::Actor {
                    kind: crate::event::ActorKind::Host,
                    id: format!("host:{}", agent.host),
                },
                "p",
                crate::event::Known::AgentUp(crate::event::AgentUp {
                    agent: id.clone(),
                    host: agent.host.clone(),
                    kind: agent.kind.clone(),
                    state: agent.state,
                    pane: agent.pane.clone(),
                }),
            );
            up.id = agent.life.clone();
            store.append(&up.into_event()).unwrap();
        }
        for (id, role) in &s.roles {
            let event = Envelope::new(
                crate::event::Actor {
                    kind: crate::event::ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                crate::event::Known::AgentRole(crate::event::AgentRole {
                    agent: id.clone(),
                    level: Some(role.level),
                    lead: role.lead.clone(),
                    domain: role.domain.clone(),
                    model_role: role.model_role.clone(),
                }),
            );
            store.append(&event.into_event()).unwrap();
        }
        let hub = crate::hub::Hub::new(store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let client = crate::client::Client::new(
            &base,
            "t".into(),
            f.co.parent().unwrap().join("unrecorded-spool"),
        );
        let authority = client.state().await.unwrap();
        let expected = s.agents.get(&u.agent).unwrap();
        let actual = authority.agents.get(&u.agent).unwrap();
        assert_eq!(
            (&actual.life, &actual.pane),
            (&expected.life, &expected.pane)
        );
        let recheck = || session_changed(Some(expected), &authority, &u.agent);
        let result = retire_unrecorded_session_only(
            &u,
            &PathArgs {
                state: &authority,
                wt: &u.tree,
                host: "h",
                decide: None,
                machine: None,
                data_dir: f.co.parent().unwrap(),
            },
            Some(sock),
            &recheck,
        )
        .await;
        let after = client.state().await.unwrap();
        assert!(session_changed(Some(expected), &after, &u.agent).is_none());
        result
    }

    #[tokio::test]
    async fn a_retire_by_name_whose_spawn_record_expired_archives_only_the_current_session() {
        // #390: the record aged out, the pane is live, the first cwd is a tree the fleet made
        // and the agent's own process stands in it — its own claim does not refuse it.
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let s = up_in(id, f.wt());
        assert_eq!(unrecorded(&s, "t-1", "h").unwrap().unwrap().agent, id);
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let done = retire_unrecorded(&f, &s, "t-1", &sock).await;
        assert!(done.ok, "{}", done.text);
        assert!(done.text.contains("archived"), "{}", done.text);
        assert!(
            f.wt.exists(),
            "a marker alone never authorizes tree deletion"
        );
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[tokio::test]
    async fn an_unrecorded_retire_preserves_a_tree_another_up_agent_stands_in() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let mut s = up_in(id, f.wt());
        add_up(&mut s, "agent:h/s/other", f.wt());
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let done = retire_unrecorded(&f, &s, "t-1", &sock).await;
        assert!(done.ok, "{}", done.text);
        assert!(done.text.contains("archived"), "{}", done.text);
        assert!(s.agents.contains_key("agent:h/s/other"));
        assert!(f.wt.exists(), "the other agent's shared tree is untouched");
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[tokio::test]
    async fn an_unrecorded_agent_with_uncommitted_work_keeps_the_tree() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        std::fs::write(f.wt.join("a.txt"), "changed\n").unwrap();
        let s = up_in(id, f.wt());
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let done = retire_unrecorded(&f, &s, id, &sock).await;
        assert!(done.ok, "{}", done.text);
        assert!(f.wt.exists());
        assert_eq!(
            std::fs::read_to_string(f.wt.join("a.txt")).unwrap(),
            "changed\n"
        );
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[tokio::test]
    async fn an_unrecorded_pane_that_does_not_close_removes_nothing() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let s = up_in(id, f.wt());
        let (sock, calls) = oc_replying(
            f.co.parent().unwrap(),
            r#"{"id":"fleet","error":"no such pane"}"#,
        );
        let done = retire_unrecorded(&f, &s, "t-1", &sock).await;
        assert!(!done.ok, "{}", done.text);
        assert!(
            done.text.contains("not archived; nothing removed"),
            "{}",
            done.text
        );
        assert!(f.wt.exists());
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
        // No pane id at all: refused before any call.
        let mut s = s;
        s.agents.get_mut(id).unwrap().pane = None;
        std::fs::create_dir(f.co.join("other")).unwrap();
        let (sock, calls) = oc_fake(&f.co.join("other"));
        let done = retire_unrecorded(&f, &s, "t-1", &sock).await;
        assert!(done.text.contains("names no pane"), "{}", done.text);
        assert!(f.wt.exists());
        assert!(calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_unrecorded_standing_lead_is_never_retired_by_name() {
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let mut s = up_in(id, f.wt());
        s.roles.insert(
            id.into(),
            crate::state::Role {
                model_role: None,
                level: crate::event::Level::DomainLead,
                lead: None,
                domain: None,
                by: id.into(),
                since: chrono::Utc::now(),
            },
        );
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let done = retire_unrecorded(&f, &s, "t-1", &sock).await;
        assert!(!done.ok);
        assert!(
            done.text.starts_with("standing lead; nothing archived"),
            "{}",
            done.text
        );
        assert!(f.wt.exists());
        assert!(calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_retire_whose_record_proves_no_tree_falls_back_to_the_marked_first_cwd() {
        // The live answer in #390 was "no worktree to retire": the agent's record is a handoff
        // into the tree (`worktree` set), answered ok — it lists the tree as the agent's own,
        // but the spawn that made the tree aged out, so nothing proves the fleet made it.
        let f = fx();
        let id = "agent:h/s/t-1";
        f.mark(id);
        let mut s = up_in(id, f.wt());
        let request: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "t-1", "agent": id, "host": "h", "session": "s", "repo": "o/r",
            "branch": "feat", "profile": "p", "brief": "x", "why": "t", "worktree": f.wt()
        }))
        .unwrap();
        let sp = crate::state::Spawn::requested(
            request,
            "agent:h/s/me".into(),
            "p".into(),
            chrono::Utc::now(),
        )
        .with_answer_for_test(
            Some(crate::event::SpawnResult {
                detail: None,
                agent: id.into(),
                ok: true,
                pane: Some("ses_p1".into()),
                worktree: Some(f.wt().into()),
                error: None,
            }),
            None,
        );
        s.spawns.insert("e1".into(), sp.clone());
        assert!(s.retire_target(id, "h").is_none());
        assert!(
            creation_proven(&s, "h", f.wt()).is_err(),
            "borrowed tree has no creation proof"
        );
        std::fs::write(f.wt.join("a.txt"), "changed\\n").unwrap();
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let d = retire_unrecorded(&f, &s, id, &sock).await;
        assert!(d.ok, "{}", d.text);
        assert!(f.wt.exists(), "unproven worktree is never removed");
        assert_eq!(
            std::fs::read_to_string(f.wt.join("a.txt")).unwrap(),
            "changed\\n"
        );
        assert_eq!(*calls.lock().unwrap(), ["archive"]);
    }

    #[test]
    fn an_unrecorded_agent_with_no_provable_tree_has_none() {
        let f = fx();
        let id = "agent:h/s/t-1";
        let none = |s: &crate::state::State, host| unrecorded(s, "t-1", host).unwrap().is_none();
        // No marker: the user's own tree.
        assert!(none(&up_in(id, f.wt()), "h"));
        // A marker for another agent.
        f.mark("agent:h/s/other");
        assert!(none(&up_in(id, f.wt()), "h"));
        // Another host's agent.
        f.mark(id);
        assert!(none(&up_in(id, f.wt()), "elsewhere"));
        assert!(!none(&up_in(id, f.wt()), "h"));
        // A first cwd inside the tree finds the tree's root.
        std::fs::create_dir(f.wt.join("sub")).unwrap();
        let u = unrecorded(&up_in(id, f.wt.join("sub").to_str().unwrap()), "t-1", "h")
            .unwrap()
            .unwrap();
        assert_eq!(u.tree, f.wt());
    }

    #[test]
    fn an_unrecorded_short_name_of_two_agents_wants_the_full_id() {
        let mut s = crate::state::State::default();
        add_up(&mut s, "agent:h/s1/t-1", "/nowhere");
        add_up(&mut s, "agent:h/s2/t-1", "/nowhere");
        let e = unrecorded(&s, "t-1", "h").unwrap_err();
        assert!(e.contains("use the full id"), "{e}");
        assert!(unrecorded(&s, "agent:h/s1/t-1", "h").unwrap().is_none());
    }

    #[tokio::test]
    async fn a_retire_by_worktree_path_refuses_a_tree_the_fleet_never_made() {
        let f = fx();
        let mut s = crate::state::State::default();
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok, "{}", done.text);
        assert!(done.text.contains("live host"), "{}", done.text);
        assert!(creation_proven(&s, "h", f.wt()).is_err());
        assert!(f.wt.exists(), "a refused retire removes nothing");
        // A failed spawn and no creation marker cannot prove ownership either.
        let (agent, error) = ("agent:h/s/t-1".to_string(), Some("boom".to_string()));
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(
                crate::event::SpawnRequested {
                    model_role: None,
                    expect: None,
                    name: "t-1".into(),
                    agent: agent.clone(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: None,
                    branch: "feat".into(),
                    profile: "p".into(),
                    brief: String::new(),
                    level: None,
                    lead: None,
                    worktree: None,
                    in_place: false,
                    replaces: None,
                    handoff: None,
                    why: String::new(),
                },
                "x".into(),
                "p".into(),
                chrono::Utc::now(),
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    detail: None,
                    agent,
                    ok: false,
                    pane: None,
                    worktree: Some(f.wt().to_string()),
                    error,
                }),
                None,
            ),
        );
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok, "{}", done.text);
        assert!(creation_proven(&s, "h", f.wt()).is_err());
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn a_failed_reviewer_spawn_does_not_prove_tree_ownership() {
        // A reviewer description cannot make a failed spawn prove ownership.
        for (by, why) in [
            (
                "host:h",
                "dv-7 READY o/s#7 at 01234567; profile p has review = \"rv\"",
            ),
            ("host:h", "a lead asked"),
        ] {
            let f = fx();
            at_pr_head(&f);
            let mut s = crate::state::State::default();
            let agent = "agent:h/s/t-rv7-01234567".to_string();
            s.spawns.insert(
                "e1".into(),
                crate::state::Spawn::requested(
                    crate::event::SpawnRequested {
                        model_role: None,
                        expect: None,
                        name: "t-rv7-01234567".into(),
                        agent: agent.clone(),
                        host: "h".into(),
                        session: "s".into(),
                        repo: "o/r".into(),
                        issue: None,
                        branch: "feat".into(),
                        profile: "rv".into(),
                        brief: String::new(),
                        level: None,
                        lead: None,
                        worktree: None,
                        in_place: false,
                        replaces: None,
                        handoff: None,
                        why: why.into(),
                    },
                    by.into(),
                    "p".into(),
                    chrono::Utc::now(),
                )
                .with_answer_for_test(
                    Some(crate::event::SpawnResult {
                        detail: None,
                        agent,
                        ok: false,
                        pane: None,
                        worktree: Some(f.wt().to_string()),
                        error: Some("boom".into()),
                    }),
                    None,
                ),
            );
            let done = run_path(&PathArgs {
                state: &s,
                wt: f.wt(),
                host: "h",
                decide: None,
                machine: None,
                data_dir: f.co.parent().unwrap(),
            })
            .await;
            assert!(!done.ok, "{why}: {}", done.text);
            assert!(creation_proven(&s, "h", f.wt()).is_err());
            assert!(f.wt.exists(), "{why}");
        }
    }

    /// #569: a reviewer that borrowed the tree is newer than its author's spawn, but the tree is
    /// the author's: a retire by path reads the author's spawn, not the reviewer's leniency.
    #[tokio::test]
    async fn a_retire_by_worktree_path_reads_the_author_not_a_borrowing_reviewer() {
        let f = fx();
        at_pr_head(&f);
        let mut s = crate::state::State::default();
        let spawn = |name: &str, by: &str, why: &str, worktree: Option<String>, secs: i64| {
            let agent = format!("agent:h/s/{name}");
            crate::state::Spawn::requested(
                crate::event::SpawnRequested {
                    model_role: None,
                    expect: None,
                    name: name.into(),
                    agent: agent.clone(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: None,
                    branch: "feat".into(),
                    profile: "rv".into(),
                    brief: String::new(),
                    level: None,
                    lead: None,
                    worktree,
                    in_place: false,
                    replaces: None,
                    handoff: None,
                    why: why.into(),
                },
                by.into(),
                "p".into(),
                chrono::Utc::now() + chrono::Duration::seconds(secs),
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    detail: None,
                    agent,
                    ok: true,
                    pane: None,
                    worktree: Some(f.wt().to_string()),
                    error: None,
                }),
                Some(chrono::Utc::now()),
            )
        };
        s.spawns.insert(
            "e1".into(),
            spawn("dv-7", "agent:h/s/lead", "routed", None, 0),
        );
        s.spawns.insert(
            "e2".into(),
            spawn(
                "t-rv7-01234567",
                "host:h",
                "dv-7 READY o/r#7 at 01234567; profile p has review = \"rv\"",
                Some(f.wt().to_string()),
                10,
            ),
        );
        // Both down since their answers: no spawn in flight claims the tree.
        for a in ["agent:h/s/dv-7", "agent:h/s/t-rv7-01234567"] {
            s.agents
                .insert_away(a.into(), chrono::Utc::now() + chrono::Duration::minutes(1));
        }
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(
            !done.ok,
            "the author's tree, read as the author's: {}",
            done.text
        );
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn a_retire_by_worktree_path_refuses_a_main_checkout_and_a_dirty_tree() {
        let f = fx();
        f.mark("agent:h/s/t-1");
        let s = crate::state::State::default();
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.co.to_str().unwrap(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok);
        assert!(done.text.contains("live host"), "{}", done.text);
        assert!(require_owned_tree(&f.co).is_err());
        f.dirty();
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok);
        assert!(f.wt.exists(), "a refused retire removes nothing");
    }

    #[tokio::test]
    async fn a_retire_by_worktree_path_refuses_a_spawn_still_landing() {
        let f = fx();
        let mut s = crate::state::State::default();
        let req = |wt: Option<String>| crate::event::SpawnRequested {
            model_role: None,
            expect: None,
            name: "dv-9".into(),
            agent: "agent:h/s/dv-9".into(),
            host: "h".into(),
            session: "s".into(),
            repo: "o/r".into(),
            issue: None,
            branch: "b".into(),
            profile: "p".into(),
            brief: String::new(),
            level: None,
            lead: None,
            worktree: wt,
            replaces: None,
            handoff: None,
            in_place: false,
            why: String::new(),
        };
        let spawn = |request, result| {
            crate::state::Spawn::requested(request, "x".into(), "p".into(), chrono::Utc::now())
                .with_answer_for_test(result, None)
        };
        macro_rules! run {
            () => {
                run_path(&PathArgs {
                    state: &s,
                    wt: f.wt(),
                    host: "h",
                    decide: None,
                    machine: None,
                    data_dir: f.co.parent().unwrap(),
                })
                .await
            };
        }
        // An unanswered handoff names the tree it lands in.
        s.spawns
            .insert("e1".into(), spawn(req(Some(f.wt().to_string())), None));
        assert!(new_occupant(&s, "h", f.wt(), "").is_some());
        let done = run!();
        assert!(!done.ok && done.text.contains("live host"), "{}", done.text);
        // An unanswered fresh spawn's path is unrecorded — the marker names its agent.
        s.spawns.get_mut("e1").unwrap().request.worktree = None;
        let gd = crate::scan::worktree_gitdir(f.wt()).unwrap();
        std::fs::write(gd.join(crate::scan::SPAWN_MARK), "agent:h/s/dv-9").unwrap();
        assert!(new_occupant(&s, "h", f.wt(), "").is_some());
        let done = run!();
        assert!(!done.ok && done.text.contains("live host"), "{}", done.text);
        // Answered ok but the agent is not up yet: still landing.
        s.spawns
            .get_mut("e1")
            .unwrap()
            .set_result_for_test(Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-9".into(),
                ok: true,
                pane: Some("p".into()),
                worktree: Some(f.wt().to_string()),
                error: None,
            }));
        let done = run!();
        assert!(!done.ok && done.text.contains("live host"), "{}", done.text);
        // A failed spawn is not proof that the fleet created the tree.
        s.spawns
            .get_mut("e1")
            .unwrap()
            .set_result_for_test(Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/dv-9".into(),
                ok: false,
                pane: None,
                worktree: Some(f.wt().to_string()),
                error: Some("boom".into()),
            }));
        let done = run!();
        assert!(!done.ok, "{}", done.text);
        assert!(creation_proven(&s, "h", f.wt()).is_err());
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn a_retire_by_worktree_path_never_borrows_a_stale_claim() {
        // A stale claim, of any shape, is not a substitute for a live host's own claim.
        for shape in ["handoff", "marker", "answered"] {
            let f = fx();
            f.mark("agent:h/s/dv-9");
            let mut s = crate::state::State::default();
            let (worktree, result) = match shape {
                "handoff" => (Some(f.wt().to_string()), None),
                "marker" => (None, None),
                _ => (
                    None,
                    Some(crate::event::SpawnResult {
                        detail: None,
                        agent: "agent:h/s/dv-9".into(),
                        ok: true,
                        pane: Some("p".into()),
                        worktree: Some(f.wt().to_string()),
                        error: None,
                    }),
                ),
            };
            s.spawns.insert(
                "e1".into(),
                crate::state::Spawn::requested(
                    crate::event::SpawnRequested {
                        model_role: None,
                        expect: None,
                        name: "dv-9".into(),
                        agent: "agent:h/s/dv-9".into(),
                        host: "h".into(),
                        session: "s".into(),
                        repo: "o/r".into(),
                        issue: None,
                        branch: "b".into(),
                        profile: "p".into(),
                        brief: String::new(),
                        level: None,
                        lead: None,
                        worktree,
                        replaces: None,
                        handoff: None,
                        in_place: false,
                        why: String::new(),
                    },
                    "x".into(),
                    "p".into(),
                    chrono::Utc::now(),
                )
                .with_answer_for_test(result, None),
            );
            s.agents
                .insert_away("agent:h/s/dv-9".into(), chrono::Utc::now());
            let done = run_path(&PathArgs {
                state: &s,
                wt: f.wt(),
                host: "h",
                decide: None,
                machine: None,
                data_dir: f.co.parent().unwrap(),
            })
            .await;
            assert!(!done.ok, "{shape}: {}", done.text);
            assert!(f.wt.exists(), "{shape}");
        }
        // …but a spawn recorded after the down — a respawn asked for — still claims the
        // tree: its request is newer than the death, so it may yet come up.
        let f = fx();
        f.mark("agent:h/s/dv-9");
        let mut s = crate::state::State::default();
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(
                crate::event::SpawnRequested {
                    model_role: None,
                    expect: None,
                    name: "dv-9".into(),
                    agent: "agent:h/s/dv-9".into(),
                    host: "h".into(),
                    session: "s".into(),
                    repo: "o/r".into(),
                    issue: None,
                    branch: "b".into(),
                    profile: "p".into(),
                    brief: String::new(),
                    level: None,
                    lead: None,
                    worktree: Some(f.wt().to_string()),
                    replaces: None,
                    handoff: None,
                    in_place: false,
                    why: String::new(),
                },
                "x".into(),
                "p".into(),
                chrono::Utc::now(),
            ),
        );
        s.agents.insert_away(
            "agent:h/s/dv-9".into(),
            chrono::Utc::now() - chrono::Duration::hours(1),
        );
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok, "{}", done.text);
        assert!(done.text.contains("live host"), "{}", done.text);
        assert!(f.wt.exists());
        // Nobody answered for `DEAD_AFTER` and no down on record: the claim is dead, as
        // `tree::tree_of` reads it (#534), so the stale-claim sweep's retire can reach it.
        s.spawns.get_mut("e1").unwrap().since = chrono::Utc::now() - chrono::Duration::hours(3);
        s.agents = Default::default();
        let done = run_path(&PathArgs {
            state: &s,
            wt: f.wt(),
            host: "h",
            decide: None,
            machine: None,
            data_dir: f.co.parent().unwrap(),
        })
        .await;
        assert!(!done.ok && done.text.contains("live host"), "{}", done.text);
    }

    #[tokio::test]
    async fn the_sweeps_retire_keeps_unverified_shells_and_their_trees() {
        // Even a stash decision cannot authorize closing an unverified holder.
        let f = fx();
        f.mark("agent:h/s/t-1");
        f.dirty();
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let (outcome, _) = guarded_panes(
            &f.plan(),
            f.wt(),
            Some(Decide::Stash),
            WAIT,
            &["p9".into()],
            &|| None,
            &Lease {
                host: &serving_host(&f, sock.clone()).0,
                tree: f.wt(),
                attempt: chrono::Utc::now(),
                marker: Some("agent:h/s/t-1"),
                owner: "",
                request: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
        assert!(calls.lock().unwrap().is_empty());
        assert!(f.wt.exists());
        // A refusal closes nothing: the pane and the tree are left alone.
        let f = fx();
        f.mark("agent:h/s/t-1");
        sh(&f.wt, &["checkout", "-q", "--detach"]);
        sh(&f.wt, &["commit", "-q", "--allow-empty", "-m", "no branch"]);
        let (sock, calls) = oc_fake(f.co.parent().unwrap());
        let (outcome, _) = guarded_panes(
            &no_hook(&f),
            f.wt(),
            Some(Decide::Stash),
            WAIT,
            &["p9".into()],
            &|| None,
            &Lease {
                host: &serving_host(&f, sock.clone()).0,
                tree: f.wt(),
                attempt: chrono::Utc::now(),
                marker: Some("agent:h/s/t-1"),
                owner: "",
                request: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
        assert!(calls.lock().unwrap().is_empty());
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn no_retire_hook_still_stops_on_changes_and_forces_only_after_delete() {
        let f = fx();
        f.dirty();
        let plan = no_hook(&f);
        assert!(matches!(
            guarded(&plan, f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Refused(_)
        ));
        assert!(f.wt.join("new.txt").exists());
        assert_eq!(
            guarded(&plan, f.wt(), Some(Decide::Delete), WAIT)
                .await
                .unwrap()
                .0,
            Outcome::Retired
        );
        assert!(!f.wt.exists());
    }

    /// `f`'s tree with a committed, initialized submodule `s` cloned from a sibling repository.
    fn with_submodule(f: &Fx) {
        let up = f.co.parent().unwrap().join("up");
        std::fs::create_dir(&up).unwrap();
        sh(&up, &["init", "-q", "-b", "main"]);
        sh(&up, &["commit", "-q", "--allow-empty", "-m", "up"]);
        let url = up.to_str().unwrap();
        sh(
            &f.wt,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                url,
                "s",
            ],
        );
        sh(&f.wt, &["commit", "-qm", "sub"]);
    }
    /// A second clone of `f.co` (its `origin`) beside it, as a gate host's own clone is.
    fn second_clone(f: &Fx) -> PathBuf {
        let root = f.co.parent().unwrap();
        sh(root, &["clone", "-q", f.co.to_str().unwrap(), "co2"]);
        root.join("co2")
    }
    /// A linked worktree of `clone` at `rel` under the temp root, detached at its HEAD.
    fn tree_of(clone: &Path, rel: &str) -> PathBuf {
        let p = clone.parent().unwrap().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        sh(
            clone,
            &["worktree", "add", "-q", "--detach", p.to_str().unwrap()],
        );
        p
    }
    fn knows(agent: &str) -> crate::state::State {
        let mut s = crate::state::State::default();
        s.spawned.insert(agent.into());
        s
    }

    /// Seed both the authority and its replica with the actual creation proofs.
    async fn proven_sweep_host(
        f: &Fx,
        agent: &str,
        trees: &[&Path],
    ) -> (crate::host::Host, crate::state::State) {
        let store = crate::store::Store::memory().unwrap();
        let (_, template) = spawned_in(f, agent);
        let mut records = Vec::new();
        for tree in trees {
            let tree = std::fs::canonicalize(tree).unwrap();
            let path = tree.to_str().unwrap();
            let gitdir = crate::scan::worktree_gitdir(path).unwrap();
            std::fs::write(gitdir.join(crate::scan::SPAWN_MARK), agent).unwrap();
            let mut record = template.clone();
            record.request.name = crate::spawn::short(agent).into();
            record.result_mut_for_test().unwrap().worktree = Some(path.into());
            wrote_spawn(&store, &record);
            records.push(record);
        }
        let hub = crate::hub::Hub::new(store).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap();
        });
        let (oc, _) = oc_fake(f.co.parent().unwrap());
        let (host, replica) = serving_host_of(f, oc, url);
        for record in &records {
            wrote_spawn(&replica, record);
        }
        let state = host.client.state().await.unwrap();
        for tree in trees {
            let path = std::fs::canonicalize(tree).unwrap();
            creation_proven(&state, "h", path.to_str().unwrap()).unwrap();
        }
        (host, state)
    }

    #[test]
    fn a_retire_asks_every_other_up_host_to_sweep() {
        let now = chrono::Utc::now();
        let mut s = crate::state::State::default();
        for (h, ago) in [("a", 0), ("b", 1), ("c", 10)] {
            s.hosts.insert(
                h.into(),
                crate::state::Host {
                    disk_free: 0,
                    disk_total: 0,
                    agents: 0,
                    machine: None,
                    disk: None,
                    repos: Vec::new(),
                    claude_untrusted: None,
                    commit: None,
                    behind_since: None,
                    ts: now - chrono::Duration::minutes(ago),
                    started: None,
                },
            );
        }
        let asked = |o| sweep_requests(&s, "agent:a/s/dv-1", "o/r", "a", now, o);
        assert!(asked(RetireOutcome::Kept).is_empty() && asked(RetireOutcome::Refused).is_empty());
        let got = asked(RetireOutcome::Retired);
        assert_eq!(
            got,
            [crate::event::TreesRequested {
                agent: "agent:a/s/dv-1".into(),
                host: "b".into(),
                repo: "o/r".into(),
            }],
            "not its own host, not a silent one"
        );
    }

    #[tokio::test]
    async fn a_sweep_takes_the_agents_tree_from_a_second_clone_and_keeps_a_held_one() {
        let f = fx();
        let co2 = second_clone(&f);
        // The live case: a compact-named gate tree under /tmp, a linked worktree of a second
        // clone; and one a process still works in.
        let gone = tree_of(&co2, "tmp/dv1050-check-1a2b3c4d");
        let held = tree_of(&co2, "tmp/dv-1050-held");
        let stranger = tree_of(&co2, "tmp/dv1051-check");
        let mut sleeper = Command::new("sleep")
            .arg("120")
            .current_dir(&held)
            .spawn()
            .unwrap();
        let agent = "agent:h/s/dv-1050";
        let (host, state) = proven_sweep_host(&f, agent, &[&gone, &held]).await;
        let clones = [f.co.clone(), co2.clone()];
        let candidates = extras(&state, &clones, "", agent);
        assert!(candidates.contains(&gone) && candidates.contains(&held));
        assert!(!candidates.contains(&stranger));
        let (ok, text) = sweep_host(&host, &state, &clones, agent).await;
        let still_running = sleeper.try_wait().unwrap().is_none();
        let _ = sleeper.kill();
        let _ = sleeper.wait();
        assert!(still_running, "sweep must never signal a worktree process");
        assert!(ok, "{text}");
        assert!(!gone.exists(), "{text}");
        assert!(held.exists() && stranger.exists(), "{text}");
        assert!(
            text.contains(&format!("worktrees taken: {}", gone.display())),
            "{text}"
        );
        assert!(
            text.contains(&format!("{} (", held.display()))
                && text.contains("no processes stopped and nothing removed"),
            "{text}"
        );
        let list = git(&co2, &["worktree", "list", "--porcelain"]).unwrap();
        assert!(!list.contains("dv1050-check"), "pruned: {list}");
    }

    #[tokio::test]
    async fn a_sweep_takes_a_tree_with_a_clean_pushed_submodule_and_keeps_one_with_work() {
        let f = fx();
        let co2 = second_clone(&f);
        let up = f.co.parent().unwrap().join("up");
        std::fs::create_dir(&up).unwrap();
        sh(&up, &["init", "-q", "-b", "main"]);
        sh(&up, &["commit", "-q", "--allow-empty", "-m", "up"]);
        let [clean, work, dirty] = [
            "tmp/dv1050-check-a",
            "tmp/dv1050-check-b",
            "tmp/dv1050-check-c",
        ]
        .map(|r| {
            let t = tree_of(&co2, r);
            let url = up.to_str().unwrap();
            sh(
                &t,
                &[
                    "-c",
                    "protocol.file.allow=always",
                    "submodule",
                    "add",
                    "-q",
                    url,
                    "s",
                ],
            );
            sh(&t, &["commit", "-qm", "sub"]);
            // Pushed: no commit of the tree's own is on no remote.
            let b = format!(
                "HEAD:refs/heads/{}",
                t.file_name().unwrap().to_str().unwrap()
            );
            sh(&t, &["push", "-q", "origin", &b]);
            t
        });
        let sub = work.join("s");
        sh(&sub, &["checkout", "-qb", "side"]);
        sh(&sub, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        sh(&sub, &["checkout", "-q", "-"]);
        // Uncommitted work inside the submodule.
        std::fs::write(dirty.join("s/wip.txt"), "wip\n").unwrap();
        let work_reason =
            repos_pushed(&work, false).expect_err("the submodule has an unpushed branch");
        let agent = "agent:h/s/dv-1050";
        let (host, state) = proven_sweep_host(&f, agent, &[&clean, &work, &dirty]).await;
        let candidates = extras(&state, std::slice::from_ref(&co2), "", agent);
        assert!(
            candidates.contains(&clean)
                && candidates.contains(&work)
                && candidates.contains(&dirty)
        );
        let (ok, text) = sweep_host(&host, &state, std::slice::from_ref(&co2), agent).await;
        assert!(ok, "{text}");
        assert_eq!(
            std::fs::read_to_string(dirty.join("s/wip.txt")).unwrap(),
            "wip\n"
        );
        assert!(
            text.contains(&format!("{} (", dirty.display())),
            "the dirty one is named with its reason: {text}"
        );
        assert!(!clean.exists(), "{text}");
        assert!(work.join("s").exists(), "{text}");
        assert!(text.contains(&format!("{} (", work.display())), "{text}");
        assert!(
            text.contains(&work_reason),
            "unpushed submodule reason: {text}"
        );
    }

    #[tokio::test]
    async fn a_sweep_that_cannot_list_a_clone_says_so_and_is_not_ok() {
        let d = tempfile::tempdir().unwrap();
        let s = knows("agent:a/s/dv-1050");
        let gone = d.path().join("moved-away");
        let (ok, text) = sweep(
            &s,
            std::slice::from_ref(&gone),
            "agent:a/s/dv-1050",
            &none_merged,
        )
        .await;
        assert!(!ok, "{text}");
        assert!(text.contains("not looked at"), "{text}");
    }

    fn no_hook(f: &Fx) -> Plan<'_> {
        Plan {
            script: None,
            ..f.plan()
        }
    }

    fn with_published_submodule(f: &Fx) {
        with_submodule(f);
        // The submodule checks below must not be pre-empted by an unpushed superproject commit.
        sh(&f.wt, &["update-ref", "refs/remotes/origin/feat", "HEAD"]);
    }

    #[tokio::test]
    async fn no_retire_hook_forces_past_clean_pushed_submodules_only() {
        let f = fx();
        with_published_submodule(&f);
        // git alone refuses any tree with an initialized submodule
        assert_eq!(
            guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Retired
        );
        assert!(!f.wt.exists());

        let f = fx();
        with_published_submodule(&f);
        let s = f.wt.join("s");
        sh(&s, &["checkout", "-qb", "side"]);
        sh(&s, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        sh(&s, &["checkout", "-q", "-"]);
        f.dirty();
        let e = guarded(&no_hook(&f), f.wt(), Some(Decide::Delete), WAIT)
            .await
            .unwrap_err();
        let e = format!("{e:#}");
        assert!(e.contains("on no remote") && e.contains("only here"), "{e}");
        assert!(f.wt.join("new.txt").exists());
    }

    #[tokio::test]
    async fn no_retire_hook_never_forces_past_a_commit_only_a_submodule_reflog_holds() {
        let f = fx();
        with_published_submodule(&f);
        let s = f.wt.join("s");
        sh(&s, &["checkout", "-q", "--detach"]);
        sh(&s, &["commit", "-q", "--allow-empty", "-m", "reflog only"]);
        sh(&s, &["checkout", "-q", "HEAD~1"]);
        // `AHEAD` counts reflogs: the per-submodule check alone refuses it.
        assert_eq!(submodules_pushed(&f.wt, false), Some(false));
        let e = guarded(&no_hook(&f), f.wt(), None, WAIT).await.unwrap_err();
        let e = format!("{e:#}");
        assert!(e.contains("only a reflog"), "{e}");
        assert!(
            e.contains("reflog only") && e.contains("reflog expire --expire-unreachable=now"),
            "names the commit and the way out: {e}"
        );
        assert!(!e.contains("--expire=now"), "{e}");
        assert!(f.wt.exists());
    }

    /// `f` with its submodule `s` checked out (detached) at a commit its remote has only under
    /// `refs/pull/7/head`, as a reviewer leaves a submodule PR's head.
    fn at_pr_head(f: &Fx) {
        with_published_submodule(f);
        let up = f.co.parent().unwrap().join("up");
        sh(&up, &["commit", "-q", "--allow-empty", "-m", "pr head"]);
        sh(&up, &["update-ref", "refs/pull/7/head", "HEAD"]);
        sh(&up, &["reset", "-q", "--hard", "HEAD~1"]);
        let s = f.wt.join("s");
        sh(&s, &["fetch", "-q", "origin", "pull/7/head"]);
        sh(&s, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
    }

    #[tokio::test]
    async fn a_reviewers_submodule_at_a_pushed_pr_head_is_no_work() {
        for script in [Some("x.sh"), None] {
            let f = fx();
            at_pr_head(&f);
            let plan = Plan {
                script,
                reviewer: true,
                ..f.plan()
            };
            assert_eq!(
                guarded(&plan, f.wt(), None, WAIT).await.unwrap().0,
                Outcome::Retired,
                "{script:?}"
            );
            assert!(!f.wt.exists());
        }

        // the same change in a non-reviewer's tree still refuses
        let f = fx();
        at_pr_head(&f);
        let Outcome::Refused(why) = guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0 else {
            panic!("not refused")
        };
        assert!(why.contains(" M s — work"), "{why}");
        assert!(f.wt.exists());

        // a reviewer's real file edit still refuses
        let f = fx();
        at_pr_head(&f);
        f.dirty();
        let plan = Plan {
            reviewer: true,
            ..f.plan()
        };
        let Outcome::Refused(why) = guarded(&plan, f.wt(), None, WAIT).await.unwrap().0 else {
            panic!("not refused")
        };
        assert!(why.contains("a.txt — work"), "{why}");
        assert!(!why.contains(" s —"), "{why}");

        // a reviewer's submodule at a commit no remote has still refuses
        let f = fx();
        at_pr_head(&f);
        sh(
            &f.wt.join("s"),
            &["commit", "-q", "--allow-empty", "-m", "local"],
        );
        let plan = Plan {
            reviewer: true,
            ..f.plan()
        };
        let Outcome::Refused(why) = guarded(&plan, f.wt(), None, WAIT).await.unwrap().0 else {
            panic!("not refused")
        };
        assert!(why.contains(" M s — work"), "{why}");

        // a reviewer's submodule with work beside the PR head still refuses, hook or none:
        // commits on a side branch, an untracked file
        for script in [Some("x.sh"), None] {
            for side in [true, false] {
                let f = fx();
                at_pr_head(&f);
                let s = f.wt.join("s");
                if side {
                    sh(&s, &["checkout", "-qb", "side"]);
                    sh(&s, &["commit", "-q", "--allow-empty", "-m", "only here"]);
                    sh(&s, &["checkout", "-q", "--detach", "HEAD~1"]);
                } else {
                    std::fs::write(s.join("x.txt"), "work\n").unwrap();
                }
                let plan = Plan {
                    script,
                    reviewer: true,
                    ..f.plan()
                };
                let Outcome::Refused(why) = guarded(&plan, f.wt(), None, WAIT).await.unwrap().0
                else {
                    panic!("not refused: {script:?} side={side}")
                };
                assert!(why.contains(" M s — work"), "{why}");
                assert!(f.wt.exists());
            }
        }

        // a reviewer's submodule whose remote cannot be asked still refuses
        let f = fx();
        at_pr_head(&f);
        let s = f.wt.join("s");
        sh(&s, &["remote", "set-url", "origin", "/nonexistent/up"]);
        let plan = Plan {
            reviewer: true,
            ..f.plan()
        };
        let Outcome::Refused(why) = guarded(&plan, f.wt(), None, WAIT).await.unwrap().0 else {
            panic!("not refused")
        };
        assert!(why.contains(" M s — work"), "{why}");
    }

    #[tokio::test]
    async fn no_retire_hook_refuses_a_locked_tree_and_commits_on_no_branch() {
        let f = fx();
        sh(&f.co, &["worktree", "lock", f.wt()]);
        f.dirty();
        let e = guarded(&no_hook(&f), f.wt(), Some(Decide::Delete), WAIT)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("locked"), "{e:#}");
        assert!(f.wt.join("new.txt").exists());

        let f = fx();
        sh(&f.wt, &["checkout", "-q", "--detach"]);
        sh(&f.wt, &["commit", "-q", "--allow-empty", "-m", "detached"]);
        let Outcome::Refused(why) = guarded(&no_hook(&f), f.wt(), Some(Decide::Delete), WAIT)
            .await
            .unwrap()
            .0
        else {
            panic!("not refused")
        };
        assert!(why.contains("commits on no branch"), "{why}");
        assert!(f.wt.exists());
    }

    #[tokio::test]
    async fn keep_removes_nothing_and_runs_no_hook() {
        let f = fx();
        f.dirty();
        assert_eq!(
            guarded(&f.plan(), f.wt(), Some(Decide::Keep), WAIT)
                .await
                .unwrap()
                .0,
            Outcome::Kept
        );
        assert_eq!(f.read("hook-args"), "");
        assert!(f.wt.join("new.txt").exists());
    }

    #[tokio::test]
    async fn delete_tells_the_hook_the_dirt_was_accepted() {
        let f = fx();
        f.dirty();
        assert_eq!(
            guarded(&f.plan(), f.wt(), Some(Decide::Delete), WAIT)
                .await
                .unwrap()
                .0,
            Outcome::Retired
        );
        assert_eq!(
            f.read("hook-args").trim(),
            format!("{} --decide=delete", f.wt())
        );
    }

    #[tokio::test]
    async fn stash_writes_a_patch_that_applies_back_before_the_hook_runs() {
        let f = fx();
        f.dirty();
        std::fs::write(f.wt.join("bin.dat"), [0u8, 1, 0, 255]).unwrap();
        assert!(matches!(
            guarded(&f.plan(), f.wt(), Some(Decide::Stash), WAIT)
                .await
                .unwrap()
                .0,
            Outcome::Stashed(_)
        ));
        assert_eq!(
            f.read("hook-args").trim(),
            format!("{} --decide=delete", f.wt())
        );
        let p: Vec<PathBuf> = std::fs::read_dir(&f.patches)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(p.len(), 1);
        assert!(
            p[0].file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("feat-")
        );
        sh(&f.co, &["switch", "-q", "feat"]);
        sh(&f.co, &["apply", p[0].to_str().unwrap()]);
        assert_eq!(
            std::fs::read_to_string(f.co.join("a.txt")).unwrap(),
            "edited, nowhere else\n"
        );
        assert_eq!(
            std::fs::read(f.co.join("bin.dat")).unwrap(),
            vec![0u8, 1, 0, 255]
        );
    }

    #[tokio::test]
    async fn stash_refuses_what_a_patch_cannot_carry_and_removes_nothing() {
        let f = fx();
        sh(&f.wt, &["init", "-q", "nested"]);
        std::fs::write(f.wt.join("nested/w.txt"), "w\n").unwrap();
        let Outcome::Refused(why) = guarded(&f.plan(), f.wt(), Some(Decide::Stash), WAIT)
            .await
            .unwrap()
            .0
        else {
            panic!("not refused")
        };
        assert!(why.contains("nested/"), "{why}");
        assert!(!f.patches.exists());
        assert_eq!(f.read("hook-args"), "");
    }

    #[tokio::test]
    async fn a_status_git_cannot_read_is_refused_never_clean() {
        let f = fx();
        let gd = git(&f.wt, &["rev-parse", "--absolute-git-dir"]).unwrap();
        std::fs::write(Path::new(gd.trim()).join("index"), "junk").unwrap();
        let Outcome::Refused(why) = guarded(&f.plan(), f.wt(), Some(Decide::Delete), WAIT)
            .await
            .unwrap()
            .0
        else {
            panic!("not refused")
        };
        assert!(why.contains("could not be read"), "{why}");
        assert_eq!(f.read("hook-args"), "");
    }

    #[tokio::test]
    async fn two_retires_of_one_tree_one_removes_it_and_the_other_finds_it_gone() {
        let f = fx_hook("sleep 1");
        let (p1, p2) = (f.plan(), f.plan());
        let both = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                guarded(&p1, f.wt(), None, WAIT),
                guarded(&p2, f.wt(), None, WAIT)
            )
        })
        .await
        .expect("a retire hung");
        let mut got = vec![both.0.unwrap().0, both.1.unwrap().0];
        got.sort_by_key(|o| format!("{o:?}"));
        assert_eq!(got, vec![Outcome::Gone, Outcome::Retired]);
        assert_eq!(f.read("hook-args").lines().count(), 1, "the hook ran twice");
    }

    #[tokio::test]
    async fn a_hook_child_left_running_with_the_inherited_fd_does_not_keep_the_lock() {
        // The fd is the held open file; unlocking it (Held's drop) releases the flock for every
        // process sharing it, so a background child the hook leaves behind holds nothing.
        let f = fx_hook("sleep 5 &");
        assert_eq!(
            guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Retired
        );
        let common = f.co.join(".git");
        lock_file(&common.join(REPO_LOCK), Duration::ZERO, "test")
            .await
            .expect("the repository lock is still held");
    }

    #[tokio::test]
    async fn stash_keeps_bytes_that_are_not_utf8_and_ignores_colour_and_prefix_config() {
        let f = fx();
        sh(&f.co, &["config", "color.ui", "always"]);
        sh(&f.co, &["config", "diff.noprefix", "true"]);
        let latin1 = b"caf\xe9, na\xefve\n".to_vec();
        std::fs::write(f.wt.join("a.txt"), &latin1).unwrap();
        std::fs::write(f.wt.join("l1.txt"), &latin1).unwrap();
        assert!(matches!(
            guarded(&f.plan(), f.wt(), Some(Decide::Stash), WAIT)
                .await
                .unwrap()
                .0,
            Outcome::Stashed(_)
        ));
        let p = std::fs::read_dir(&f.patches)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        sh(&f.co, &["switch", "-q", "feat"]);
        sh(&f.co, &["apply", p.to_str().unwrap()]);
        assert_eq!(std::fs::read(f.co.join("a.txt")).unwrap(), latin1);
        assert_eq!(std::fs::read(f.co.join("l1.txt")).unwrap(), latin1);
    }

    #[tokio::test]
    async fn a_tree_already_gone_runs_no_hook() {
        let f = fx();
        sh(&f.co, &["worktree", "remove", f.wt()]);
        assert_eq!(
            guarded(&f.plan(), f.wt(), None, WAIT).await.unwrap().0,
            Outcome::Gone
        );
        assert_eq!(f.read("hook-args"), "");
    }

    #[tokio::test]
    async fn a_retire_takes_the_claude_leftovers_the_plan_names() {
        let f = fx();
        let root = f.co.parent().unwrap();
        let name = crate::transcripts::encode(&crate::scan::real(f.wt()));
        let folders = [
            root.join("cc/projects").join(&name),
            root.join("scratch").join(&name),
        ];
        for d in &folders {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("s.jsonl"), "x".repeat(64)).unwrap();
        }
        let plan = Plan {
            transcripts: &folders,
            ..f.plan()
        };
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        for d in &folders {
            assert!(!d.exists(), "{} still there", d.display());
        }
        assert_eq!(clean.transcripts_freed, 128);
        let t = clean.text();
        assert!(t.contains("transcripts freed"), "{t}");
    }

    #[tokio::test]
    async fn a_retire_keeps_a_leftover_whose_name_also_encodes_a_live_path() {
        let f = fx();
        let root = f.co.parent().unwrap();
        // `-…-a-b` also encodes `<root>/a-b` — a live checkout, say the main one the name
        // resolves to while its `a/b` branch worktree is gone.
        std::fs::create_dir(root.join("a-b")).unwrap();
        let folder = root
            .join("cc/projects")
            .join(crate::transcripts::encode(&crate::scan::real(
                &root.join("a/b").to_string_lossy(),
            )));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("s.jsonl"), "x".repeat(64)).unwrap();
        let plan = Plan {
            transcripts: std::slice::from_ref(&folder),
            ..f.plan()
        };
        let (outcome, clean) = guarded(&plan, f.wt(), None, WAIT).await.unwrap();
        assert_eq!(outcome, Outcome::Retired);
        assert!(folder.is_dir(), "a decoding still lives: kept");
        assert_eq!(clean.transcripts_freed, 0);
    }

    #[test]
    fn checkout_for_takes_the_connected_one_else_only_a_checkout_of_the_same_repo() {
        let f = fx();
        sh(
            &f.co,
            &["remote", "add", "origin", "git@github.com:o/r.git"],
        );
        let other = PathBuf::from("/elsewhere");
        assert_eq!(
            checkout_for("o/r", Some(other.clone()), Some(f.co.clone())).unwrap(),
            other
        );
        assert_eq!(checkout_for("o/r", None, Some(f.co.clone())).unwrap(), f.co);
        let e = checkout_for("o/other", None, Some(f.co.clone()))
            .unwrap_err()
            .to_string();
        assert!(e.contains("not a checkout of o/other"), "{e}");
        assert!(checkout_for("o/r", None, None).is_err());
    }

    #[test]
    fn patches_dir_is_absolute_home_relative_or_the_data_dir() {
        let (home, data) = (Path::new("/h"), Path::new("/d"));
        assert_eq!(
            patches_dir(None, Some(home), data).unwrap(),
            PathBuf::from("/d/retired-patches")
        );
        assert_eq!(
            patches_dir(Some("~/p"), Some(home), data).unwrap(),
            PathBuf::from("/h/p")
        );
        assert_eq!(
            patches_dir(Some("/abs"), Some(home), data).unwrap(),
            PathBuf::from("/abs")
        );
        assert!(patches_dir(Some("rel"), Some(home), data).is_err());
        assert!(patches_dir(Some("~/p"), None, data).is_err());
    }

    #[test]
    fn pane_step_closes_an_up_agents_pane_and_refuses_when_it_cannot() {
        let s = crate::opencode::Oc::new("http://127.0.0.1:1", "test", "s");
        assert!(
            pane_step(false, None, None).unwrap().is_none(),
            "an agent that is down needs nothing"
        );
        assert_eq!(
            pane_step(true, Some("ses_p1"), Some(&s))
                .unwrap()
                .map(|(id, _)| id),
            Some("ses_p1")
        );
        assert!(
            pane_step(true, Some("ses_p1"), None)
                .err()
                .unwrap()
                .contains("no OpenCode client")
        );
        assert!(
            pane_step(true, None, Some(&s))
                .err()
                .unwrap()
                .contains("no session")
        );
    }

    /// STEER (c) of #449: retire takes the owner's `run --detach` group by pgid and its
    /// other marked strays by identity — and leaves an unmarked process standing.
    #[cfg(unix)]
    #[tokio::test]
    async fn detached_groups_and_marked_strays_are_only_reported() {
        use std::os::unix::process::CommandExt;
        let spawn_sleep = |arg: &str| {
            std::process::Command::new("sleep")
                .arg(arg)
                .process_group(0)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap()
        };
        let mut leader = spawn_sleep("30"); // the recorded `run --detach` leader
        let mut unmarked = spawn_sleep("30"); // nobody's — stands
        let leader_pid = leader.id();
        // The marked stray, double-forked as a real leaked process is: reparented to
        // init, its cwd a tree the agent's spawn recorded — an inherited job mark outside
        // the recorded group signals only where the agent ran.
        let wt = tempfile::tempdir().unwrap();
        let out = std::process::Command::new("sh")
            .args(["-c", "nohup sleep 30 >/dev/null 2>&1 & echo $!"])
            .current_dir(wt.path())
            .output()
            .unwrap();
        let stray_pid: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let procs = tokio::task::spawn_blocking(crate::scan::Procs::read)
            .await
            .unwrap();
        let started = procs
            .0
            .get(&leader_pid)
            .and_then(|p| p.started)
            .expect("leader in the table");
        let mut s = crate::state::State::default();
        s.detached.insert(
            format!("h:{leader_pid}"),
            crate::state::Detached {
                host: "h".into(),
                pid: leader_pid,
                agent: "agent:h/s/r-1".into(),
                cmd: Some("sleep 30".into()),
                started,
                since: chrono::Utc::now(),
            },
        );
        // The stray's cwd is a tree the agent ran in: its spawn's result records it.
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(
                serde_json::from_value(serde_json::json!({
                    "name": "r-1", "agent": "agent:h/s/r-1", "host": "h", "session": "s",
                    "repo": "o/r", "branch": "b", "profile": "p", "brief": "x", "why": "t"
                }))
                .unwrap(),
                "agent:h/s/lead".into(),
                "p".into(),
                chrono::Utc::now(),
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    detail: None,
                    agent: "agent:h/s/r-1".into(),
                    ok: true,
                    pane: None,
                    worktree: Some(wt.path().to_string_lossy().into_owned()),
                    error: None,
                }),
                Some(chrono::Utc::now()),
            ),
        );
        // The leader and the marked stray read `AGENT_FLEET_JOB` of the agent: the record
        // is honored only while the leader's env carries it.
        let env = move |pid| {
            (pid == stray_pid || pid == leader_pid).then_some(crate::scan::Marks {
                agent: Some("agent:h/s/r-1".into()),
                pane: None,
            })
        };
        let notes = stop_detached_in(&s, "h", "agent:h/s/r-1", &env).await;
        assert!(
            notes
                .iter()
                .any(|n| n.contains("automatic process stopping is disabled")),
            "{notes:?}"
        );
        assert!(crate::scan::alive(leader_pid));
        assert!(crate::scan::alive(stray_pid));
        assert!(crate::scan::alive(unmarked.id()));
        let _ = leader.kill();
        let _ = leader.wait();
        // Only the test cleans up its own detached child.
        unsafe { libc::kill(stray_pid as i32, libc::SIGKILL) };
        let _ = unmarked.kill();
        let _ = unmarked.wait();
    }
}
