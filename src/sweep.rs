//! Disk cleanup inside the host process (#424): extra worktrees and per-agent cargo targets an
//! agent leaves behind, reaped when it retires, and the ones no living agent owns, swept under
//! disk pressure and once a day. Every removal is proven first: nothing open in it, a clean
//! tree, HEAD on a remote ref; what fails a proof is kept and named. The one exception is a
//! connected repo's own `[sweep] clean` (#430): the repo vouches for its argv, the sweep only
//! runs it under pressure, at most once an interval, and reports what it did.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use crate::presence::Life;
use crate::scan::Probe;
use crate::state::State;

const FILE: &str = "agent-trees.json";
/// The shortest gap between two sweeps that disk pressure triggers.
const PRESSURE_EVERY: Duration = Duration::from_secs(30 * 60);
pub(crate) const DAILY: Duration = Duration::from_secs(24 * 3600);
/// An orphan tree must be untouched this long.
const TREE_IDLE: Duration = Duration::from_secs(6 * 3600);
/// An orphan cargo target must be older than this.
const TARGET_IDLE: Duration = Duration::from_secs(3600);
const UV_LIMIT: Duration = Duration::from_secs(120);
const TARGET_PREFIX: &str = "agent-fleet-target-";

/// Finds who has something under a path open. A plain `fn` so the host's scan future stays
/// `Send` (a generic async closure there is not).
pub type Prober =
    for<'a> fn(&'a Path) -> Pin<Box<dyn Future<Output = Result<Probe, String>> + Send + 'a>>;

/// Whether `sha` is the head of a merged or closed PR of the repository checked out at the
/// given tree: GitHub keeps that commit whatever became of its branch. `Err` when it could not
/// be asked. A plain `fn`, like `Prober`, so a test answers without `gh`.
pub type PrHead = for<'a> fn(
    &'a Path,
    &'a str,
) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>>;

pub fn real_probe(p: &Path) -> Pin<Box<dyn Future<Output = Result<Probe, String>> + Send + '_>> {
    Box::pin(crate::scan::open_in(p))
}

/// The extra trees (git toplevels other than the agent's own worktree) each agent's processes
/// have run in, by agent id.
pub type Attribution = BTreeMap<String, BTreeSet<String>>;

/// What `save` wrote; none, or unreadable (moved aside and logged), is empty.
pub fn load(dir: &Path) -> Attribution {
    let file = dir.join(FILE);
    let text = match std::fs::read_to_string(&file) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Attribution::new(),
        r => r.map_err(anyhow::Error::from),
    };
    text.and_then(|t| Ok(serde_json::from_str(&t)?))
        .unwrap_or_else(|e| {
            let bad = dir.join(format!("{FILE}.bad-{}", chrono::Utc::now().timestamp()));
            let kept = std::fs::rename(&file, &bad).map_or_else(
                |r| format!("not moved aside: {r}"),
                |()| format!("moved to {}", bad.display()),
            );
            eprintln!(
                "agent-fleet host: {} unreadable ({kept}): {e}",
                file.display()
            );
            Attribution::new()
        })
}

pub fn save(dir: &Path, a: &Attribution) -> anyhow::Result<()> {
    let tmp = dir.join(format!(".{FILE}.tmp"));
    let mut f = std::fs::File::create(&tmp)?;
    std::io::Write::write_all(&mut f, &serde_json::to_vec_pretty(a)?)?;
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(FILE))?;
    Ok(())
}

/// Whether `path` is a linked worktree: its `.git` is a file pointing into `<repo>/.git/worktrees`
/// (a submodule's points into `modules`, a bare layout's primary tree has a directory).
pub fn is_linked(path: &Path) -> bool {
    std::fs::read_to_string(path.join(".git"))
        .is_ok_and(|t| t.trim_start().starts_with("gitdir:") && t.contains("/worktrees/"))
}

/// Note `toplevels` (the git toplevels of one agent's process cwds) against `agent`: every
/// linked worktree (`.git` is a file) that is not its `own` tree. Returns whether anything new
/// was recorded.
pub fn record(a: &mut Attribution, agent: &str, own: Option<&str>, toplevels: &[String]) -> bool {
    let mut new = false;
    for t in toplevels {
        if Some(t.as_str()) != own && is_linked(Path::new(t)) {
            new |= a.entry(agent.to_string()).or_default().insert(t.clone());
        }
    }
    new
}

/// When `tree`'s git admin dir says it was made: its birth time, else the mtime of
/// `commondir` — a file git writes once at creation and never touches again; the dir's own
/// mtime shifts as files land beside it and proves nothing. `None` when neither reads.
pub fn made_at(tree: &str) -> Option<SystemTime> {
    let gd = crate::scan::worktree_gitdir(tree)?;
    std::fs::metadata(&gd).ok()?.created().ok().or_else(|| {
        std::fs::metadata(gd.join("commondir"))
            .ok()?
            .modified()
            .ok()
    })
}

/// The stretch `agent` was last up: `agents.since`..`now` while it is, else its latest answered
/// spawn's landing..its `gone`. `None` while nothing proves it was ever up, or with no down
/// on record.
fn up_since(
    s: &State,
    agent: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)> {
    let (up, down) = match s.agents.get(agent) {
        Some(a) => (a.since, now),
        None => {
            let up = s
                .spawns
                .values()
                .filter(|sp| sp.request.agent == agent)
                .filter_map(|sp| {
                    sp.answered()
                        .or(sp.result().filter(|r| r.ok).map(|_| sp.since))
                })
                .max()?;
            // No down on record (forgotten, or a host restart lost it): nothing bounds the
            // stretch, so nothing proves it (#502).
            (up, s.agents.away_since(agent)?)
        }
    };
    (up <= down).then_some((up, down))
}

/// Whether `made_at` puts `tree`'s creation inside `agent`'s last up stretch (#442): the
/// proof every marker and every unmarked record needs — a tree an agent merely `cd`'d into,
/// or one made before it was up, is nobody's.
pub fn made_while_up(
    s: &State,
    agent: &str,
    tree: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let Some(made) = made_at(tree).map(chrono::DateTime::<chrono::Utc>::from) else {
        return false;
    };
    let Some((up, down)) = up_since(s, agent, now) else {
        return false;
    };
    up <= made && made <= down
}

/// `agent` holds a standing-lead role: leads retire only with `--replace-lead`, so nothing
/// is ever attributed or marked for one.
fn is_lead(s: &State, agent: &str) -> bool {
    matches!(
        s.roles.get(agent).map(|r| r.level),
        Some(crate::event::Level::DomainLead | crate::event::Level::RootCoordinator)
    )
}

/// Whether the marker may be written for `agent` on `tree` (#442): `made_while_up` proves
/// the tree was created while the agent was up, and never for a lead.
pub fn markable(s: &State, agent: &str, tree: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    !is_lead(s, agent) && made_while_up(s, agent, tree, now)
}

/// The one agent of `host` a still-unmarked linked worktree of a connected repo belongs to
/// (#442): its directory or branch `named_for` exactly one of the host's agents — two
/// claimants make it nobody's, and a lead never claims — and `made_while_up` proves it.
/// The caller then attributes and `mark`s it.
pub fn claim(
    s: &State,
    host: &str,
    tree: &str,
    branch: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<String> {
    let dir = Path::new(tree).file_name()?.to_str()?;
    let mut ids: BTreeSet<&str> = BTreeSet::new();
    ids.extend(s.agents.keys().map(String::as_str));
    ids.extend(s.agents.away_ids().map(String::as_str));
    ids.extend(s.spawns.values().map(|sp| sp.request.agent.as_str()));
    let mut claimant = None;
    for id in ids
        .into_iter()
        .filter(|id| crate::state::agent_host(id) == Some(host))
        .filter(|id| !is_lead(s, id))
    {
        let Some(name) = crate::cache::name_of(id) else {
            continue;
        };
        if crate::scan::named_for(dir, name)
            || branch.is_some_and(|b| crate::scan::named_for(b, name))
        {
            match claimant {
                None => claimant = Some(id),
                Some(c) if c == id => {}
                Some(_) => return None,
            }
        }
    }
    let agent = claimant?;
    markable(s, agent, tree, now).then(|| agent.to_string())
}

/// The fleet marker `spawn` writes, here naming the agent `claim` or a cwd sighting attributed
/// the extra tree to: `retire --worktree`, the dead-tree sweep and every later path then treat
/// it as the fleet's (#442).
pub fn mark(tree: &str, agent: &str) {
    if let Some(gd) = crate::scan::worktree_gitdir(tree) {
        let _ = std::fs::write(gd.join(crate::scan::SPAWN_MARK), agent);
    }
}

/// The git toplevel of `cwd`, canonical; none outside a repository.
pub async fn toplevel(cwd: &str) -> Option<String> {
    let t = git(Path::new(cwd), &["rev-parse", "--show-toplevel"])
        .await
        .ok()?;
    Some(crate::scan::real(t.trim()))
}

/// The linked worktrees `git worktree list` names for the repository at `repo`.
pub async fn linked_trees(repo: &str) -> Vec<PathBuf> {
    let list = match git(Path::new(repo), &["worktree", "list", "--porcelain"]).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("agent-fleet host: disk sweep skipped {repo}: {e}");
            return Vec::new();
        }
    };
    list.lines()
        .filter_map(|l| l.strip_prefix("worktree "))
        .map(PathBuf::from)
        .filter(|p| is_linked(p))
        .collect()
}

/// An agent that is gone for good: not up, no spawn in flight, and either a successful retire
/// newer than its latest spawn, or it has a down on record, is `Life::Gone` and its spawn is
/// answered.
pub fn retired(s: &State, agent: &str) -> bool {
    retired_at(s, agent, chrono::Utc::now())
}

fn retired_at(s: &State, agent: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    // Any request still open under the id, not only the latest, may bring it back (#534).
    if crate::cache::in_use(s, agent) {
        return false;
    }
    match s.life(agent, now) {
        Life::Retired => true,
        // Gone with its spawn answered: closed. A tree nobody spawned is nobody's, and with no
        // down on record nothing says a pane ever held it: deletion needs that proof.
        Life::Gone { .. } => {
            s.agents.away_since(agent).is_some()
                && crate::spawn::find_spawn(s, agent).is_some_and(|sp| sp.result().is_some())
        }
        Life::Unknown | Life::Requested { .. } | Life::Up | Life::Down { .. } => false,
    }
}

const LAST: &str = "sweep-last.json";

/// When a sweep is due: disk pressure, or a retire whose trees have since had time to go idle,
/// at most every 30 minutes each; else once a day. The times are kept in a file, so a restarting host does not
/// sweep on every start.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct Schedule {
    pressure: Option<i64>,
    daily: Option<i64>,
    /// The last sweep a retire started (#226).
    #[serde(default)]
    retire: Option<i64>,
    /// The last sweep's removals and GB freed, as its notice told them (#428).
    #[serde(default)]
    report: Option<String>,
    /// The last time the connected repos' own `[sweep] clean` commands ran (#430).
    #[serde(default)]
    clean: Option<i64>,
    /// The last repo-clean pass's report, kept beside `report` (#430).
    #[serde(default)]
    clean_report: Option<String>,
}

impl Schedule {
    pub fn load(dir: &Path) -> Self {
        std::fs::read_to_string(dir.join(LAST))
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or_default()
    }

    fn save(&self, dir: &Path) {
        let tmp = dir.join(format!(".{LAST}.tmp"));
        let wrote = serde_json::to_vec(self)
            .map_err(anyhow::Error::from)
            .and_then(|b| Ok(std::fs::write(&tmp, b)?))
            .and_then(|()| Ok(std::fs::rename(&tmp, dir.join(LAST))?));
        if let Err(e) = wrote {
            eprintln!("agent-fleet host: {LAST}: {e:#}");
        }
    }

    /// Keep the last sweep's report in the file.
    pub fn note(&mut self, report: String, dir: &Path) {
        self.report = Some(report);
        self.save(dir);
    }

    /// Keep the last repo-clean pass's report beside it.
    pub fn note_clean(&mut self, report: String, dir: &Path) {
        self.clean_report = Some(report);
        self.save(dir);
    }

    /// Whether a sweep is due at `now` (epoch seconds); the claim is saved under `dir`.
    /// `asked`: `agent-fleet sweep` asked for one now, which waits for no timer (#226).
    /// `every`: the machine's `[sweep] every`, the regular sweep's interval.
    pub fn due(
        &mut self,
        disk_pressure: bool,
        retired: Option<i64>,
        asked: bool,
        every: Duration,
        now: i64,
        dir: &Path,
    ) -> Option<&'static str> {
        let past = |t: Option<i64>, d: Duration| t.is_none_or(|t| now - t >= d.as_secs() as i64);
        // A retired agent's trees pass the idle proof `TREE_IDLE` after its retire: one sweep
        // is due then, unless one already ran since (every sweep sets `daily`; #226).
        let ripe = retired.map(|r| r + TREE_IDLE.as_secs() as i64);
        let unswept = ripe.is_some_and(|r| now >= r && self.daily.is_none_or(|d| d < r));
        let why = if asked {
            "asked"
        } else if disk_pressure && past(self.pressure, PRESSURE_EVERY) {
            self.pressure = Some(now);
            "disk pressure"
        } else if unswept && past(self.retire, PRESSURE_EVERY) {
            self.retire = Some(now);
            "retire"
        } else if past(self.daily, every) {
            "interval"
        } else {
            return None;
        };
        self.daily = Some(now);
        self.save(dir);
        Some(why)
    }

    /// Whether the repos' own `[sweep] clean` commands run at `now` (#430): only under disk
    /// pressure, at most once a pressure interval. The claim is saved like `due`'s, so a host
    /// restart does not rerun them.
    pub fn clean_due(&mut self, disk_pressure: bool, now: i64, dir: &Path) -> bool {
        let stale = self
            .clean
            .is_none_or(|t| now - t >= PRESSURE_EVERY.as_secs() as i64);
        if !(disk_pressure && stale) {
            return false;
        }
        self.clean = Some(now);
        self.save(dir);
        true
    }
}

/// What a reap or sweep did, for the log and the tell.
#[derive(Default, Debug)]
pub struct Report {
    pub freed: u64,
    pub removed: Vec<String>,
    /// `(path, bytes, why)` of what a proof refused.
    pub kept: Vec<(String, u64, String)>,
    /// Each repo's own `[sweep] clean`: `<repo>: <status>, freed <n> GB` (#430).
    pub ran: Vec<String>,
    /// Claude Code transcript leftovers the sweep took: folder count and bytes (#443).
    pub transcripts: crate::transcripts::Swept,
    /// The fleet's filesystems under the floor, `<root>: <n> GB free` (#515); said, not news.
    pub short: Vec<String>,
}

impl Report {
    pub fn empty(&self) -> bool {
        self.removed.is_empty()
            && self.kept.is_empty()
            && self.ran.is_empty()
            && self.transcripts.count == 0
    }

    /// This report for a tell: each `kept` line only once per path and reason (`told` holds
    /// the keys already said), so a sweep every few hours does not repeat an unchanged one;
    /// removals and the rest stay. Also returns the keys of the kept lines it says.
    pub fn untold(&self, told: &HashSet<String>) -> (Report, Vec<String>) {
        let key = |p: &str, w: &str| format!("kept {p} {w}");
        let kept: Vec<_> = self
            .kept
            .iter()
            .filter(|(p, _, w)| !told.contains(&key(p, w)))
            .cloned()
            .collect();
        let fresh = kept.iter().map(|(p, _, w)| key(p, w)).collect();
        let r = Report {
            freed: self.freed,
            removed: self.removed.clone(),
            kept,
            ran: self.ran.clone(),
            transcripts: self.transcripts.clone(),
            short: self.short.clone(),
        };
        (r, fresh)
    }

    pub fn text(&self, why: &str) -> String {
        let mut t = format!(
            "disk sweep ({why}): freed {:.1} GB",
            self.freed as f64 / 1e9
        );
        for r in &self.removed {
            t.push_str(&format!("\nremoved {r}"));
        }
        for (p, b, w) in &self.kept {
            t.push_str(&format!("\nkept {p} ({:.1} GB): {w}", *b as f64 / 1e9));
        }
        for r in &self.ran {
            t.push_str(&format!("\nclean {r}"));
        }
        for s in &self.short {
            t.push_str(&format!("\nshort: {s}"));
        }
        if self.transcripts.count > 0 {
            t.push_str(&format!(
                "\ntranscripts removed: {} ({})",
                self.transcripts.count,
                crate::scan::bytes(self.transcripts.bytes)
            ));
        }
        t
    }
}

/// `git -C dir`, pinned like retire's: no fsmonitor command, no hooks, no inherited index —
/// a checkout's config is not trusted input.
pub(crate) async fn git(dir: &Path, args: &[&str]) -> Result<String, String> {
    let out = tokio::process::Command::new("git")
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .await
        .map_err(|e| format!("git: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// The newest mtime among the tree root, its `.git` file and its gitdir's HEAD, index and reflog:
/// a commit, checkout or `git add` touches those, though not the root.
fn newest_touch(tree: &Path) -> Option<SystemTime> {
    let mut files = vec![tree.to_path_buf(), tree.join(".git")];
    if let Ok(t) = std::fs::read_to_string(tree.join(".git"))
        && let Some(dir) = t.trim().strip_prefix("gitdir:")
    {
        let dir = PathBuf::from(dir.trim());
        files.extend(["HEAD", "index", "logs/HEAD"].map(|f| dir.join(f)));
    }
    files
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok()?.modified().ok())
        .max()
}

/// Whether `tree` may go: the HEAD it vetted, or `Err(reason)` to keep it. `idle` is the age it
/// must have reached.
pub async fn judge(
    tree: &Path,
    probe: Prober,
    idle: Option<Duration>,
    pr_head: PrHead,
) -> Result<String, String> {
    if let Some(idle) = idle {
        let touched = newest_touch(tree).ok_or("unproven: no mtime")?;
        if touched.elapsed().unwrap_or_default() < idle {
            return Err("too new".into());
        }
    }
    let p = probe(tree).await.map_err(|e| format!("unproven: {e}"))?;
    if !p.holders.is_empty() {
        return Err("in use".into());
    }
    // A rebase or bisect stopped in it is someone's state, though the tree reads clean.
    let gitdir = crate::scan::worktree_gitdir(&tree.to_string_lossy());
    if gitdir.is_some_and(|g| {
        ["rebase-merge", "rebase-apply", "BISECT_LOG"]
            .iter()
            .any(|f| g.join(f).exists())
    }) {
        return Err("a rebase or bisect in progress".into());
    }
    if !git(tree, &["status", "--porcelain"])
        .await?
        .trim()
        .is_empty()
    {
        return Err("dirty".into());
    }
    let tip = git(tree, &["rev-parse", "HEAD"]).await?.trim().to_string();
    if git(tree, &["branch", "-r", "--contains", &tip])
        .await?
        .trim()
        .is_empty()
    {
        // A squash-merged PR's head is on no remote branch once its branch is deleted, but
        // GitHub keeps it under the PR: no work is lost.
        match pr_head(tree, &tip).await {
            Ok(true) => {}
            Ok(false) => return Err("unpushed".into()),
            Err(e) => return Err(format!("unpushed; PR lookup failed: {e}")),
        }
    }
    if crate::retire::submodules_pushed(tree, false) == Some(false) {
        return Err("a submodule with uncommitted or unpushed work".into());
    }
    Ok(tip)
}

/// Remove `tree`, whose HEAD `judge` vetted. git refuses any tree with an initialized submodule
/// unless forced, and forcing also drops uncommitted changes and the submodules' git dirs: so
/// right before, the proof is read again — HEAD still `vetted`, nothing changed or untracked
/// even where a config hides it, every checked-out submodule clean, and every submodule git
/// dir under the tree's own `modules/` (nested, deinited) with its commits on a remote — and
/// only then one `--force` (never two, which would also take a locked tree).
async fn remove_tree(tree: &Path, vetted: &str) -> Result<(), String> {
    // Its own repository's checkout: the tree may be a second clone's.
    let main = crate::retire::main_of(tree).ok_or("no main checkout for it")?;
    if git(tree, &["rev-parse", "HEAD"]).await?.trim() != vetted {
        return Err("HEAD moved since the proof".into());
    }
    let status = [
        "status",
        "--porcelain",
        "--ignore-submodules=none",
        "--untracked-files=normal",
    ];
    if !git(tree, &status).await?.trim().is_empty() {
        return Err("changed since the proof".into());
    }
    // `--force` takes the tree's whole git admin dir, its submodules' git dirs with it: every
    // one of them, nested or deinited, must hold nothing that is not on a remote.
    let t = tree.to_path_buf();
    tokio::task::spawn_blocking(move || crate::retire::repos_pushed(&t, false))
        .await
        .map_err(|e| format!("unproven: {e}"))??;
    let t = tree.to_string_lossy();
    // Ignored files (build output) do not stop it; no prune, which would drop other trees'
    // metadata too.
    let args: &[&str] = match crate::retire::submodules_pushed(tree, false) {
        None => &["worktree", "remove", &t],
        Some(true) => &["worktree", "remove", "--force", &t],
        Some(false) => return Err("a submodule with uncommitted or unpushed work".into()),
    };
    git(&main, args).await.map(|_| ())
}

/// How long one PR lookup may take: a hung `gh` must not hold the sweep job, and so every
/// later sweep.
const GH_LIMIT: Duration = Duration::from_secs(20);

/// `PrHead` asked of GitHub (`AGENT_FLEET_GH` names `gh`): `gh api
/// repos/<slug>/commits/<sha>/pulls` lists the PRs whose head is that commit.
pub fn real_pr_head<'a>(
    tree: &'a Path,
    sha: &'a str,
) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    Box::pin(async move { pr_head_with(&gh, tree, sha).await })
}

/// `real_pr_head` with the `gh` to run. Only a closed PR whose head is `sha` is proof; no
/// GitHub slug, a `gh` that fails, hangs past `GH_LIMIT` or prints no count is `Err`.
async fn pr_head_with(gh: &str, tree: &Path, sha: &str) -> Result<bool, String> {
    let slug = crate::spawn::slug_of(tree).ok_or("no GitHub slug")?;
    let jq = format!(r#"[.[] | select(.head.sha == "{sha}" and .state == "closed")] | length"#);
    let mut c = tokio::process::Command::new(gh);
    c.args([
        "api",
        &format!("repos/{slug}/commits/{sha}/pulls"),
        "--jq",
        &jq,
    ]);
    let out = crate::kill::limited(c, GH_LIMIT)
        .await
        .map_err(|e| format!("gh: {e:#}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("gh: {}", err.lines().next().unwrap_or("failed")));
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u32>()
        .map(|n| n > 0)
        .map_err(|_| "gh: no count".into())
}

/// Whether the linked worktree's HEAD is detached: no branch is checked out there.
fn detached(tree: &Path) -> bool {
    crate::scan::worktree_gitdir(&tree.to_string_lossy())
        .and_then(|g| std::fs::read_to_string(g.join("HEAD")).ok())
        .is_some_and(|h| !h.starts_with("ref:"))
}

/// Judge and remove one tree into `rep`.
async fn reap_tree(
    tree: &Path,
    probe: Prober,
    idle: Option<Duration>,
    pr_head: PrHead,
    rep: &mut Report,
) {
    let bytes = crate::tmpdir::size(tree);
    let path = tree.display().to_string();
    let verdict = match judge(tree, probe, idle, pr_head).await {
        Ok(tip) => remove_tree(tree, &tip)
            .await
            .map_err(|e| format!("remove failed: {e}")),
        Err(e) => Err(e),
    };
    match verdict {
        Ok(()) => {
            eprintln!("agent-fleet host: removed {path} ({bytes} bytes)");
            rep.freed += bytes;
            rep.removed
                .push(format!("{path} ({:.1} GB)", bytes as f64 / 1e9));
        }
        // A tree not yet old enough is no news, and the report does not repeat it.
        Err(why) if why == "too new" => {}
        Err(why) => rep.kept.push((path, bytes, why)),
    }
}

/// Remove a cargo target dir when nothing is inside (and, with `idle`, it is old enough).
async fn reap_target(dir: &Path, probe: Prober, idle: Option<Duration>, rep: &mut Report) {
    let path = dir.display().to_string();
    let bytes = 0;
    if let Some(idle) = idle {
        let new = std::fs::metadata(dir)
            .and_then(|m| m.modified())
            .is_ok_and(|t| t.elapsed().unwrap_or_default() < idle);
        if new {
            return;
        }
    }
    match crate::cache::remove_unused_with(dir, probe).await {
        Ok(Some(f)) => {
            eprintln!("agent-fleet host: removed {path} ({} bytes)", f.bytes);
            rep.freed += f.bytes;
            rep.removed
                .push(format!("{path} ({:.1} GB)", f.bytes as f64 / 1e9));
        }
        Ok(None) => rep.kept.push((path, bytes, "in use".into())),
        Err(e) => rep.kept.push((path, bytes, format!("unproven: {e}"))),
    }
}

/// The per-agent cargo target of `name` under `cache`.
fn target_of(cache: &Path, name: &str) -> PathBuf {
    cache.join(format!("{TARGET_PREFIX}{name}"))
}

/// What a retire still reaps without the attribution map: the agent's cargo target, unless a
/// live agent of the same short name uses it. Its attributed extra trees go with it through
/// the host's guarded retire (#442) — a far stronger claim than this file alone can prove.
pub async fn reap_retired(
    agent: &str,
    live_names: &BTreeSet<String>,
    cache: Option<&Path>,
    probe: Prober,
) -> Report {
    let mut rep = Report::default();
    if let (Some(cache), Some(name)) = (cache, crate::cache::name_of(agent))
        && !live_names.contains(name)
    {
        let t = target_of(cache, name);
        if t.is_dir() {
            reap_target(&t, probe, None, &mut rep).await;
        }
    }
    rep
}

/// Where the orphan sweep looks (#424, #226): any linked tree under Claude's `scratch` root,
/// and outside it a detached one (no branch to lose) with fleet evidence: under a `temp` root,
/// where a checkout is disposable, or a directory name one of `globs` matches (the machine's
/// `[sweep] detached_tree_globs`). Never a tree under herdr's worktree dir `herdr_root` nor a
/// spawn's (`spawn_trees`): a lead's tree may be detached. Roots and spawn trees canonical.
pub fn orphan_candidates(
    trees: &[PathBuf],
    scratch: &Path,
    temp: &[PathBuf],
    globs: &[String],
    herdr_root: Option<&str>,
    spawn_trees: &std::collections::HashSet<String>,
) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for t in trees {
        let real = crate::scan::real(&t.to_string_lossy());
        let p = Path::new(&real);
        if herdr_root.is_some_and(|r| p.starts_with(r)) || spawn_trees.contains(&real) {
            continue;
        }
        let named = p
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| globs.iter().any(|g| glob_match(g, n)));
        if p.starts_with(scratch)
            || (detached(p) && (temp.iter().any(|r| p.starts_with(r)) || named))
        {
            out.push(p.to_path_buf());
        }
    }
    out
}

/// Everything no living agent owns: the `trees` `orphan_candidates` let through, per-agent
/// cargo targets, and the uv cache.
pub async fn sweep_orphans(
    trees: &[PathBuf],
    attr: &Attribution,
    live: &BTreeSet<String>,
    live_names: &BTreeSet<String>,
    cache: Option<&Path>,
    probe: Prober,
    pr_head: PrHead,
) -> Report {
    let mut rep = Report::default();
    for tree in trees {
        let tree = std::fs::canonicalize(tree).unwrap_or_else(|_| tree.clone());
        if !is_linked(&tree) {
            continue;
        }
        let s = tree.display().to_string();
        let owned = attr
            .iter()
            .any(|(a, ts)| live.contains(a) && ts.contains(&s))
            || crate::scan::marked_agent(&s).is_some_and(|a| live.contains(&a));
        if owned {
            continue;
        }
        reap_tree(&tree, probe, Some(TREE_IDLE), pr_head, &mut rep).await;
    }
    if let Some(cache) = cache {
        let mut dirs: Vec<PathBuf> = std::fs::read_dir(cache)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .collect();
        dirs.sort();
        for d in dirs {
            // The shared `agent-fleet-target` has no `-` after the prefix and never matches.
            let Some(name) = d
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix(TARGET_PREFIX))
                .filter(|n| !n.is_empty())
            else {
                continue;
            };
            if live_names.contains(name) {
                continue;
            }
            reap_target(&d, probe, Some(TARGET_IDLE), &mut rep).await;
        }
    }
    uv_prune(&mut rep).await;
    rep
}

/// The filesystems among `roots` (deduplicated by device) with less than `floor` bytes free,
/// as `<root>: <n> GB free`. `fs` gives a path's device, free and total bytes, `None` when
/// unreadable. One smaller than twice the floor (a RAM `/tmp` on a small machine) is never
/// short: no sweep could lift it.
pub fn short_filesystems(
    roots: &[PathBuf],
    floor: u64,
    fs: impl Fn(&Path) -> Option<(u64, u64, u64)>,
) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for r in roots {
        let Some((dev, free, total)) = fs(r) else {
            continue;
        };
        if seen.insert(dev) && free < floor && total >= floor.saturating_mul(2) {
            out.push(format!("{}: {:.1} GB free", r.display(), free as f64 / 1e9));
        }
    }
    out
}

/// The `sweep.requested` asks this host runs now (#226): for it or for every host, unanswered
/// by it and not already answered here (`sent`, ahead of the hub's state), at most an hour old,
/// so a host that comes up late does not act on a stale one.
pub fn asked_of(
    s: &State,
    me: &str,
    now: chrono::DateTime<chrono::Utc>,
    sent: &HashSet<String>,
) -> Vec<String> {
    s.disk_sweeps
        .iter()
        .filter(|(id, a)| {
            a.host.as_deref().is_none_or(|h| h == me)
                && !a.results.contains_key(me)
                && !sent.contains(*id)
                && now - a.since <= chrono::Duration::hours(1)
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// How long `agent-fleet sweep` waits for the hosts' answers: a sweep runs its GitHub lookups
/// (20 s each at most) and its repos' and caches' walks first.
pub const ASK_WAIT: Duration = Duration::from_secs(20 * 60);

/// Follows the hub until each of `hosts` answered the `sweep.requested` `id`, handing each
/// report to `on` once as it lands. Fails naming the hosts that did not answer within `limit`.
pub async fn wait_asked<F, Fut>(
    fetch: F,
    id: &str,
    hosts: &[String],
    poll: Duration,
    limit: Duration,
    mut on: impl FnMut(&str, &str),
) -> anyhow::Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<State>>,
{
    let deadline = tokio::time::Instant::now() + limit;
    let mut done = BTreeSet::new();
    loop {
        // A hub hiccup is retried until the deadline.
        if let Ok(s) = fetch().await
            && let Some(a) = s.disk_sweeps.get(id)
        {
            for h in hosts {
                if let Some(r) = a.results.get(h)
                    && done.insert(h.clone())
                {
                    on(h, &r.report);
                }
            }
        }
        if done.len() == hosts.len() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let silent: Vec<_> = hosts
                .iter()
                .filter(|h| !done.contains(*h))
                .cloned()
                .collect();
            anyhow::bail!(
                "no answer in {} min from {} (a host older than #226 ignores the ask)",
                limit.as_secs() / 60,
                silent.join(", ")
            );
        }
        tokio::time::sleep(poll).await;
    }
}

/// The bytes free on each filesystem under `roots`, one entry per device, named by its first
/// root: `(root, device, free)`.
pub fn free_by_fs(
    roots: &[PathBuf],
    fs: impl Fn(&Path) -> Option<(u64, u64, u64)>,
) -> Vec<(PathBuf, u64, u64)> {
    let mut seen = BTreeSet::new();
    roots
        .iter()
        .filter_map(|r| fs(r).map(|(dev, free, _)| (r.clone(), dev, free)))
        .filter(|(_, dev, _)| seen.insert(*dev))
        .collect()
}

/// `free on <root>: <before> → <after> (+<gain>)`, in GB, for each filesystem read both times.
pub fn free_lines(before: &[(PathBuf, u64, u64)], after: &[(PathBuf, u64, u64)]) -> Vec<String> {
    let gb = |b: u64| b as f64 / 1e9;
    before
        .iter()
        .filter_map(|(root, dev, b)| {
            let (_, _, a) = after.iter().find(|(_, d, _)| d == dev)?;
            Some(format!(
                "free on {}: {:.1} GB → {:.1} GB ({:+.1})",
                root.display(),
                gb(*b),
                gb(*a),
                gb(*a) - gb(*b)
            ))
        })
        .collect()
}

/// `short_filesystems`' `fs` on this machine: the device of `p`, and the bytes free and in all
/// on it.
pub fn real_fs(p: &Path) -> Option<(u64, u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let dev = std::fs::metadata(p).ok()?.dev();
    let s = rustix::fs::statvfs(p).ok()?;
    Some((dev, s.f_bavail * s.f_frsize, s.f_blocks * s.f_frsize))
}

/// The bytes `docker … prune` says it reclaimed.
fn docker_reclaimed(out: &str) -> Option<u64> {
    let v = out
        .lines()
        .find_map(|l| l.trim().strip_prefix("Total reclaimed space:"))?
        .trim();
    let unit_at = v.find(|c: char| c.is_ascii_alphabetic())?;
    let n: f64 = v[..unit_at].parse().ok()?;
    let mult = match &v[unit_at..] {
        "B" => 1.0,
        "kB" | "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        _ => return None,
    };
    Some((n * mult).round() as u64)
}

const DOCKER_LIMIT: Duration = Duration::from_secs(300);

/// Docker's stopped containers made over a day ago, then the images no container uses that are
/// over a day old (#515) — only when the filesystem holding Docker's data root is short of
/// `floor`, and only where the machine's `[sweep] docker_prune` turned it on. Never a volume,
/// never a running container.
pub async fn docker_prune(rep: &mut Report, floor: u64) {
    let host = std::env::var("DOCKER_HOST").ok();
    let short = |p: &Path| !short_filesystems(&[p.to_path_buf()], floor, real_fs).is_empty();
    docker_prune_with("docker", host.as_deref(), short, rep).await;
}

/// `docker` with `args`, 5 min at most; `None` when it is not installed.
async fn docker_run(docker: &str, args: &[&str]) -> Option<Result<std::process::Output, String>> {
    let mut c = tokio::process::Command::new(docker);
    c.args(args);
    match crate::kill::limited(c, DOCKER_LIMIT).await {
        Ok(o) => Some(Ok(o)),
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            None
        }
        Err(e) => Some(Err(format!("{e:#}"))),
    }
}

/// `docker_prune` with the `docker` to run, its `DOCKER_HOST` and whether a path's filesystem
/// is `short`. Only a local daemon (a `unix://` endpoint, the current context's and
/// `docker_host`'s) whose data root sits on a short filesystem is pruned: a remote one, or one
/// on a disk with room, frees nothing that is needed. No `docker`, no daemon, a remote one or
/// room is no news; what was freed is a `removed` line, a failing prune a `kept` one.
async fn docker_prune_with(
    docker: &str,
    docker_host: Option<&str>,
    short: impl Fn(&Path) -> bool,
    rep: &mut Report,
) {
    let local = |h: &str| h.trim().starts_with("unix://");
    if docker_host.is_some_and(|h| !h.is_empty() && !local(h)) {
        return;
    }
    let out = |o: &std::process::Output| String::from_utf8_lossy(&o.stdout).trim().to_string();
    let endpoint = [
        "context",
        "inspect",
        "--format",
        "{{.Endpoints.docker.Host}}",
    ];
    match docker_run(docker, &endpoint).await {
        Some(Ok(o)) if o.status.success() && local(&out(&o)) => {}
        _ => return,
    }
    // On macOS the data root is inside Docker's VM: no such path here, never short.
    match docker_run(docker, &["info", "--format", "{{.DockerRootDir}}"]).await {
        Some(Ok(o)) if o.status.success() && short(Path::new(&out(&o))) => {}
        _ => return,
    }
    let mut freed = 0;
    for args in [
        ["container", "prune", "-f", "--filter", "until=24h"].as_slice(),
        ["image", "prune", "-af", "--filter", "until=24h"].as_slice(),
    ] {
        let why = match docker_run(docker, args).await {
            None => return,
            Some(Ok(o)) if o.status.success() => {
                freed += docker_reclaimed(&String::from_utf8_lossy(&o.stdout)).unwrap_or(0);
                continue;
            }
            Some(Ok(o)) => {
                let err = String::from_utf8_lossy(&o.stderr);
                // A daemon that is not running is no news.
                if err.contains("Cannot connect to the Docker daemon") {
                    return;
                }
                err.lines().next().unwrap_or("failed").to_string()
            }
            Some(Err(e)) => e,
        };
        rep.kept.push((
            "docker".into(),
            0,
            format!("{} failed: {why}", args[..2].join(" ")),
        ));
        break;
    }
    if freed > 0 {
        rep.freed += freed;
        rep.removed.push(format!(
            "docker stopped containers and unused images ({:.1} GB)",
            freed as f64 / 1e9
        ));
    }
}

/// Whether `*` globs `pat` (any run of characters, also none) matches the whole of `name`.
fn glob_match(pat: &str, name: &str) -> bool {
    match pat.split_once('*') {
        None => pat == name,
        Some((lit, rest)) => name.strip_prefix(lit).is_some_and(|tail| {
            (0..=tail.len())
                .filter(|&i| tail.is_char_boundary(i))
                .any(|i| glob_match(rest, &tail[i..]))
        }),
    }
}

/// Why a standing cargo target cache stays (#428); none: it goes. `free_gb` is the host's free
/// disk, `age` the time since anything in the cache was touched.
fn keep_target_cache(
    free_gb: f64,
    cfg: &crate::setup::SweepConfig,
    age: Duration,
    in_use: bool,
) -> Option<&'static str> {
    if free_gb >= cfg.target_cache_free_gb {
        Some("disk is not short")
    } else if cfg.max_age().is_err() {
        Some("max age unreadable")
    } else if cfg.max_age().is_ok_and(|m| age < m) {
        Some("too new")
    } else if in_use {
        Some("in use")
    } else {
        None
    }
}

/// The newest mtime anywhere in `dir` (symlinks not followed), cut short once an entry newer
/// than `fresh` is seen: the cache is then too new, whatever else is in it. Any entry it cannot
/// read makes the age unproven: `Err`.
fn newest_under(dir: &Path, fresh: SystemTime) -> std::io::Result<SystemTime> {
    let mut newest = std::fs::symlink_metadata(dir)?.modified()?;
    for e in std::fs::read_dir(dir)? {
        if newest > fresh {
            break;
        }
        let e = e?;
        let t = if e.file_type()?.is_dir() {
            newest_under(&e.path(), fresh)?
        } else {
            e.metadata()?.modified()?
        };
        newest = newest.max(t);
    }
    Ok(newest)
}

/// The GB free on the volume of `dir`.
fn free_gb(dir: &Path) -> Result<f64, String> {
    rustix::fs::statvfs(dir)
        .map(|s| (s.f_bavail * s.f_frsize) as f64 / 1e9)
        .map_err(|e| format!("statvfs {}: {e}", dir.display()))
}

/// Drop the standing cargo target caches (`~/.cache/*-target` by default) a host no longer
/// needs: only while free disk under `cache` is below `[sweep] target_cache_free_gb` (checked
/// again before each, so it stops once there is room), only a direct child of `cache` that is a
/// real directory named by a configured glob (never a dot-name), only when nothing in it is
/// newer than `target_cache_max_age`, and only when nothing has it open.
pub async fn sweep_target_caches(
    cache: &Path,
    cfg: &crate::setup::SweepConfig,
    probe: Prober,
    rep: &mut Report,
) {
    sweep_target_caches_with(cache, cfg, probe, rep, free_gb).await;
}

async fn sweep_target_caches_with(
    cache: &Path,
    cfg: &crate::setup::SweepConfig,
    probe: Prober,
    rep: &mut Report,
    free: impl Fn(&Path) -> Result<f64, String>,
) {
    let skipped = |rep: &mut Report, why: String| {
        eprintln!("agent-fleet host: target caches: {why}");
        rep.kept.push((
            cache.display().to_string(),
            0,
            format!("target caches skipped: {why}"),
        ));
    };
    let max_age = match cfg.max_age() {
        Ok(m) => m,
        Err(e) => return skipped(rep, format!("{e:#}")),
    };
    match free(cache) {
        Ok(f) if f >= cfg.target_cache_free_gb => return,
        Ok(_) => {}
        Err(e) => return skipped(rep, e),
    }
    let rd = match std::fs::read_dir(cache) {
        Ok(rd) => rd,
        Err(e) => return skipped(rep, format!("read {}: {e}", cache.display())),
    };
    let mut dirs: Vec<PathBuf> = rd
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            // A dot-name is never a cache: `.<name>.agent-fleet-removing` is a removal in flight.
            !n.starts_with('.') && cfg.target_cache_globs.iter().any(|g| glob_match(g, &n))
        })
        .map(|e| e.path())
        .collect();
    dirs.sort();
    for d in dirs {
        let now_free = match free(cache) {
            Ok(f) if f >= cfg.target_cache_free_gb => return,
            Ok(f) => f,
            Err(e) => return skipped(rep, e),
        };
        // A cache whose age cannot be proven (unreadable entry, a time in the future) stays.
        let fresh = SystemTime::now() - max_age;
        let walk = d.clone();
        let newest = tokio::task::spawn_blocking(move || newest_under(&walk, fresh))
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r.map_err(|e| e.to_string()));
        let Some(age) = newest.ok().and_then(|t| t.elapsed().ok()) else {
            rep.kept
                .push((d.display().to_string(), 0, "age unproven".into()));
            continue;
        };
        // In use is proven by the reap itself (the same probe as the orphan sweep).
        if keep_target_cache(now_free, cfg, age, false).is_none() {
            reap_target(&d, probe, None, rep).await;
        }
    }
}

/// How deep under Claude's scratch root a cargo target is looked for: `s/<id>/scratchpad/<dir>/
/// target` is five down.
const SCRATCH_DEPTH: usize = 6;

/// The line cargo's `CACHEDIR.TAG` carries.
const CARGO_TAG: &str = "# This file is a cache directory tag created by cargo.";

/// A target lies inside a scratchpad at least: `s/<id>/scratchpad/<target>` is four down. The
/// root, `s`, a session dir or a scratchpad itself is never taken, notes and all.
const SCRATCH_MIN_DEPTH: usize = 4;

/// Whether `m` (an lstat) is a real directory of this user that no one else may write in: no
/// other user can then rename or replace it, or anything in a path made only of such dirs.
fn private_dir(m: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    // SAFETY: getuid only reads the process's real user id.
    m.is_dir() && m.uid() == unsafe { libc::getuid() } && m.permissions().mode() & 0o022 == 0
}

/// The cargo targets under `dir` (itself private, `level` down from the scratch root), down to
/// `SCRATCH_DEPTH`: directories from `SCRATCH_MIN_DEPTH` holding cargo's `CACHEDIR.TAG` and the
/// `.rustc_info.json` only a target root has (cargo tags its registry and git caches too, which
/// are not build output). A target is not descended into. The walk enters only private dirs
/// (`private_dir`), never a symlink: every path it returns stays what it was until the reap,
/// whatever another user does.
fn cargo_targets(dir: &Path, level: usize, out: &mut Vec<PathBuf>) {
    let tagged = std::fs::read_to_string(dir.join("CACHEDIR.TAG"))
        .is_ok_and(|t| t.lines().any(|l| l.trim_end() == CARGO_TAG))
        && dir.join(".rustc_info.json").is_file();
    if tagged && level >= SCRATCH_MIN_DEPTH {
        out.push(dir.to_path_buf());
        return;
    }
    if level >= SCRATCH_DEPTH {
        return;
    }
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if e.metadata().is_ok_and(|m| private_dir(&m)) {
            cargo_targets(&e.path(), level + 1, out);
        }
    }
}

/// #484: the cargo targets agents built in their Claude scratchpads (under `root`, Claude's
/// per-uid scratch root): reviewers keep a private one so their gates do not queue on the
/// shared target's lock, and nothing else ever removes it. Under the same pressure as the
/// target caches (`[sweep] target_cache_free_gb`, checked again before each), a target nothing
/// in which was touched for `TARGET_IDLE` goes when nothing has it open. Build output only:
/// a wrong guess costs a rebuild.
pub async fn sweep_scratch_targets(
    root: &Path,
    cfg: &crate::setup::SweepConfig,
    probe: Prober,
    rep: &mut Report,
) {
    sweep_scratch_targets_with(root, cfg, probe, rep, free_gb).await;
}

async fn sweep_scratch_targets_with(
    root: &Path,
    cfg: &crate::setup::SweepConfig,
    probe: Prober,
    rep: &mut Report,
    free: impl Fn(&Path) -> Result<f64, String>,
) {
    let short = |rep: &mut Report| match free(root) {
        Ok(f) => f < cfg.target_cache_free_gb,
        Err(e) => {
            rep.kept.push((
                root.display().to_string(),
                0,
                format!("scratch targets skipped: {e}"),
            ));
            false
        }
    };
    // The root is a name in world-writable /tmp: only one this user made and no one else may
    // write in is walked, or another user could plant or swap what it deletes.
    let mine = std::fs::symlink_metadata(root).is_ok_and(|m| private_dir(&m));
    if !mine {
        if root.exists() {
            rep.kept.push((
                root.display().to_string(),
                0,
                "scratch targets skipped: not a private directory of this user".into(),
            ));
        }
        return;
    }
    if !short(rep) {
        return;
    }
    let walk = root.to_path_buf();
    let mut targets = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        cargo_targets(&walk, 0, &mut out);
        out
    })
    .await
    .unwrap_or_default();
    targets.sort();
    for t in targets {
        if !short(rep) {
            return;
        }
        let fresh = SystemTime::now() - TARGET_IDLE;
        let walk = t.clone();
        let newest = tokio::task::spawn_blocking(move || newest_under(&walk, fresh))
            .await
            .ok()
            .and_then(Result::ok);
        match newest {
            Some(n) if n <= fresh => reap_target(&t, probe, None, rep).await,
            Some(_) => {}
            None => rep
                .kept
                .push((t.display().to_string(), 0, "age unproven".into())),
        }
    }
}

/// A connected repo's own cleanup, `[sweep] clean` in its committed `.agent-fleet/fleet.toml`
/// (#430): the disk sweep runs it in the checkout, at most once a pressure interval.
const REPO_CLEAN_LIMIT: Duration = Duration::from_secs(15 * 60);
/// Each of a clean's stdout and stderr is cut off here.
const CLEAN_OUT_CAP: u64 = 64 * 1024;
/// The stderr tail a report line may carry.
const CLEAN_TAIL: usize = 200;

/// The `clean` argv committed on `dir`'s default branch (`origin/HEAD`) — never the working
/// tree's, which an agent edits (#430). No committed file or no argv is `None`. `Err` is a
/// reported skip: argv[0] must be a path inside the checkout, and both it and
/// `.agent-fleet/fleet.toml` must be tracked and unmodified — an uncommitted edit would
/// otherwise become code the host runs.
pub async fn repo_clean(dir: &Path) -> Result<Option<Vec<String>>, String> {
    #[derive(serde::Deserialize)]
    struct Fleet {
        #[serde(default)]
        sweep: Sweep,
    }
    #[derive(Default, serde::Deserialize)]
    struct Sweep {
        #[serde(default)]
        clean: Vec<String>,
    }
    let key = "origin/HEAD:.agent-fleet/fleet.toml";
    if git(dir, &["cat-file", "-e", key]).await.is_err() {
        return Ok(None);
    }
    let src = git(dir, &["show", key]).await?;
    let f: Fleet = toml::from_str(&src).map_err(|e| format!("{key}: {e}"))?;
    let argv = f.sweep.clean;
    let Some(prog) = argv.first() else {
        return Ok(None);
    };
    let prog_path = Path::new(prog);
    let root = std::fs::canonicalize(dir).map_err(|e| format!("checkout: {e}"))?;
    let file = prog_path
        .is_relative()
        .then(|| std::fs::canonicalize(root.join(prog_path)))
        .and_then(|r| r.ok())
        .filter(|f| f.is_file() && f.starts_with(&root));
    if file.is_none() {
        return Err(format!("{prog}: not a file inside the checkout"));
    }
    // The committed tree only may run: a touched, untracked or ignored argv0 or fleet.toml
    // stops it.
    let dirty = git(
        dir,
        &[
            "status",
            "--porcelain",
            "--ignored",
            "--",
            prog,
            ".agent-fleet/fleet.toml",
        ],
    )
    .await?;
    if !dirty.trim().is_empty() {
        return Err(format!(
            "modified/untracked: {}",
            dirty
                .lines()
                .map(|l| l.get(3..).unwrap_or(l).to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    // A checkout may sit on another branch whose argv0 is not the default branch's; what runs
    // is what the repo committed there, nothing else.
    if git(dir, &["diff", "--quiet", "origin/HEAD", "--", prog])
        .await
        .is_err()
    {
        return Err(format!("{prog}: differs from default branch"));
    }
    Ok(Some(argv))
}

/// Run one repo's declared `clean` in its checkout: the argv as committed, never through a
/// shell, killed with its process group after `REPO_CLEAN_LIMIT`, output capped. `rep` gains
/// a `clean <repo>: …` line with the exit status and the signed GB delta on the checkout's
/// volume; a non-zero exit or a timeout is a line too — reported, never retried inside the
/// sweep.
pub async fn run_repo_clean(repo: &str, dir: &Path, argv: &[String], rep: &mut Report) {
    run_repo_clean_with(repo, dir, argv, REPO_CLEAN_LIMIT, rep, free_gb).await;
}

async fn run_repo_clean_with(
    repo: &str,
    dir: &Path,
    argv: &[String],
    limit: Duration,
    rep: &mut Report,
    free: impl Fn(&Path) -> Result<f64, String>,
) {
    let Some((prog, args)) = argv.split_first() else {
        return;
    };
    let before = free(dir).ok();
    let mut c = tokio::process::Command::new(prog);
    c.args(args)
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE");
    let what = match crate::kill::limited_cap(c, limit, CLEAN_OUT_CAP).await {
        Ok(o) if o.status.success() => "exit 0".to_string(),
        Ok(o) => {
            let status = o
                .status
                .code()
                .map_or_else(|| "killed".to_string(), |n| format!("exit {n}"));
            let tail = String::from_utf8_lossy(&o.stderr);
            let tail = tail
                .trim()
                .lines()
                .next_back()
                .unwrap_or_default()
                .chars()
                .take(CLEAN_TAIL)
                .collect::<String>();
            format!("{status}: {tail}")
        }
        Err(e) => format!("{e:#}"),
    };
    let (freed, delta) = match before.and_then(|b| free(dir).ok().map(|a| a - b)) {
        Some(d) if d >= 0.0 => ((d * 1e9) as u64, format!("freed {d:.1} GB")),
        Some(d) => (0, format!("used {:.1} GB", -d)),
        None => (0, "delta unproven".to_string()),
    };
    rep.freed += freed;
    rep.ran.push(format!("{repo}: {what}, {delta}"));
}

async fn uv_prune(rep: &mut Report) {
    let mut c = tokio::process::Command::new("uv");
    c.args(["cache", "prune"]);
    match crate::kill::limited(c, UV_LIMIT).await {
        // What it freed is not measured: a success is only logged, not a report line.
        Ok(o) if o.status.success() => eprintln!("agent-fleet host: uv cache pruned"),
        Ok(o) => rep.kept.push((
            "uv cache".into(),
            0,
            format!(
                "prune {}: {}",
                o.status,
                String::from_utf8_lossy(&o.stderr).trim()
            ),
        )),
        Err(e)
            if e.chain().any(|c| {
                c.downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
            }) => {}
        Err(e) => rep
            .kept
            .push(("uv cache".into(), 0, format!("skipped: {e}"))),
    }
}

/// How long `agent` has been dead at `now` (#438): its `agent.down` (`gone`), or — never
/// up — its latest spawn record's activity, whichever is later. `None` while it is up, a
/// spawn request under its id is unanswered for under `tree::DEAD_AFTER`, or nothing
/// remembers a down: an owner a marker names with no record and no `gone` is unproven, not
/// dead-forever.
pub fn dead_for(s: &State, agent: &str, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
    owners_down(s, &[agent.to_string()], now)
}

/// The shortest stretch every one of `owners` has been dead at `now`; `None` while one is
/// up, claiming or booting, or its death is unproven: the `Dead` state of `tree::tree_of`.
pub fn owners_down(
    s: &State,
    owners: &[String],
    now: chrono::DateTime<chrono::Utc>,
) -> Option<Duration> {
    match crate::tree::tree_of(s, owners, now) {
        crate::tree::Tree::Dead { since } => (now - since).to_std().ok(),
        _ => None,
    }
}

/// The shell names an idle restored pane's root may be: argv[0] `-<shell>`.
const LOGIN_SHELLS: &[&str] = &["zsh", "bash", "sh", "fish"];

/// Whether `pid` is an expendable pane shell (#438): a login shell — argv[0] `-<shell>` —
/// with no live children, that is the shell of a pane no agent runs in (`shell_panes`).
/// Anything else — a process of a pane's agent, a login shell in a person's own session, a
/// shell that forked — keeps its tree.
pub fn idle_shell(procs: &crate::scan::Procs, pid: u32, shell_panes: &BTreeSet<u32>) -> bool {
    if !shell_panes.contains(&pid) {
        return false;
    }
    let Some(p) = procs.0.get(&pid) else {
        return false;
    };
    let login = p
        .args
        .as_deref()
        .and_then(|a| a.split_whitespace().next())
        .and_then(|a0| a0.strip_prefix('-'))
        .and_then(|n| n.rsplit('/').next())
        .is_some_and(|n| LOGIN_SHELLS.contains(&n));
    login && !procs.0.values().any(|c| c.ppid == pid && !c.zombie)
}

/// Whether a dead tree's commits outlive its removal (#438): `ahead` counts HEAD commits on
/// no remote ref — none, or HEAD is the tip of one of `prs` merged or closed for `branch`.
/// An open PR, a detached HEAD, or a PR head the tree has moved past is no proof.
pub fn commits_safe(
    branch: Option<&str>,
    tip: &str,
    prs: &[crate::worktree::Pr],
    ahead: u64,
) -> bool {
    if ahead == 0 {
        return true;
    }
    let Some(b) = branch else {
        return false;
    };
    prs.iter()
        .any(|p| p.branch == b && p.tip == tip && p.state != "OPEN")
}

/// What the sweep read of one dead candidate's tree (#438); every field a proof point.
pub struct Dead<'a> {
    /// `tree::tree_of`'s: only a `Dead` tree may be retired.
    pub tree: &'a crate::tree::Tree,
    pub now: chrono::DateTime<chrono::Utc>,
    /// Its branch, `None` detached.
    pub branch: Option<&'a str>,
    /// Its HEAD.
    pub tip: &'a str,
    /// The repo's PRs, read only when `ahead` is not 0.
    pub prs: &'a [crate::worktree::Pr],
    /// HEAD commits on no remote ref.
    pub ahead: u64,
    /// The pids `open_in` proved inside.
    pub holders: &'a [u32],
    /// Shell pids of panes no agent runs in.
    pub shell_panes: &'a BTreeSet<u32>,
    /// Same-uid pids `open_in` could not read that started at or after the tree's birth —
    /// `unseen_after`'s count (`Probe::unseen` already drops foreign-uid daemons, as the
    /// orphan `judge` does).
    pub unseen: usize,
}

/// Of `unseen` — same-uid pids the probe could not read — how many started at or after the
/// tree's birth `born`. A daemon older than the tree cannot have entered it; one that
/// started inside its lifetime — or whose start is unknown — may hold it (#438).
pub fn unseen_after(
    procs: &crate::scan::Procs,
    unseen: &[u32],
    born: chrono::DateTime<chrono::Utc>,
) -> usize {
    unseen
        .iter()
        .filter(|&&p| {
            procs
                .0
                .get(&p)
                .and_then(|p| p.started)
                .is_none_or(|st| st >= born)
        })
        .count()
}

/// Whether the tree `d` describes may be retired now (#438); `Err(why)` keeps it. `down`
/// must reach `after`; everything unproven keeps it.
pub fn dead_tree(d: &Dead<'_>, procs: &crate::scan::Procs, after: Duration) -> Result<(), String> {
    if !crate::tree::may_retire(
        d.tree,
        d.now,
        chrono::Duration::from_std(after).unwrap_or(chrono::Duration::MAX),
    ) {
        return Err(match d.tree {
            crate::tree::Tree::Dead { since } => format!(
                "down only {}",
                crate::ui::dur((d.now - *since).num_milliseconds().max(0) as u64)
            ),
            _ => "its agent is up or unproven".into(),
        });
    }
    if !commits_safe(d.branch, d.tip, d.prs, d.ahead) {
        return Err(if d.branch.is_none() {
            format!(
                "{} commit{} on no branch",
                d.ahead,
                if d.ahead == 1 { "" } else { "s" }
            )
        } else {
            format!(
                "{} commit{} on no remote and no merged or closed PR",
                d.ahead,
                if d.ahead == 1 { "" } else { "s" }
            )
        });
    }
    for &pid in d.holders {
        if !idle_shell(procs, pid, d.shell_panes) {
            let what = procs
                .0
                .get(&pid)
                .map_or_else(|| "a process".into(), |p| p.name.clone());
            return Err(format!("pid {pid} ({what}) in it is no idle shell"));
        }
    }
    // We should be able to read our own: a same-uid process /proc hides that started
    // after the tree was made is odd and may hold it — fail closed (#438).
    if d.unseen > 0 {
        return Err(format!(
            "unproven: {} unreadable process{} of this uid",
            d.unseen,
            if d.unseen == 1 { "" } else { "es" }
        ));
    }
    Ok(())
}

/// How long a dead agent's tree waits under the floor (#577): long enough for a requested
/// respawn to land and reset `dead_for`.
pub const FLOOR_DOWN: Duration = Duration::from_secs(10 * 60);

/// The free bytes the floor pass restores (#577): the default floor plus one spawn's tree and
/// build, the line under which a spawn is refused. ponytail: the default floor, not the
/// machine's `min_disk_free_gb`; read that here when a host sets it higher.
pub fn floor_line() -> u64 {
    crate::state::Limits::default()
        .min_disk_free
        .saturating_add(crate::spawn::SPAWN_DISK)
}

/// The scratch dirs of `host`'s agents that are gone for good (#577).
pub fn retired_tmp_dirs(s: &State, host: &str) -> Vec<PathBuf> {
    let mut d: Vec<PathBuf> = s
        .spawns
        .values()
        .filter(|sp| sp.request.host == host)
        .map(|sp| sp.request.agent.as_str())
        .filter(|a| retired(s, a))
        .filter_map(crate::tmpdir::dir)
        .collect();
    d.sort();
    d.dedup();
    d
}

/// Reads a path's device, free and total bytes: `real_fs`, or a test's fake (#577).
pub type FsReader = fn(&Path) -> Option<(u64, u64, u64)>;

/// `real_fs` with every disk roomy: a host test's sweep never hangs on the machine it runs on.
pub fn roomy_fs(p: &Path) -> Option<(u64, u64, u64)> {
    real_fs(p).map(|(d, _, t)| (d, t, t))
}

/// Whether the filesystem under `p` is short by `floor_line` (#577), and big enough that a
/// sweep could lift it (`short_filesystems`' rule).
pub fn short_here(fs: FsReader, p: &Path) -> bool {
    let line = floor_line();
    fs(p).is_some_and(|(_, f, t)| f < line && t >= line.saturating_mul(2))
}

/// What the floor pass (#577) deletes without a person, in the order it takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Regen {
    /// Build output and compiler caches: any cargo target (a shared one too), `*-target`
    /// caches, ccache, DerivedData.
    Build,
    /// A retired agent's scratch dir; the processes it leaked there are stopped first.
    Retired,
}

/// One floor-pass candidate; candidates sort by class, then oldest first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Regenerable {
    pub class: Regen,
    pub mtime: SystemTime,
    pub path: PathBuf,
}

/// The floor pass's candidates (#577): build output under `cache` (a cargo target, a
/// `*-target` dir), cargo targets anywhere under the agents' scratch `base`, every child of
/// each of `build` (ccache, DerivedData; files there stay), and the `retired` agents'
/// scratch dirs. A dot-name only when it is a removal that failed half way.
pub fn floor_candidates(
    cache: Option<&Path>,
    base: Option<&Path>,
    retired: &[PathBuf],
    build: &[PathBuf],
) -> Vec<Regenerable> {
    let mtime = |p: &Path| {
        // ponytail: the dir's own mtime orders "oldest"; a walk per 5 GB target costs more.
        std::fs::symlink_metadata(p)
            .and_then(|m| m.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH)
    };
    let dirs = |d: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(d)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                // A dot-name is no candidate, except a removal left half way (a failed delete,
                // or a busy dir whose move back failed): tried again under its own probe.
                !n.starts_with('.') || n.ends_with(".agent-fleet-removing")
            })
            .map(|e| e.path())
            .collect()
    };
    let mut out: Vec<PathBuf> = Vec::new();
    if let Some(c) = cache {
        out.extend(dirs(c).into_iter().filter(|d| {
            d.file_name().is_some_and(|n| {
                let n = n.to_string_lossy();
                glob_match("*-target*", &n) || n.ends_with(".agent-fleet-removing")
            }) || std::fs::read_to_string(d.join("CACHEDIR.TAG"))
                .is_ok_and(|t| t.lines().any(|l| l.trim_end() == CARGO_TAG))
        }));
    }
    // Each agent's dir, `<base>/<session>/<name>`, is walked as a scratch root of its own.
    // From each child of an agent's dir: `claude-<uid>/s/<id>/scratchpad` is then three down,
    // under `SCRATCH_MIN_DEPTH`, so a scratchpad itself is never taken.
    for agent in base.into_iter().flat_map(dirs).flat_map(|s| dirs(&s)) {
        if !retired.contains(&agent) {
            for c in dirs(&agent) {
                cargo_targets(&c, 0, &mut out);
            }
        }
    }
    // A cache's child dirs only, and only those shaped like its own: ccache's hex shards and
    // `tmp`, DerivedData's `<Name>-<hash>`. Its files (`ccache.conf`) are a person's settings;
    // a `CCACHE_DIR` pointed somewhere else loses nothing.
    for b in build {
        let derived = b.file_name().is_some_and(|n| n == "DerivedData");
        out.extend(dirs(b).into_iter().filter(|d| {
            let n = d
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if derived {
                n.rsplit_once('-')
                    .is_some_and(|(a, h)| !a.is_empty() && h.len() >= 20)
            } else {
                n == "tmp" || (n.len() == 1 && n.chars().all(|c| c.is_ascii_hexdigit()))
            }
        }));
    }
    let mut c: Vec<Regenerable> = out
        .into_iter()
        .map(|p| Regenerable {
            class: Regen::Build,
            mtime: mtime(&p),
            path: p,
        })
        .collect();
    c.extend(retired.iter().filter(|r| r.is_dir()).map(|r| Regenerable {
        class: Regen::Retired,
        mtime: mtime(r),
        path: r.clone(),
    }));
    c
}

/// The machine's compiler caches the floor pass may empty (#577): ccache's dir and Xcode's
/// DerivedData. A wrong guess costs a rebuild.
pub fn build_caches() -> Vec<PathBuf> {
    // A test's sweep never empties the real compiler caches.
    if cfg!(test) {
        return Vec::new();
    }
    let Some(b) = directories::BaseDirs::new() else {
        return Vec::new();
    };
    let h = b.home_dir();
    std::env::var_os("CCACHE_DIR")
        .map(PathBuf::from)
        .into_iter()
        .chain([
            b.cache_dir().join("ccache"),
            h.join(".ccache"),
            h.join("Library/Developer/Xcode/DerivedData"),
        ])
        .collect()
}

/// Stops the processes a retired agent leaked (#577): only an orphan (`orphan`), never one
/// `kill`'s own guard protects (an agent, a pane, a multiplexer, a fleet daemon) nor this one:
/// TERM, then KILL 2 s on to each still the same orphan.
pub fn stop_leaked(pids: Vec<u32>) {
    match crate::kill::table() {
        Ok(t) => stop_leaked_in(
            &t,
            pids,
            std::process::id(),
            // SAFETY: kill only sends a signal; KILL goes only to a pid that is still the same.
            |p, sig| unsafe {
                libc::kill(p as i32, sig);
            },
            // ponytail: blocks one runtime worker 2 s, once per held retired dir.
            || std::thread::sleep(Duration::from_secs(2)),
            || crate::kill::table().ok(),
        ),
        Err(e) => {
            eprintln!("agent-fleet host: disk floor: leaked pids {pids:?} not stopped: {e:#}")
        }
    }
}

/// Whether `p` is an orphan: its parent is init or a user's service manager, which adopts what
/// a dead pane leaves (#577). A person's shell or tool has its sshd, terminal or shell above it.
fn orphan(t: &crate::kill::Table, p: u32) -> bool {
    t.get(&p).is_some_and(|x| {
        x.ppid == 1
            || t.get(&x.ppid)
                .is_some_and(|q| q.name == "systemd" || q.name == "launchd")
    })
}

fn stop_leaked_in(
    t: &crate::kill::Table,
    pids: Vec<u32>,
    me: u32,
    mut signal: impl FnMut(u32, i32),
    pause: impl Fn(),
    again: impl Fn() -> Option<crate::kill::Table>,
) {
    let ok: Vec<(u32, String)> = pids
        .into_iter()
        .filter(|&p| {
            let skip = if p == me {
                Some("this process".to_string())
            } else if let Some(why) = crate::kill::never_killable(t, p) {
                Some(why)
            } else if !orphan(t, p) {
                // An agent's, a person's: only a leak, adopted by init, is stopped here.
                Some("not an orphan".into())
            } else {
                None
            };
            if let Some(why) = &skip {
                eprintln!("agent-fleet host: disk floor: pid {p} not stopped: {why}");
            }
            skip.is_none()
        })
        .filter_map(|p| t.get(&p).map(|x| (p, x.name.clone())))
        .collect();
    if ok.is_empty() {
        return;
    }
    for (p, _) in &ok {
        eprintln!("agent-fleet host: disk floor: TERM to leaked pid {p}");
        signal(*p, libc::SIGTERM);
    }
    pause();
    // KILL only what is still the same orphan: a pid freed by TERM may be reused in the pause.
    let Some(t2) = again() else {
        return;
    };
    for (p, name) in &ok {
        if t2.get(p).is_some_and(|x| &x.name == name) && orphan(&t2, *p) {
            eprintln!("agent-fleet host: disk floor: KILL to leaked pid {p}");
            signal(*p, libc::SIGKILL);
        }
    }
}

/// The floor pass (#577): while the filesystem under a candidate has less than `floor` bytes
/// free (`free`, `None` unreadable: skipped), delete it, in `cands`' order, when nothing has it
/// open: no age, grace or person waited for. A retired agent's dir goes only while
/// `still_retired` says so; one that something holds has those holders stopped (`stop`) and is
/// tried once more. What stays lands in `rep.kept`.
pub async fn relieve(
    mut cands: Vec<Regenerable>,
    floor: u64,
    free: impl Fn(&Path) -> Option<u64>,
    probe: Prober,
    stop: impl Fn(Vec<u32>),
    still_retired: impl Fn(&Path) -> bool,
    rep: &mut Report,
) {
    cands.sort();
    for c in cands {
        let path = c.path.display().to_string();
        if c.class == Regen::Retired && !still_retired(&c.path) {
            continue;
        }
        match free(&c.path) {
            Some(f) if f >= floor => continue,
            Some(_) => {}
            None => {
                rep.kept
                    .push((path, 0, "unproven: free space unreadable".into()));
                continue;
            }
        }
        let mut got = crate::cache::remove_unused_with(&c.path, probe).await;
        let mut held = Vec::new();
        if c.class == Regen::Retired && matches!(got, Ok(None)) {
            match probe(&c.path).await {
                Ok(p) => {
                    held = p.holders.clone();
                    stop(p.holders);
                    got = crate::cache::remove_unused_with(&c.path, probe).await;
                }
                Err(e) => got = Err(e),
            }
        }
        let bytes = || crate::tmpdir::size(&c.path);
        match got {
            Ok(Some(f)) => {
                eprintln!(
                    "agent-fleet host: disk floor: removed {path} ({} bytes)",
                    f.bytes
                );
                rep.freed += f.bytes;
                rep.removed
                    .push(format!("{path} ({:.1} GB)", f.bytes as f64 / 1e9));
            }
            Ok(None) if held.is_empty() => rep.kept.push((path, bytes(), "in use".into())),
            Ok(None) => rep.kept.push((
                path,
                bytes(),
                format!("in use; leaked pids {held:?} not stopped (host log says why)"),
            )),
            Err(e) => rep.kept.push((path, bytes(), format!("unproven: {e}"))),
        }
    }
}

/// The one decision card (#577) a host sends when it is still under the floor once every
/// regenerable thing is gone: what is left, largest first, with sizes, for one ask. `None`
/// when nothing is short.
pub fn floor_card(short: &[String], kept: &[(String, u64, String)]) -> Option<String> {
    if short.is_empty() {
        return None;
    }
    if kept.is_empty() {
        return Some(format!(
            "DECIDE disk floor: still short after every regenerable thing was removed ({}), \
             and nothing the fleet tracks is left: the space is used outside the fleet \
             (Docker, a person's own files). Raise ONE ask to free it there.",
            short.join("; ")
        ));
    }
    let mut k: Vec<_> = kept.iter().collect();
    k.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut t = format!(
        "DECIDE disk floor: still short after every regenerable thing was removed ({}). \
         What is left holds work that exists nowhere else, or is in use; raise ONE ask with \
         these sizes:",
        short.join("; ")
    );
    for (p, b, w) in k {
        t.push_str(&format!("\n{p} ({:.1} GB): {w}", *b as f64 / 1e9));
    }
    Some(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("af-sweep-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::canonicalize(&d).unwrap()
    }

    fn sh(dir: &Path, args: &[&str]) {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            ok.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&ok.stderr)
        );
    }

    /// A repo with one commit and a linked tree `wt`; `pushed` puts HEAD on a remote ref.
    fn repo_with_tree(root: &Path, wt: &str, pushed: bool) -> (PathBuf, PathBuf) {
        let repo = root.join("repo");
        if !repo.exists() {
            std::fs::create_dir_all(&repo).unwrap();
            sh(&repo, &["init", "-q", "-b", "main"]);
            sh(&repo, &["commit", "-q", "--allow-empty", "-m", "c"]);
            sh(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        }
        let tree = root.join(wt);
        sh(
            &repo,
            &["worktree", "add", "-q", "--detach", &tree.to_string_lossy()],
        );
        if !pushed {
            sh(&tree, &["commit", "-q", "--allow-empty", "-m", "local"]);
        }
        (repo, tree)
    }

    /// A detached tree of a repo whose `main` (on `origin/main`) has the initialized submodules
    /// `names`, each at a commit on its remote.
    fn tree_with_submodules(root: &Path, names: &[&str]) -> PathBuf {
        let file = ["-c", "protocol.file.allow=always"];
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        sh(&repo, &["init", "-q", "-b", "main"]);
        for n in names {
            let up = root.join(format!("up-{n}"));
            std::fs::create_dir_all(&up).unwrap();
            sh(&up, &["init", "-q", "-b", "main"]);
            sh(&up, &["commit", "-q", "--allow-empty", "-m", "up"]);
            let url = up.to_string_lossy();
            sh(
                &repo,
                &[&file[..], &["submodule", "add", "-q", &url, n]].concat(),
            );
        }
        sh(&repo, &["commit", "-qm", "subs"]);
        sh(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        let tree = root.join("x-1-gate");
        sh(
            &repo,
            &["worktree", "add", "-q", "--detach", &tree.to_string_lossy()],
        );
        sh(
            &tree,
            &[&file[..], &["submodule", "update", "-q", "--init"]].concat(),
        );
        tree
    }

    fn tree_with_submodule(root: &Path) -> PathBuf {
        tree_with_submodules(root, &["s"])
    }

    fn head(tree: &Path) -> String {
        let o = std::process::Command::new("git")
            .arg("-C")
            .arg(tree)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    fn idle_probe() -> Prober {
        |_| Box::pin(async { Ok(Probe::default()) })
    }

    fn busy_probe() -> Prober {
        |_| {
            Box::pin(async {
                Ok(Probe {
                    holders: vec![1],
                    unseen: vec![],
                })
            })
        }
    }

    fn old(p: &Path) {
        let t = SystemTime::now() - Duration::from_secs(8 * 3600);
        let mut files = vec![p.to_path_buf(), p.join(".git")];
        if let Ok(g) = std::fs::read_to_string(p.join(".git"))
            && let Some(dir) = g.trim().strip_prefix("gitdir:")
        {
            files.extend(["HEAD", "index", "logs/HEAD"].map(|f| PathBuf::from(dir.trim()).join(f)));
        }
        for f in files.iter().filter(|f| f.exists()) {
            std::fs::File::open(f).unwrap().set_modified(t).unwrap();
        }
    }

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn attribution_records_extra_linked_trees_only() {
        let root = tmp("attr");
        let (_, extra) = repo_with_tree(&root, "extra", true);
        let (_, own) = repo_with_tree(&root, "own", true);
        let main = root.join("repo");
        let mut a = Attribution::new();
        let tops = [
            extra.display().to_string(),
            own.display().to_string(),
            main.display().to_string(),
        ];
        assert!(record(
            &mut a,
            "agent:h/s/x-1",
            Some(&own.display().to_string()),
            &tops
        ));
        assert_eq!(a["agent:h/s/x-1"], set(&[&extra.display().to_string()]));
        assert!(
            !record(&mut a, "agent:h/s/x-1", None, &tops[..1]),
            "nothing new the second time"
        );
    }

    #[test]
    fn a_tree_named_for_the_agent_and_made_while_it_was_up_is_claimed() {
        let root = tmp("claim");
        let (repo, dir_named) = repo_with_tree(&root, "x-1-extra", true);
        let branch_named = root.join("scratch");
        sh(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                &branch_named.to_string_lossy(),
                "-b",
                "x-1-feat",
            ],
        );
        let now = chrono::Utc::now();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/x-1".into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Working,
                since: now - chrono::Duration::hours(1),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        let dir = dir_named.display().to_string();
        assert_eq!(
            claim(&s, "h", &dir, None, now).as_deref(),
            Some("agent:h/s/x-1"),
            "the directory names it"
        );
        let bdir = branch_named.display().to_string();
        assert_eq!(
            claim(&s, "h", &bdir, Some("x-1-feat"), now).as_deref(),
            Some("agent:h/s/x-1"),
            "the branch names it"
        );
        assert_eq!(
            claim(&s, "other", &dir, None, now),
            None,
            "another host's tree is nobody's here"
        );
        // A down agent's up stretch is its spawn's landing to its `gone`.
        let mut s = State::default();
        let at = now - chrono::Duration::hours(2);
        let sp = landed(spawn_of("agent:h/s/x-1", at), at);
        s.spawns.insert("p".into(), sp);
        s.agents
            .insert_away("agent:h/s/x-1".into(), now + chrono::Duration::hours(1));
        assert_eq!(
            claim(&s, "h", &dir, None, now).as_deref(),
            Some("agent:h/s/x-1"),
            "made inside the up stretch, the agent since down"
        );
    }

    #[test]
    fn a_tree_made_before_the_agent_came_up_is_not_its() {
        let root = tmp("early");
        let (_, tree) = repo_with_tree(&root, "x-1-extra", true);
        let now = chrono::Utc::now();
        let t = tree.display().to_string();
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/x-1".into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Working,
                since: now + chrono::Duration::hours(1),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        assert_eq!(claim(&s, "h", &t, None, now), None, "up only later");
        let mut s = State::default();
        let at = now + chrono::Duration::hours(2);
        let sp = landed(spawn_of("agent:h/s/x-1", at), at);
        s.spawns.insert("p".into(), sp);
        s.agents
            .insert_away("agent:h/s/x-1".into(), now + chrono::Duration::hours(3));
        assert_eq!(claim(&s, "h", &t, None, now), None, "long before the spawn");
        let s = State::default();
        assert_eq!(
            claim(&s, "h", &t, None, now),
            None,
            "unknown agent, unproven"
        );
    }

    #[test]
    fn a_down_record_lost_means_nothing_was_proven_up() {
        // #502: a host restart can lose the `agent.down`; with no down on record the up
        // stretch is unbounded, so nothing proves the tree was made while it was up.
        let root = tmp("nodown");
        let (_, tree) = repo_with_tree(&root, "x-1-nodown", true);
        let now = chrono::Utc::now();
        let mut s = State::default();
        let mut sp = spawn_of("agent:h/s/x-1", now - chrono::Duration::hours(2));
        sp.set_answered_for_test(Some(now - chrono::Duration::hours(2)));
        s.spawns.insert("p".into(), sp);
        let t = tree.display().to_string();
        assert_eq!(
            claim(&s, "h", &t, None, now),
            None,
            "no down on record: unproven"
        );
    }

    #[test]
    fn a_tree_named_for_two_agents_is_nobodys() {
        let root = tmp("two");
        let (_, tree) = repo_with_tree(&root, "x-1-shots-x", true);
        let now = chrono::Utc::now();
        let mut s = State::default();
        for a in ["agent:h/s/x-1", "agent:h/s/x-1-shots"] {
            s.agents.insert(
                a.into(),
                crate::state::Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: crate::event::AgentState::Working,
                    since: now - chrono::Duration::hours(1),
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        }
        assert_eq!(
            claim(&s, "h", &tree.display().to_string(), None, now),
            None,
            "x-1 and x-1-shots both claim it"
        );
    }

    #[test]
    fn a_marked_extra_tree_is_fleet_made() {
        let root = tmp("mark");
        let (repo, tree) = repo_with_tree(&root, "extra", true);
        let t = tree.display().to_string();
        let r = repo.display().to_string();
        assert!(!crate::scan::fleet_marked(&t, Some(&r)));
        mark(&t, "agent:h/s/x-1");
        assert_eq!(
            crate::scan::marked_agent(&t).as_deref(),
            Some("agent:h/s/x-1")
        );
        assert!(crate::scan::fleet_marked(&t, Some(&r)));
    }

    #[test]
    fn attribution_file_roundtrips_and_a_bad_one_is_moved_aside() {
        let d = tmp("file");
        let mut a = Attribution::new();
        a.entry("agent:h/s/x-1".into())
            .or_default()
            .insert("/t".into());
        save(&d, &a).unwrap();
        assert_eq!(load(&d), a);
        std::fs::write(d.join(FILE), "{nope").unwrap();
        assert!(load(&d).is_empty());
        assert!(!d.join(FILE).exists());
        assert!(
            std::fs::read_dir(&d)
                .unwrap()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().contains(".bad-"))
        );
    }

    #[test]
    fn the_schedule_runs_on_pressure_every_30_minutes_and_daily_and_survives_a_restart() {
        let d = tmp("sched");
        let mut s = Schedule::default();
        assert_eq!(
            s.due(false, None, false, DAILY, 1000, &d),
            Some("interval"),
            "first scan"
        );
        assert_eq!(
            s.due(false, None, false, DAILY, 1060, &d),
            None,
            "no pressure, no sweep"
        );
        assert_eq!(
            s.due(true, None, false, DAILY, 1060, &d),
            Some("disk pressure")
        );
        assert_eq!(
            s.due(true, None, false, DAILY, 1660, &d),
            None,
            "inside 30 minutes"
        );
        assert_eq!(
            s.due(true, None, false, DAILY, 1060 + 1800, &d),
            Some("disk pressure")
        );
        let day = 1060 + 1800 + 24 * 3600;
        assert_eq!(s.due(false, None, false, DAILY, day, &d), Some("interval"));
        let mut again = Schedule::load(&d);
        assert_eq!(
            again.due(false, None, false, DAILY, day + 60, &d),
            None,
            "a restart is not a daily sweep"
        );
    }

    #[test]
    fn a_host_runs_the_asks_for_it_or_every_host_it_has_not_answered_within_an_hour() {
        use crate::event::SweepResult;
        use crate::state::DiskSweep;
        let now = chrono::Utc::now();
        let ask = |host: Option<&str>, age: i64, answered: &[&str]| DiskSweep {
            by: "agent:x/s/a".into(),
            since: now - chrono::Duration::minutes(age),
            host: host.map(str::to_string),
            results: answered
                .iter()
                .map(|h| {
                    let r = SweepResult {
                        host: h.to_string(),
                        report: String::new(),
                    };
                    (h.to_string(), r)
                })
                .collect(),
        };
        let mut s = State::default();
        for (id, a) in [
            ("all", ask(None, 1, &[])),
            ("mine", ask(Some("h"), 1, &[])),
            ("theirs", ask(Some("other"), 1, &[])),
            ("done", ask(None, 1, &["h"])),
            ("stale", ask(Some("h"), 61, &[])),
            ("sent", ask(Some("h"), 1, &[])),
        ] {
            s.disk_sweeps.insert(id.into(), a);
        }
        let sent: HashSet<String> = ["sent".to_string()].into();
        assert_eq!(asked_of(&s, "h", now, &sent), ["all", "mine"]);
    }

    #[tokio::test]
    async fn the_asker_prints_each_hosts_report_as_it_lands_and_names_the_silent_ones() {
        use crate::event::SweepResult;
        use crate::state::DiskSweep;
        let polls = std::sync::atomic::AtomicUsize::new(0);
        let fetch = || {
            let n = polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                let mut s = State::default();
                let mut a = DiskSweep {
                    by: "host:me".into(),
                    since: chrono::Utc::now(),
                    host: None,
                    results: BTreeMap::new(),
                };
                if n >= 1 {
                    let r = SweepResult {
                        host: "h1".into(),
                        report: "disk sweep (asked): freed 2.0 GB".into(),
                    };
                    a.results.insert("h1".into(), r);
                }
                s.disk_sweeps.insert("id".into(), a);
                Ok(s)
            }
        };
        let mut got = Vec::new();
        let hosts = ["h1".to_string(), "h2".to_string()];
        let poll = Duration::from_millis(5);
        let e = wait_asked(
            fetch,
            "id",
            &hosts,
            poll,
            Duration::from_millis(60),
            |h, r| got.push(format!("{h}: {r}")),
        )
        .await
        .unwrap_err();
        assert_eq!(got, ["h1: disk sweep (asked): freed 2.0 GB"], "once each");
        assert!(format!("{e:#}").contains("h2"), "{e:#}");
        let one = ["h1".to_string()];
        let mut n = 0;
        wait_asked(fetch, "id", &one, poll, Duration::from_secs(5), |_, _| {
            n += 1
        })
        .await
        .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn a_tell_repeats_no_kept_line_but_says_every_removal() {
        let mut rep = Report::default();
        rep.removed.push("/t/a (1.0 GB)".into());
        rep.kept.push(("/t/b".into(), 5, "dirty".into()));
        rep.kept.push(("/t/c".into(), 5, "in use".into()));
        let (tell, fresh) = rep.untold(&HashSet::new());
        assert_eq!(tell.kept.len(), 2);
        let told: HashSet<String> = fresh.into_iter().collect();
        let mut again = Report::default();
        again.kept.push(("/t/b".into(), 5, "dirty".into()));
        again.kept.push(("/t/c".into(), 5, "held by pid 7".into()));
        let (tell, fresh) = again.untold(&told);
        assert_eq!(
            tell.kept,
            [("/t/c".to_string(), 5, "held by pid 7".to_string())],
            "a new reason is news"
        );
        assert_eq!(fresh.len(), 1);
        let (tell, _) = rep.untold(&told);
        assert!(
            !tell.empty() && tell.kept.is_empty(),
            "the removal is still said"
        );
    }

    #[test]
    fn free_space_is_read_once_per_filesystem_and_said_before_and_after() {
        let roots: Vec<PathBuf> = ["/home/u", "/tmp", "/var/tmp", "/gone"]
            .map(PathBuf::from)
            .into();
        let at = |free_tmp: u64| {
            move |p: &Path| match p.to_str()? {
                "/home/u" => Some((1, 10_000_000_000, 100_000_000_000)),
                "/tmp" | "/var/tmp" => Some((2, free_tmp, 80_000_000_000)),
                _ => None,
            }
        };
        let before = free_by_fs(&roots, at(1_000_000_000));
        assert_eq!(
            before,
            [
                (PathBuf::from("/home/u"), 1, 10_000_000_000),
                (PathBuf::from("/tmp"), 2, 1_000_000_000)
            ]
        );
        let after = free_by_fs(&roots, at(4_250_000_000));
        assert_eq!(
            free_lines(&before, &after),
            [
                "free on /home/u: 10.0 GB → 10.0 GB (+0.0)",
                "free on /tmp: 1.0 GB → 4.2 GB (+3.2)"
            ]
        );
    }

    #[test]
    fn the_interval_is_the_machines_and_an_ask_runs_now_whatever_the_timers_say() {
        let d = tmp("sched-every");
        let every = Duration::from_secs(3 * 3600);
        let mut s = Schedule::default();
        assert_eq!(s.due(false, None, false, every, 1000, &d), Some("interval"));
        assert_eq!(
            s.due(false, None, false, every, 1000 + 3 * 3600 - 60, &d),
            None
        );
        assert_eq!(
            s.due(false, None, false, every, 1000 + 3 * 3600, &d),
            Some("interval")
        );
        let t = 1000 + 3 * 3600;
        assert_eq!(s.due(false, None, true, every, t + 60, &d), Some("asked"));
        assert_eq!(
            s.due(true, None, true, every, t + 120, &d),
            Some("asked"),
            "no 30-minute wait"
        );
        assert_eq!(
            s.due(false, None, false, every, t + 180, &d),
            None,
            "an ask counts as the interval's sweep"
        );
    }

    #[test]
    fn a_retire_starts_one_sweep_once_its_trees_can_be_idle_at_most_every_30_minutes() {
        let d = tmp("sched-retire");
        let idle = TREE_IDLE.as_secs() as i64;
        let mut s = Schedule::default();
        assert_eq!(s.due(false, None, false, DAILY, 1000, &d), Some("interval"));
        assert_eq!(
            s.due(false, Some(1050), false, DAILY, 1060, &d),
            None,
            "its trees are too new"
        );
        assert_eq!(
            s.due(false, Some(1050), false, DAILY, 1050 + idle, &d),
            Some("retire")
        );
        assert_eq!(
            s.due(false, Some(1050), false, DAILY, 1110 + idle, &d),
            None,
            "that retire is swept"
        );
        assert_eq!(
            s.due(false, Some(1100), false, DAILY, 1200 + idle, &d),
            None,
            "inside 30 minutes"
        );
        assert_eq!(
            s.due(false, Some(1100), false, DAILY, 1050 + idle + 1800, &d),
            Some("retire")
        );
        let mut swept = Schedule::default();
        assert_eq!(
            swept.due(false, None, false, DAILY, 5000 + idle, &d),
            Some("interval")
        );
        assert_eq!(
            swept.due(false, Some(5000), false, DAILY, 5060 + idle, &d),
            None,
            "a sweep ran after its trees could be idle"
        );
    }

    #[tokio::test]
    async fn a_retire_reaps_the_cargo_target() {
        let root = tmp("reap");
        let cache = root.join("cache");
        let target = cache.join("agent-fleet-target-x-1");
        std::fs::create_dir_all(target.join("debug")).unwrap();
        std::fs::write(target.join("debug/f"), vec![0u8; 1000]).unwrap();
        let rep = reap_retired("agent:h/s/x-1", &set(&[]), Some(&cache), idle_probe()).await;
        assert!(!target.exists(), "{rep:?}");
        assert!(rep.kept.is_empty(), "{rep:?}");
        assert!(rep.freed >= 1000);
    }

    #[tokio::test]
    async fn the_orphan_sweep_honours_age_use_live_agents_and_the_shared_target() {
        let root = tmp("orphan");
        let scratch = root.join("claude-1");
        std::fs::create_dir_all(&scratch).unwrap();
        let (_, clean) = repo_with_tree(&scratch, "clean", true);
        let (_, fresh) = repo_with_tree(&scratch, "fresh", true);
        let (_, livetree) = repo_with_tree(&scratch, "live", true);
        for t in [&clean, &livetree] {
            old(t);
        }
        let mut a = Attribution::new();
        a.entry("agent:h/s/live-1".into())
            .or_default()
            .insert(livetree.display().to_string());
        let cache = root.join("cache");
        for n in [
            "agent-fleet-target",
            "agent-fleet-target-dead-1",
            "agent-fleet-target-live-1",
            "agent-fleet-target-new-1",
        ] {
            std::fs::create_dir_all(cache.join(n)).unwrap();
            std::fs::write(cache.join(n).join("f"), "x").unwrap();
        }
        for n in [
            "agent-fleet-target",
            "agent-fleet-target-dead-1",
            "agent-fleet-target-live-1",
        ] {
            old(&cache.join(n));
        }
        let trees = [clean.clone(), fresh.clone(), livetree.clone()];
        let rep = sweep_orphans(
            &trees,
            &a,
            &set(&["agent:h/s/live-1"]),
            &set(&["live-1"]),
            Some(&cache),
            idle_probe(),
            no_pr,
        )
        .await;
        assert!(!clean.exists(), "{rep:?}");
        assert!(fresh.exists(), "too new");
        assert!(livetree.exists(), "live agent's");
        assert!(!cache.join("agent-fleet-target-dead-1").exists());
        assert!(cache.join("agent-fleet-target-live-1").exists());
        assert!(
            cache.join("agent-fleet-target-new-1").exists(),
            "under an hour old"
        );
        assert!(
            cache.join("agent-fleet-target").exists(),
            "the shared target is never a candidate"
        );
        let rep = sweep_orphans(
            &[clean],
            &a,
            &set(&[]),
            &set(&[]),
            None,
            busy_probe(),
            no_pr,
        )
        .await;
        assert!(rep.removed.is_empty(), "{rep:?}");
    }

    type Answer<'a> = Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>>;

    fn no_pr<'a>(_: &'a Path, _: &'a str) -> Answer<'a> {
        Box::pin(async { Ok(false) })
    }

    /// A closed PR heads `sha` only when `sha` is the tree's own HEAD: a caller that asks
    /// about another commit gets no proof.
    fn a_pr<'a>(tree: &'a Path, sha: &'a str) -> Answer<'a> {
        Box::pin(async move { Ok(git(tree, &["rev-parse", "HEAD"]).await?.trim() == sha) })
    }

    fn gh_down<'a>(_: &'a Path, _: &'a str) -> Answer<'a> {
        Box::pin(async { Err("gh: not logged in".into()) })
    }

    #[tokio::test]
    async fn a_detached_tree_outside_the_scratch_root_goes_under_the_same_proof() {
        let root = tmp("detached");
        let scratch = root.join("claude-1");
        std::fs::create_dir_all(&scratch).unwrap();
        let (_, gate) = repo_with_tree(&root, "x-1-gate", true);
        let (_, dirty) = repo_with_tree(&root, "x-2-gate", true);
        std::fs::write(dirty.join("new"), "work").unwrap();
        let (_, local) = repo_with_tree(&root, "x-3-gate", false);
        let (_, marked) = repo_with_tree(&root, "x-4-gate", true);
        mark(&marked.to_string_lossy(), "agent:h/s/live-1");
        for t in [&gate, &dirty, &local, &marked] {
            old(t);
        }
        let trees = [gate.clone(), dirty.clone(), local.clone(), marked.clone()];
        let rep = sweep_orphans(
            &trees,
            &Attribution::new(),
            &set(&["agent:h/s/live-1"]),
            &set(&["live-1"]),
            None,
            idle_probe(),
            no_pr,
        )
        .await;
        assert!(!gate.exists(), "clean, pushed, idle, detached: {rep:?}");
        assert!(dirty.exists(), "an untracked file is work");
        assert!(local.exists(), "a commit on no remote and no PR");
        assert!(marked.exists(), "marked for a live agent");
        let why = |t: &Path| {
            rep.kept
                .iter()
                .find(|(p, ..)| Path::new(p) == t)
                .map(|(_, _, w)| w.clone())
        };
        assert_eq!(why(&dirty).as_deref(), Some("dirty"), "{rep:?}");
        assert_eq!(why(&local).as_deref(), Some("unpushed"), "{rep:?}");
        assert_eq!(why(&marked), None, "a live agent's tree is not news");
    }

    #[tokio::test]
    async fn a_head_that_is_a_closed_prs_tip_counts_as_pushed() {
        let root = tmp("prhead");
        let scratch = root.join("claude-1");
        std::fs::create_dir_all(&scratch).unwrap();
        let (_, squashed) = repo_with_tree(&root, "x-1-check", false);
        let (_, dirty) = repo_with_tree(&root, "x-2-check", false);
        std::fs::write(dirty.join("new"), "work").unwrap();
        for t in [&squashed, &dirty] {
            old(t);
        }
        let rep = sweep_orphans(
            &[squashed.clone(), dirty.clone()],
            &Attribution::new(),
            &set(&[]),
            &set(&[]),
            None,
            idle_probe(),
            a_pr,
        )
        .await;
        assert!(!squashed.exists(), "{rep:?}");
        assert!(
            dirty.exists(),
            "a PR head is no excuse for uncommitted work"
        );
        assert_eq!(rep.kept.len(), 1, "{rep:?}");
        assert_eq!(rep.kept[0].2, "dirty");
        let (_, local) = repo_with_tree(&root, "x-3-check", false);
        old(&local);
        let rep = sweep_orphans(
            std::slice::from_ref(&local),
            &Attribution::new(),
            &set(&[]),
            &set(&[]),
            None,
            idle_probe(),
            gh_down,
        )
        .await;
        assert!(local.exists());
        assert_eq!(
            rep.kept[0].2, "unpushed; PR lookup failed: gh: not logged in",
            "a failed lookup says so"
        );
    }

    #[tokio::test]
    async fn a_proved_tree_with_clean_pushed_submodules_goes() {
        let tree = tree_with_submodule(&tmp("sub-clean"));
        old(&tree);
        let rep = sweep_orphans(
            std::slice::from_ref(&tree),
            &Attribution::new(),
            &set(&[]),
            &set(&[]),
            None,
            idle_probe(),
            no_pr,
        )
        .await;
        assert!(
            !tree.exists(),
            "git alone refuses any tree with a submodule: {rep:?}"
        );
        assert_eq!(rep.removed.len(), 1, "{rep:?}");
    }

    #[tokio::test]
    async fn the_removal_rechecks_and_never_forces_past_submodule_work() {
        // Untracked work in the submodule.
        let tree = tree_with_submodule(&tmp("sub-untracked"));
        let h = head(&tree);
        std::fs::write(tree.join("s/new.txt"), "work").unwrap();
        assert!(remove_tree(&tree, &h).await.is_err());
        assert!(tree.join("s/new.txt").exists());
        // A commit only the submodule has, on a side branch: its status is clean.
        let tree = tree_with_submodule(&tmp("sub-side"));
        let h = head(&tree);
        let s = tree.join("s");
        sh(&s, &["checkout", "-qb", "side"]);
        sh(&s, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        sh(&s, &["checkout", "-q", "-"]);
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("on no remote"), "{e}");
        assert!(tree.exists());
        // Hidden by `submodule.s.ignore = all`, still seen.
        let tree = tree_with_submodule(&tmp("sub-ignored"));
        let h = head(&tree);
        sh(&tree, &["config", "submodule.s.ignore", "all"]);
        std::fs::write(tree.join("s/new.txt"), "work").unwrap();
        assert!(remove_tree(&tree, &h).await.is_err());
        assert!(tree.join("s/new.txt").exists());
        // HEAD moved since the proof.
        let tree = tree_with_submodule(&tmp("sub-moved"));
        let h = head(&tree);
        sh(&tree, &["commit", "-q", "--allow-empty", "-m", "since"]);
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("HEAD moved"), "{e}");
        assert!(tree.exists());
    }

    #[tokio::test]
    async fn a_commit_only_a_nested_or_deinited_submodule_holds_keeps_the_tree() {
        let file = ["-c", "protocol.file.allow=always"];
        // A nested submodule `s/n` with a commit on a side branch only it has.
        let root = tmp("sub-nested");
        let tree = tree_with_submodule(&root);
        let inner = root.join("up-n");
        std::fs::create_dir_all(&inner).unwrap();
        sh(&inner, &["init", "-q", "-b", "main"]);
        sh(&inner, &["commit", "-q", "--allow-empty", "-m", "n"]);
        let s = tree.join("s");
        let url = inner.to_string_lossy();
        sh(
            &s,
            &[&file[..], &["submodule", "add", "-q", &url, "n"]].concat(),
        );
        let n = s.join("n");
        sh(&n, &["checkout", "-qb", "side"]);
        sh(&n, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        sh(&n, &["checkout", "-q", "-"]);
        let e = crate::retire::repos_pushed(&tree, false).unwrap_err();
        assert!(
            e.contains("on no remote") || e.contains("uncommitted"),
            "{e}"
        );
        // A deinited submodule `b` whose git dir keeps a local commit, beside a clean `a`.
        let tree = tree_with_submodules(&tmp("sub-deinit"), &["a", "b"]);
        let h = head(&tree);
        let b = tree.join("b");
        sh(&b, &["checkout", "-qb", "side"]);
        sh(&b, &["commit", "-q", "--allow-empty", "-m", "only here"]);
        sh(&b, &["checkout", "-q", "-"]);
        sh(&tree, &["submodule", "deinit", "-q", "-f", "b"]);
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("on no remote"), "{e}");
        assert!(tree.exists());
        // An untracked file hidden by `status.showUntrackedFiles = no`.
        let tree = tree_with_submodule(&tmp("sub-hidden"));
        let h = head(&tree);
        sh(&tree, &["config", "status.showUntrackedFiles", "no"]);
        std::fs::write(tree.join("new.txt"), "work").unwrap();
        assert!(remove_tree(&tree, &h).await.is_err());
        assert!(tree.join("new.txt").exists());
        // A submodule commit only its reflog holds: made on a detached HEAD, then the gitlink's
        // commit checked out again.
        let tree = tree_with_submodule(&tmp("sub-reflog"));
        let h = head(&tree);
        let s = tree.join("s");
        sh(&s, &["checkout", "-q", "--detach"]);
        sh(&s, &["commit", "-q", "--allow-empty", "-m", "reflog only"]);
        sh(&s, &["checkout", "-q", "HEAD~1"]);
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("only a reflog"), "{e}");
        assert!(tree.exists());
        // An untracked file the submodule's own `status.showUntrackedFiles = no` hides from the
        // superproject's status: only the per-submodule check sees it.
        let tree = tree_with_submodule(&tmp("sub-own-hidden"));
        let h = head(&tree);
        sh(
            &tree.join("s"),
            &["config", "status.showUntrackedFiles", "no"],
        );
        std::fs::write(tree.join("s/new.txt"), "work").unwrap();
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("uncommitted or untracked"), "{e}");
        assert!(tree.join("s/new.txt").exists());
        // A gitlink whose repository is embedded (a `.git/` directory in the tree, not under
        // `modules/`), with a commit only its reflog holds.
        let root = tmp("sub-embedded");
        let tree = tree_with_submodule(&root);
        let e2 = tree.join("e");
        sh(
            &tree,
            &["clone", "-q", &root.join("up-s").to_string_lossy(), "e"],
        );
        sh(&tree, &["add", "e"]);
        sh(&tree, &["commit", "-qm", "embedded"]);
        let h = head(&tree);
        sh(&e2, &["checkout", "-q", "--detach"]);
        sh(&e2, &["commit", "-q", "--allow-empty", "-m", "reflog only"]);
        sh(&e2, &["checkout", "-q", "HEAD~1"]);
        let e = remove_tree(&tree, &h).await.unwrap_err();
        assert!(e.contains("only a reflog"), "{e}");
        assert!(e2.join(".git").is_dir());
        // Clean, everything pushed: the walk proves it.
        let tree = tree_with_submodules(&tmp("sub-walk-ok"), &["a", "b"]);
        assert_eq!(crate::retire::repos_pushed(&tree, false), Ok(()));
    }

    #[tokio::test]
    async fn a_rebase_or_bisect_stopped_in_a_tree_keeps_it() {
        let root = tmp("midway");
        for mark in ["BISECT_LOG", "rebase-merge", "rebase-apply"] {
            let (_, t) = repo_with_tree(&root, &format!("x-{mark}"), true);
            let gd = crate::scan::worktree_gitdir(&t.to_string_lossy()).unwrap();
            if mark == "BISECT_LOG" {
                std::fs::write(gd.join(mark), "git bisect start\n").unwrap();
            } else {
                std::fs::create_dir(gd.join(mark)).unwrap();
            }
            old(&t);
            let rep = sweep_orphans(
                std::slice::from_ref(&t),
                &Attribution::new(),
                &set(&[]),
                &set(&[]),
                None,
                idle_probe(),
                no_pr,
            )
            .await;
            assert!(t.exists(), "{mark}: {rep:?}");
            assert_eq!(rep.kept[0].2, "a rebase or bisect in progress", "{mark}");
        }
    }

    #[test]
    fn every_filesystem_the_fleet_writes_to_is_checked_once() {
        // `/` and `/tmp` share a device; `/home` is its own; `/run` is a 4 GB RAM disk.
        let fs = |p: &Path| match p.to_str()? {
            "/" | "/tmp" => Some((1, 900_000_000, 82_000_000_000)),
            "/home" => Some((2, 12_000_000_000, 122_000_000_000)),
            "/run" => Some((3, 100_000_000, 4_000_000_000)),
            _ => None,
        };
        let roots = ["/home", "/tmp", "/", "/run", "/gone"].map(PathBuf::from);
        let floor = 5_000_000_000;
        assert_eq!(
            short_filesystems(&roots, floor, fs),
            vec!["/tmp: 0.9 GB free".to_string()],
            "one line per short device, named by the first root on it; never one too small \
             to ever clear the floor"
        );
        assert!(short_filesystems(&roots, 50_000_000, fs).is_empty());
    }

    #[test]
    fn docker_reclaimed_sizes_parse() {
        assert_eq!(
            docker_reclaimed("Deleted: x\nTotal reclaimed space: 5.514GB\n"),
            Some(5_514_000_000)
        );
        assert_eq!(docker_reclaimed("Total reclaimed space: 0B"), Some(0));
        assert_eq!(
            docker_reclaimed("Total reclaimed space: 80.92MB"),
            Some(80_920_000)
        );
        assert_eq!(
            docker_reclaimed("Total reclaimed space: 12kB"),
            Some(12_000)
        );
        assert_eq!(docker_reclaimed("nothing"), None);
    }

    /// A fake `docker` answering the context `endpoint`, each prune with `prune_out` and exit
    /// `rc`, logging every prune argv to `<root>/calls`.
    fn fake_docker(root: &Path, endpoint: &str, prune_out: &str, rc: u8) -> String {
        use std::os::unix::fs::PermissionsExt;
        let bin = root.join("docker");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nif [ \"$1\" = context ]; then echo '{endpoint}'; exit 0; fi\n\
                 if [ \"$1\" = info ]; then echo /data/docker; exit 0; fi\n\
                 echo \"$@\" >> '{}'\necho '{prune_out}'; echo '{prune_out}' >&2; exit {rc}\n",
                root.join("calls").display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        bin.to_string_lossy().into_owned()
    }

    fn short_data(p: &Path) -> bool {
        p == Path::new("/data/docker")
    }

    #[tokio::test]
    async fn docker_is_left_alone_when_its_disk_has_room_or_docker_host_is_remote() {
        let root = tmp("docker-room");
        let ok = "Total reclaimed space: 1.5GB";
        let bin = fake_docker(&root, "unix:///var/run/docker.sock", ok, 0);
        let mut rep = Report::default();
        docker_prune_with(&bin, None, |_| false, &mut rep).await;
        docker_prune_with(&bin, Some("tcp://build-box:2375"), short_data, &mut rep).await;
        assert!(rep.empty(), "{rep:?}");
        assert!(!root.join("calls").exists(), "nothing pruned");
    }

    #[tokio::test]
    async fn docker_prunes_stopped_containers_then_unused_images_never_volumes() {
        let root = tmp("docker");
        let ok = "Total reclaimed space: 1.5GB";
        let mut rep = Report::default();
        docker_prune_with(
            &fake_docker(&root, "unix:///var/run/docker.sock", ok, 0),
            None,
            short_data,
            &mut rep,
        )
        .await;
        assert_eq!(
            std::fs::read_to_string(root.join("calls")).unwrap(),
            "container prune -f --filter until=24h\nimage prune -af --filter until=24h\n"
        );
        assert_eq!(rep.freed, 3_000_000_000);
        assert_eq!(
            rep.removed,
            vec!["docker stopped containers and unused images (3.0 GB)".to_string()]
        );
        let mut none = Report::default();
        docker_prune_with(
            &root.join("no-docker").to_string_lossy(),
            None,
            short_data,
            &mut none,
        )
        .await;
        assert!(none.empty(), "no docker is no news: {none:?}");
    }

    #[tokio::test]
    async fn docker_stays_quiet_unless_it_freed_space_or_failed_and_never_prunes_a_remote() {
        let unix = "unix:///var/run/docker.sock";
        let quiet = [
            ("zero", unix, "Total reclaimed space: 0B", 0),
            ("down", unix, "Cannot connect to the Docker daemon at x", 1),
            ("remote", "ssh://build-box", "Total reclaimed space: 9GB", 0),
        ];
        for (tag, endpoint, out, rc) in quiet {
            let root = tmp(&format!("docker-{tag}"));
            let mut rep = Report::default();
            docker_prune_with(
                &fake_docker(&root, endpoint, out, rc),
                None,
                short_data,
                &mut rep,
            )
            .await;
            assert!(rep.empty(), "{tag}: {rep:?}");
            if tag == "remote" {
                assert!(
                    !root.join("calls").exists(),
                    "a remote daemon is never pruned"
                );
            }
        }
        let root = tmp("docker-denied");
        let mut rep = Report::default();
        let denied = "permission denied while trying to connect";
        docker_prune_with(
            &fake_docker(&root, unix, denied, 1),
            None,
            short_data,
            &mut rep,
        )
        .await;
        assert_eq!(
            rep.kept,
            vec![(
                "docker".to_string(),
                0,
                format!("container prune failed: {denied}")
            )]
        );
    }

    #[tokio::test]
    async fn a_pr_head_is_proved_only_by_a_gh_that_answers_a_count() {
        use std::os::unix::fs::PermissionsExt;
        let root = tmp("ghfake");
        let (repo, tree) = repo_with_tree(&root, "t", false);
        sh(
            &repo,
            &["remote", "add", "origin", "https://github.com/o/r"],
        );
        let gh = |name: &str, body: &str| {
            let f = root.join(name);
            std::fs::write(&f, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
            f.to_string_lossy().into_owned()
        };
        let sha = "abc";
        assert_eq!(
            pr_head_with(&gh("one", "echo 1"), &tree, sha).await,
            Ok(true)
        );
        assert_eq!(
            pr_head_with(&gh("zero", "echo 0"), &tree, sha).await,
            Ok(false)
        );
        let fail = gh("fail", "echo 1; echo no auth >&2; exit 1");
        assert_eq!(
            pr_head_with(&fail, &tree, sha).await,
            Err("gh: no auth".into())
        );
        assert!(
            pr_head_with(&gh("junk", "echo x"), &tree, sha)
                .await
                .is_err()
        );
        let missing = root.join("no-such-gh").to_string_lossy().into_owned();
        assert!(pr_head_with(&missing, &tree, sha).await.is_err());
        let (_, bare) = repo_with_tree(&tmp("ghfake-noslug"), "t", false);
        assert_eq!(
            pr_head_with(&gh("one2", "echo 1"), &bare, sha).await,
            Err("no GitHub slug".into())
        );
    }

    #[test]
    fn the_sweep_looks_in_scratch_and_at_detached_trees_with_fleet_evidence_only() {
        let root = tmp("candidates");
        let (scratch, temp) = (root.join("claude-1"), root.join("tmp"));
        let (_, in_scratch) = repo_with_tree(&root, "claude-1/x", true);
        sh(&in_scratch, &["switch", "-q", "-c", "b1"]);
        let (_, in_temp) = repo_with_tree(&root, "tmp/x-1-code", true);
        let (_, branch_in_temp) = repo_with_tree(&root, "tmp/mine", true);
        sh(&branch_in_temp, &["switch", "-q", "-c", "b2"]);
        let (_, gate) = repo_with_tree(&root, "merge-gate.abc", true);
        let (_, reference) = repo_with_tree(&root, "w1", true);
        let (_, lead) = repo_with_tree(&root, "herdr/lead", true);
        let (_, spawned) = repo_with_tree(&root, "tmp/spawned", true);
        // Spelled through a symlink: the filter compares canonical paths.
        std::os::unix::fs::symlink(&root, root.join("link")).unwrap();
        let spawns =
            std::collections::HashSet::from([crate::scan::real(&spawned.to_string_lossy())]);
        let herdr_root = crate::scan::real(&root.join("herdr").to_string_lossy());
        let got = orphan_candidates(
            &[
                in_scratch.clone(),
                in_temp.clone(),
                branch_in_temp,
                gate.clone(),
                reference,
                lead,
                root.join("link/herdr/lead"),
                spawned,
            ],
            &scratch,
            &[temp],
            &["merge-gate.*".into()],
            Some(&herdr_root),
            &spawns,
        );
        assert_eq!(
            got,
            vec![in_scratch, in_temp, gate],
            "a branch outside scratch, a person's detached checkout with no evidence, \
             herdr's and a spawn's trees all stay out"
        );
    }

    fn retire(agent: &str, ok: Option<bool>) -> crate::state::Retire {
        use crate::event::RetireOutcome;
        let r = crate::state::Retire::requested(
            crate::event::RetireRequested {
                agent: agent.into(),
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "agent:h/s/lead".into(),
            "default".into(),
            chrono::Utc::now(),
            None,
        );
        match ok {
            None => r,
            Some(true) => r.answered(RetireOutcome::Retired),
            Some(false) => r.answered(RetireOutcome::Refused),
        }
    }

    #[test]
    fn retired_means_gone_for_good() {
        let a = "agent:h/s/x-1";
        let mut s = State::default();
        assert!(!retired(&s, a), "unknown");
        s.retires
            .insert("r1".into(), retire("agent:h/s/other-1", Some(true)));
        assert!(!retired(&s, a), "another agent's retire");
        s.retires.insert("r2".into(), retire(a, None));
        assert!(!retired(&s, a), "unanswered retire");
        s.retires.insert("r2".into(), retire(a, Some(false)));
        assert!(!retired(&s, a), "refused retire");
        s.retires.insert("r2".into(), retire(a, Some(true)));
        assert!(retired(&s, a), "successful retire");
        let mut respawned = s.clone();
        let mut newer = crate::cache::tests::spawn(a, "h", true);
        newer.since = chrono::Utc::now() + chrono::Duration::minutes(5);
        respawned.spawns.insert("n".into(), newer);
        assert!(
            !retired(&respawned, a),
            "the retire is older than the latest spawn"
        );
        let mut up = s.clone();
        up.agents.insert(
            a.into(),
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
        assert!(!retired(&up, a), "up again");
        let mut respawn = s.clone();
        let mut sp = crate::cache::tests::spawn(a, "h", true);
        sp.set_result_for_test(None);
        respawn.spawns.insert("p".into(), sp);
        assert!(!retired(&respawn, a), "spawn in flight");
        let mut down = State::default();
        down.agents.insert_away(a.into(), chrono::Utc::now());
        assert!(!retired(&down, a), "down, no spawn record");
        let hours = chrono::Utc::now() + chrono::Duration::hours(2);
        assert!(!retired_at(&down, a, hours), "nobody spawned it");
        let mut failed = State::default();
        failed
            .spawns
            .insert("p".into(), crate::cache::tests::spawn(a, "h", false));
        assert!(
            !retired_at(&failed, a, hours),
            "failed spawn, no down on record: nothing says a pane ever held it"
        );
        let mut booted = State::default();
        booted
            .agents
            .insert_away(a.into(), chrono::Utc::now() - chrono::Duration::hours(3));
        booted
            .spawns
            .insert("p".into(), crate::cache::tests::spawn(a, "h", true));
        assert!(
            retired_at(&booted, a, hours),
            "down, spawned again, never booted"
        );
        let mut landed = crate::cache::tests::spawn(a, "h", true);
        landed.since = chrono::Utc::now() - chrono::Duration::minutes(1);
        down.spawns.insert("p".into(), landed);
        assert!(!retired(&down, a), "down a moment: the pane may come back");
        let later = chrono::Utc::now() + chrono::Duration::hours(2);
        assert!(
            retired_at(&down, a, later),
            "down for hours with an answered spawn"
        );
        let mut open = State::default();
        open.agents.insert_away(a.into(), chrono::Utc::now());
        let mut sp = crate::cache::tests::spawn(a, "h", true);
        sp.set_result_for_test(None);
        open.spawns.insert("p".into(), sp);
        assert!(
            !retired_at(&open, a, later),
            "down with an unanswered spawn"
        );
        // #534: not only the latest spawn guards it — any open request under the id does.
        let mut older = s.clone();
        older.spawns.clear();
        let mut stale = crate::cache::tests::spawn(a, "h", true);
        stale.set_answer_for_test(None, None);
        stale.since = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut latest = crate::cache::tests::spawn(a, "h", false);
        latest.since = chrono::Utc::now() - chrono::Duration::minutes(30);
        older.spawns.insert("stale".into(), stale);
        older.spawns.insert("latest".into(), latest);
        assert!(!retired(&older, a), "the older request is still open");
    }

    #[tokio::test]
    async fn busy_orphans_and_shared_trees_are_kept_and_a_failed_removal_is_kept() {
        let root = tmp("busy");
        let scratch = root.join("claude-1");
        std::fs::create_dir_all(&scratch).unwrap();
        let (_, busy) = repo_with_tree(&scratch, "busy", true);
        old(&busy);
        let cache = root.join("cache");
        let dead = cache.join("agent-fleet-target-dead-1");
        std::fs::create_dir_all(&dead).unwrap();
        old(&dead);
        let rep = sweep_orphans(
            std::slice::from_ref(&busy),
            &Attribution::new(),
            &set(&[]),
            &set(&[]),
            Some(&cache),
            busy_probe(),
            no_pr,
        )
        .await;
        assert!(busy.exists() && dead.exists(), "{rep:?}");
        assert!(rep.kept.iter().all(|(_, _, w)| w == "in use"), "{rep:?}");
    }

    #[tokio::test]
    async fn a_live_agent_of_the_same_short_name_keeps_the_target() {
        let root = tmp("samename");
        let cache = root.join("cache");
        let t = cache.join("agent-fleet-target-x-1");
        std::fs::create_dir_all(&t).unwrap();
        let rep = reap_retired("agent:h/s1/x-1", &set(&["x-1"]), Some(&cache), idle_probe()).await;
        assert!(t.exists() && rep.empty(), "{rep:?}");
    }

    #[test]
    fn a_commit_or_checkout_counts_as_a_touch_though_the_root_is_unchanged() {
        let root = tmp("touch");
        let (_, tree) = repo_with_tree(&root, "t", true);
        old(&tree);
        let gitdir = std::fs::read_to_string(tree.join(".git")).unwrap();
        let gitdir = PathBuf::from(gitdir.trim().strip_prefix("gitdir:").unwrap().trim());
        let long_ago = SystemTime::now() - Duration::from_secs(8 * 3600);
        for f in ["HEAD", "index", "logs/HEAD"] {
            if let Ok(h) = std::fs::File::open(gitdir.join(f)) {
                h.set_modified(long_ago).unwrap();
            }
        }
        assert!(newest_touch(&tree).unwrap() < SystemTime::now() - Duration::from_secs(7 * 3600));
        std::fs::File::open(gitdir.join("HEAD"))
            .unwrap()
            .set_modified(SystemTime::now())
            .unwrap();
        assert!(newest_touch(&tree).unwrap() > SystemTime::now() - Duration::from_secs(60));
    }

    #[test]
    fn a_submodule_or_a_primary_tree_is_not_a_linked_worktree() {
        let root = tmp("linked");
        let (repo, tree) = repo_with_tree(&root, "t", true);
        assert!(is_linked(&tree) && !is_linked(&repo));
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join(".git"), "gitdir: ../repo/.git/modules/sub\n").unwrap();
        assert!(!is_linked(&sub));
    }
    fn cfg28() -> crate::setup::SweepConfig {
        crate::setup::SweepConfig::default()
    }

    fn ancient(p: &Path) {
        let t = SystemTime::now() - 3 * DAY;
        std::fs::File::open(p).unwrap().set_modified(t).unwrap();
    }

    const DAY: Duration = Duration::from_secs(86_400);

    #[test]
    fn a_target_cache_goes_only_when_disk_is_short_it_is_stale_and_nothing_uses_it() {
        let c = cfg28();
        let keep = |free, age, busy| keep_target_cache(free, &c, age, busy);
        assert_eq!(
            keep(10.0, 3 * DAY, false),
            None,
            "short, stale, idle: remove"
        );
        assert!(keep(20.0, 3 * DAY, false).is_some(), "disk is fine");
        assert!(
            keep(15.0, 3 * DAY, false).is_some(),
            "exactly at the limit is fine"
        );
        assert!(keep(10.0, DAY, false).is_some(), "touched yesterday");
        assert!(keep(10.0, 3 * DAY, true).is_some(), "in use");
    }

    #[test]
    fn a_glob_matches_whole_names_with_star_runs() {
        assert!(glob_match("*-target", "proj-target"));
        assert!(glob_match("*-target", "agent-fleet-target"));
        assert!(!glob_match("*-target", "target"));
        assert!(!glob_match("*-target", "proj-target-old"));
        assert!(glob_match("a*b*c", "aXbYc"));
        assert!(!glob_match("a*b*c", "aXbY"));
        assert!(glob_match("exact", "exact"));
    }

    #[tokio::test]
    async fn the_target_cache_sweep_refuses_what_the_globs_do_not_name() {
        let root = tmp("t28guard");
        let cache = root.join("cache");
        let stale = cache.join("proj-target");
        let other = cache.join("uv");
        let link = cache.join("evil-target");
        for d in [&stale, &other] {
            std::fs::create_dir_all(d.join("debug")).unwrap();
            std::fs::write(d.join("debug/f"), vec![0u8; 100]).unwrap();
            ancient(d);
            ancient(&d.join("debug/f"));
            ancient(&d.join("debug"));
        }
        std::os::unix::fs::symlink(&other, &link).unwrap();
        let mut c = cfg28();
        c.target_cache_free_gb = 1e12; // always short
        let mut rep = Report::default();
        sweep_target_caches(&cache, &c, idle_probe(), &mut rep).await;
        assert!(!stale.exists(), "{rep:?}");
        assert!(other.join("debug/f").exists(), "uv is not a target cache");
        assert!(
            link.exists() && other.exists(),
            "a symlink is never followed"
        );
        assert!(
            rep.removed.iter().any(|r| r.contains("proj-target")),
            "{rep:?}"
        );
        assert_eq!(rep.freed, 100);
    }

    #[tokio::test]
    async fn the_target_cache_sweep_keeps_fresh_busy_and_roomy_ones() {
        let root = tmp("t28keep");
        let cache = root.join("cache");
        let mk = |n: &str, aged: bool| {
            let d = cache.join(n);
            std::fs::create_dir_all(d.join("deep")).unwrap();
            std::fs::write(d.join("deep/f"), "x").unwrap();
            if aged {
                ancient(&d.join("deep/f"));
                ancient(&d.join("deep"));
                ancient(&d);
            }
            d
        };
        // old root and dir, but a file inside touched now: the newest mtime decides
        let fresh_inside = mk("a-target", true);
        std::fs::write(fresh_inside.join("deep/g"), "y").unwrap();
        let busy = mk("b-target", true);
        let mut c = cfg28();
        c.target_cache_free_gb = 1e12;
        let mut rep = Report::default();
        sweep_target_caches(&cache, &c, busy_probe(), &mut rep).await;
        assert!(fresh_inside.exists() && busy.exists(), "{rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.ends_with("b-target") && w == "in use")
        );
        // plenty of room: nothing is even looked at
        let mut c = cfg28();
        c.target_cache_free_gb = 0.0;
        let mut rep = Report::default();
        sweep_target_caches(&cache, &c, idle_probe(), &mut rep).await;
        assert!(rep.empty() && busy.exists());
    }
    #[test]
    fn the_last_report_is_kept_beside_the_schedule_and_an_old_file_still_loads() {
        let d = tmp("t28note");
        let mut s = Schedule::default();
        assert_eq!(
            s.due(true, None, false, DAILY, 1000, &d),
            Some("disk pressure")
        );
        s.note("disk sweep (x): freed 1.0 GB".into(), &d);
        let mut again = Schedule::load(&d);
        assert_eq!(
            again.report.as_deref(),
            Some("disk sweep (x): freed 1.0 GB")
        );
        assert_eq!(
            again.due(true, None, false, DAILY, 1060, &d),
            None,
            "the note kept the times"
        );
        std::fs::write(d.join(LAST), r#"{"pressure":1000,"daily":1000}"#).unwrap();
        let mut old = Schedule::load(&d);
        assert_eq!(
            old.due(true, None, false, DAILY, 1060, &d),
            None,
            "a file without `report` keeps its times"
        );
    }

    #[tokio::test]
    async fn the_report_names_each_target_cache_removed_and_the_gb_freed() {
        let root = tmp("t28text");
        let cache = root.join("cache");
        let d = cache.join("proj-target");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("f"), vec![0u8; 2_000_000]).unwrap();
        ancient(&d.join("f"));
        ancient(&d);
        let mut c = cfg28();
        c.target_cache_free_gb = 1e12;
        let mut rep = Report::default();
        sweep_target_caches(&cache, &c, idle_probe(), &mut rep).await;
        assert!(!rep.empty());
        let text = rep.text("disk pressure");
        assert!(
            text.contains("proj-target (0.0 GB)") && text.contains("freed 0.0 GB"),
            "{text}"
        );
    }
    #[tokio::test]
    async fn a_cache_whose_age_or_limit_is_unproven_stays() {
        use std::os::unix::fs::PermissionsExt;
        let root = tmp("t28unproven");
        let cache = root.join("cache");
        let d = cache.join("p-target");
        std::fs::create_dir_all(d.join("sealed")).unwrap();
        ancient(&d);
        let mut c = cfg28();
        c.target_cache_free_gb = 1e12;
        std::fs::set_permissions(d.join("sealed"), std::fs::Permissions::from_mode(0o000)).unwrap();
        let mut rep = Report::default();
        sweep_target_caches(&cache, &c, idle_probe(), &mut rep).await;
        std::fs::set_permissions(d.join("sealed"), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(d.exists(), "{rep:?}");
        assert!(
            rep.kept.iter().any(|(_, _, w)| w == "age unproven"),
            "{rep:?}"
        );
        c.target_cache_max_age = "soon".into();
        assert_eq!(
            keep_target_cache(1.0, &c, 9 * DAY, false),
            Some("max age unreadable")
        );
    }
    #[tokio::test]
    async fn the_target_cache_sweep_stops_once_there_is_room_and_skips_dot_names() {
        let root = tmp("t28stop");
        let cache = root.join("cache");
        for n in ["a-target", "b-target", ".c-target"] {
            let d = cache.join(n);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "x").unwrap();
            ancient(&d.join("f"));
            ancient(&d);
        }
        let c = cfg28();
        let calls = std::cell::Cell::new(0);
        // Short for the check at the top and the first candidate, roomy for the second.
        let free = |_: &Path| {
            calls.set(calls.get() + 1);
            Ok(if calls.get() <= 2 { 10.0 } else { 20.0 })
        };
        let mut rep = Report::default();
        sweep_target_caches_with(&cache, &c, idle_probe(), &mut rep, free).await;
        assert!(!cache.join("a-target").exists(), "{rep:?}");
        assert!(
            cache.join("b-target").exists(),
            "stopped once above the limit"
        );
        assert!(
            cache.join(".c-target").exists(),
            "a dot-name is never taken"
        );
    }

    /// #484: under disk pressure, a cargo target an agent left in its Claude scratchpad goes once
    /// it is idle; a fresh or busy one, a directory cargo did not tag and anything while the disk
    /// has room stay.
    #[tokio::test]
    async fn the_scratch_sweep_takes_idle_cargo_targets_left_in_scratchpads() {
        let root = tmp("t484");
        let tag = "Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.\n";
        let mk = |rel: &str, tag: Option<&str>, aged: bool| {
            let d = root.join(rel);
            std::fs::create_dir_all(d.join("debug")).unwrap();
            std::fs::write(d.join("debug/f"), vec![0u8; 100]).unwrap();
            if let Some(t) = tag {
                std::fs::write(d.join("CACHEDIR.TAG"), t).unwrap();
                std::fs::write(d.join(".rustc_info.json"), "{}").unwrap();
            }
            if aged {
                for f in ["debug/f", "debug", "CACHEDIR.TAG", ".rustc_info.json", ""] {
                    let f = d.join(f);
                    if f.exists() {
                        ancient(&f);
                    }
                }
            }
            d
        };
        let idle = mk("s/1/scratchpad/target", Some(tag), true);
        let deep = mk("s/2/scratchpad/pr480/target", Some(tag), true);
        let fresh = mk("s/3/scratchpad/target", Some(tag), false);
        let untagged = mk("s/4/scratchpad/target", None, true);
        let other = mk(
            "s/5/scratchpad/cache",
            Some("Signature: 8a477f597d28d172789f06886806bc55\n# a browser cache\n"),
            true,
        );
        // A scratchpad that is itself a target (CARGO_TARGET_DIR=<scratchpad>) is never taken.
        let pad = mk("s/10/scratchpad", Some(tag), true);
        // cargo tags its registry too: no `.rustc_info.json`, not build output.
        let registry = mk("s/8/scratchpad/cargo-home/registry", Some(tag), true);
        std::fs::remove_file(registry.join(".rustc_info.json")).unwrap();
        ancient(&registry);
        let c = cfg28();
        let short = |_: &Path| Ok(1.0);
        let roomy = |_: &Path| Ok(1e6);
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
            // A root others may write in is never walked.
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
            let mut rep = Report::default();
            sweep_scratch_targets_with(&root, &c, idle_probe(), &mut rep, short).await;
            assert!(idle.exists(), "a shared root: {rep:?}");
            assert!(rep.kept[0].2.contains("not a private directory"), "{rep:?}");
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let mut rep = Report::default();
        sweep_scratch_targets_with(&root, &c, idle_probe(), &mut rep, roomy).await;
        assert!(idle.exists() && rep.removed.is_empty(), "the disk has room");
        sweep_scratch_targets_with(&root, &c, busy_probe(), &mut rep, short).await;
        assert!(idle.exists() && deep.exists(), "busy: {rep:?}");
        let mut rep = Report::default();
        sweep_scratch_targets_with(&root, &c, idle_probe(), &mut rep, short).await;
        assert!(!idle.exists() && !deep.exists(), "{rep:?}");
        assert!(fresh.exists(), "touched within the hour");
        assert!(untagged.exists(), "no cargo tag: not a target");
        assert!(other.exists(), "another program's cache");
        assert!(registry.exists(), "cargo's registry is no target");
        assert!(
            pad.join("debug/f").exists(),
            "a scratchpad itself is no target"
        );
        assert_eq!(rep.removed.len(), 2, "{rep:?}");
        assert_eq!(
            rep.freed,
            2 * (100 + tag.len() as u64 + 2),
            "the files and the tags"
        );
        // It stops once there is room: short for the gate, the fresh s/3 and s/6 only.
        let a = mk("s/6/scratchpad/target", Some(tag), true);
        let b = mk("s/7/scratchpad/target", Some(tag), true);
        let calls = std::cell::Cell::new(0);
        let free = |_: &Path| {
            calls.set(calls.get() + 1);
            Ok(if calls.get() <= 3 { 1.0 } else { 1e6 })
        };
        let mut rep = Report::default();
        sweep_scratch_targets_with(&root, &c, idle_probe(), &mut rep, free).await;
        assert!(
            !a.exists() && b.exists(),
            "stopped once above the limit: {rep:?}"
        );
    }

    /// #485 review: a dir others may write in is never walked, so no part of a found path can be
    /// swapped before the reap. Here another user swaps a parent for a symlink between the walk
    /// and the reap: the untagged directory outside the root it points to stays.
    #[tokio::test]
    async fn the_scratch_sweep_never_walks_a_dir_others_may_write_in() {
        use std::os::unix::fs::PermissionsExt;
        let root = tmp("t485swap");
        let outside = tmp("t485outside");
        let mode = |p: &Path, m| std::fs::set_permissions(p, std::fs::Permissions::from_mode(m));
        mode(&root, 0o700).unwrap();
        let pad = root.join("s/9/scratchpad");
        let planted = pad.join("evil/victim");
        std::fs::create_dir_all(&planted).unwrap();
        std::fs::write(
            planted.join("CACHEDIR.TAG"),
            format!("Signature: 8a477f597d28d172789f06886806bc55\n{CARGO_TAG}\n"),
        )
        .unwrap();
        std::fs::write(planted.join(".rustc_info.json"), "{}").unwrap();
        let victim = outside.join("victim");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("data"), "keep me").unwrap();
        for p in [
            planted.join("CACHEDIR.TAG"),
            planted.join(".rustc_info.json"),
            planted.clone(),
            victim.join("data"),
            victim.clone(),
        ] {
            ancient(&p);
        }
        mode(&pad, 0o777).unwrap();
        let calls = std::cell::Cell::new(0);
        let free = |_: &Path| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                // After the walk, before the reap: `evil` now points outside the root.
                std::fs::rename(pad.join("evil"), pad.join("evil.old")).unwrap();
                std::os::unix::fs::symlink(&outside, pad.join("evil")).unwrap();
            }
            Ok(1.0)
        };
        let mut rep = Report::default();
        sweep_scratch_targets_with(&root, &cfg28(), idle_probe(), &mut rep, free).await;
        assert!(victim.join("data").exists(), "{rep:?}");
        assert!(rep.removed.is_empty(), "{rep:?}");
        assert!(planted.exists(), "a dir others may write in is not walked");
        // A private target whose age cannot be read stays, and says so.
        let t = root.join("s/11/scratchpad/target");
        let locked = t.join("locked");
        std::fs::create_dir_all(&locked).unwrap();
        std::fs::write(
            t.join("CACHEDIR.TAG"),
            format!("Signature: 8a477f597d28d172789f06886806bc55\n{CARGO_TAG}\n"),
        )
        .unwrap();
        std::fs::write(t.join(".rustc_info.json"), "{}").unwrap();
        for p in [
            t.join("CACHEDIR.TAG"),
            t.join(".rustc_info.json"),
            locked.clone(),
            t.clone(),
        ] {
            ancient(&p);
        }
        mode(&locked, 0o000).unwrap();
        let mut rep = Report::default();
        sweep_scratch_targets_with(&root, &cfg28(), idle_probe(), &mut rep, |_: &Path| Ok(1.0))
            .await;
        mode(&locked, 0o755).unwrap();
        assert!(t.exists(), "{rep:?}");
        assert!(
            rep.kept
                .iter()
                .any(|(p, _, w)| p.ends_with("s/11/scratchpad/target") && w == "age unproven"),
            "{rep:?}"
        );
    }

    #[test]
    fn a_repos_clean_runs_only_under_pressure_and_at_most_once_an_interval() {
        let d = tmp("t430due");
        let mut s = Schedule::default();
        assert!(!s.clean_due(false, 1000, &d), "no pressure, no clean");
        assert!(s.clean_due(true, 1000, &d));
        assert!(!s.clean_due(true, 1001, &d), "inside the interval");
        assert!(!s.clean_due(false, 1000 + 1800, &d), "still needs pressure");
        assert!(s.clean_due(true, 1000 + 1800, &d));
        let mut again = Schedule::load(&d);
        assert!(
            !again.clean_due(true, 1000 + 1801, &d),
            "a restart keeps the claim"
        );
    }

    /// A repo whose committed `origin/HEAD` holds `.agent-fleet/fleet.toml` with
    /// `[sweep] clean = ["./clean.sh", "x"]` and a tracked `clean.sh`.
    fn repo_with_clean(root: &Path) -> PathBuf {
        let repo = root.join("repo");
        std::fs::create_dir_all(repo.join(".agent-fleet")).unwrap();
        std::fs::write(repo.join("clean.sh"), "#!/bin/sh\n").unwrap();
        std::fs::write(
            repo.join(".agent-fleet/fleet.toml"),
            "[sweep]\nclean = [\"./clean.sh\", \"x\"]\n",
        )
        .unwrap();
        sh(&repo, &["init", "-q", "-b", "main"]);
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-q", "-m", "c"]);
        sh(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        sh(
            &repo,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/main",
            ],
        );
        repo
    }

    #[tokio::test]
    async fn a_repos_clean_is_committed_and_an_uncommitted_edit_is_never_run() {
        let root = tmp("t430toml");
        let repo = repo_with_clean(&root);
        assert_eq!(
            repo_clean(&repo).await.unwrap(),
            Some(vec!["./clean.sh".to_string(), "x".to_string()])
        );
        // A working-tree edit to either file is code the host must not run.
        std::fs::write(repo.join("clean.sh"), "#!/bin/sh\nexit 1\n").unwrap();
        let e = repo_clean(&repo).await.unwrap_err();
        assert!(e.contains("modified/untracked"), "{e}");
        sh(&repo, &["checkout", "-q", "--", "clean.sh"]);
        std::fs::write(
            repo.join(".agent-fleet/fleet.toml"),
            "[sweep]\nclean = [\"./clean.sh\"]\n",
        )
        .unwrap();
        let e = repo_clean(&repo).await.unwrap_err();
        assert!(e.contains("modified/untracked"), "{e}");
        sh(&repo, &["checkout", "-q", "--", ".agent-fleet/fleet.toml"]);
        // argv0 outside the checkout — absolute or escaping — is refused.
        for argv0 in ["/etc/hostname", "../outside.sh"] {
            std::fs::write(
                repo.join(".agent-fleet/fleet.toml"),
                format!("[sweep]\nclean = [\"{argv0}\"]\n"),
            )
            .unwrap();
            sh(&repo, &["add", "-A"]);
            sh(&repo, &["commit", "-q", "-m", "x"]);
            sh(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
            let e = repo_clean(&repo).await.unwrap_err();
            assert!(e.contains("not a file inside the checkout"), "{e}");
        }
        // No committed fleet.toml — and no repository at all — is no clean.
        let bare = root.join("bare");
        std::fs::create_dir_all(&bare).unwrap();
        sh(&bare, &["init", "-q", "-b", "main"]);
        sh(&bare, &["commit", "-q", "--allow-empty", "-m", "c"]);
        sh(&bare, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        sh(
            &bare,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/main",
            ],
        );
        assert_eq!(repo_clean(&bare).await.unwrap(), None);
        let plain = root.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        assert_eq!(repo_clean(&plain).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_argv0_that_differs_from_the_default_branch_is_skipped() {
        let root = tmp("t430diff");
        let repo = repo_with_clean(&root);
        // The checkout sits on a branch whose clean.sh is not the default branch's — clean
        // index, wrong content.
        sh(&repo, &["checkout", "-q", "-b", "side"]);
        std::fs::write(repo.join("clean.sh"), "#!/bin/sh\necho side\n").unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-q", "-m", "side"]);
        let e = repo_clean(&repo).await.unwrap_err();
        assert!(e.contains("differs from default branch"), "{e}");
    }

    #[tokio::test]
    async fn an_ignored_argv0_is_skipped() {
        let root = tmp("t430ignored");
        let repo = repo_with_clean(&root);
        // ignored.sh exists but neither status (without --ignored) nor diff names it.
        std::fs::write(repo.join("ignored.sh"), "#!/bin/sh\n").unwrap();
        std::fs::write(repo.join(".gitignore"), "ignored.sh\n").unwrap();
        std::fs::write(
            repo.join(".agent-fleet/fleet.toml"),
            "[sweep]\nclean = [\"./ignored.sh\"]\n",
        )
        .unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-q", "-m", "i"]);
        sh(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        let e = repo_clean(&repo).await.unwrap_err();
        assert!(e.contains("modified/untracked"), "{e}");
    }

    /// An executable `sh` script in `dir`; returns the argv word that runs it.
    fn script(dir: &Path, name: &str, body: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        format!("./{name}")
    }

    #[tokio::test]
    async fn the_repo_clean_runs_its_argv_in_the_checkout_and_reports_status_and_gb() {
        let d = tmp("t430run");
        let run = script(&d, "clean.sh", "pwd > ran-here\nexit 0\n");
        let calls = std::cell::Cell::new(0);
        let free = move |_: &Path| {
            calls.set(calls.get() + 1);
            Ok(if calls.get() == 1 { 10.0 } else { 12.0 })
        };
        let mut rep = Report::default();
        run_repo_clean_with(
            "owner/repo",
            &d,
            &[run],
            Duration::from_secs(5),
            &mut rep,
            free,
        )
        .await;
        assert!(d.join("ran-here").exists(), "ran in the checkout: {rep:?}");
        assert_eq!(rep.freed, 2_000_000_000, "{rep:?}");
        assert!(!rep.empty());
        assert!(
            rep.ran[0].starts_with("owner/repo: exit 0") && rep.ran[0].contains("2.0 GB"),
            "{rep:?}"
        );
        assert!(
            rep.text("disk pressure").contains("clean owner/repo"),
            "{rep:?}"
        );
        // The delta is signed: a clean that leaves less space free "used" it, not 0.
        let down = std::cell::Cell::new(0);
        let run2 = script(&d, "clean2.sh", "exit 0\n");
        run_repo_clean_with(
            "owner/repo",
            &d,
            &[run2],
            Duration::from_secs(5),
            &mut rep,
            move |_: &Path| {
                down.set(down.get() + 1);
                Ok(if down.get() == 1 { 12.0 } else { 10.0 })
            },
        )
        .await;
        assert!(rep.ran[1].contains("used 2.0 GB"), "{rep:?}");
        assert_eq!(rep.freed, 2_000_000_000, "{rep:?}");
    }

    #[tokio::test]
    async fn a_failing_or_hanging_repo_clean_is_reported() {
        let d = tmp("t430fail");
        let nonzero = script(&d, "no.sh", "echo why >&2\nexit 3\n");
        let hangs = script(&d, "hang.sh", "sleep 30\n");
        let loud = script(&d, "loud.sh", "printf 'x%.0s' $(seq 300) >&2\nexit 3\n");
        let free = |_: &Path| Ok(10.0);
        let mut rep = Report::default();
        run_repo_clean_with(
            "owner/repo",
            &d,
            &[nonzero],
            Duration::from_secs(5),
            &mut rep,
            free,
        )
        .await;
        run_repo_clean_with(
            "owner/repo",
            &d,
            &[hangs],
            Duration::from_millis(50),
            &mut rep,
            free,
        )
        .await;
        run_repo_clean_with(
            "owner/repo",
            &d,
            &[loud],
            Duration::from_secs(5),
            &mut rep,
            free,
        )
        .await;
        assert!(
            rep.ran[0].contains("exit 3") && rep.ran[0].contains("why"),
            "{rep:?}"
        );
        assert!(rep.ran[1].contains("timed out"), "{rep:?}");
        // The stderr tail is what a report line may carry — capped, not the whole stream.
        assert!(
            rep.ran[2].contains("exit 3") && !rep.ran[2].contains(&"x".repeat(CLEAN_TAIL + 1)),
            "{rep:?}"
        );
    }

    /// A `Procs` table of `(pid, ppid, name, argv)`, all rooted in `/w/t`.
    fn procs_of(rows: &[(u32, u32, &str, &str)]) -> crate::scan::Procs {
        crate::scan::Procs(
            rows.iter()
                .map(|&(pid, ppid, name, args)| {
                    (
                        pid,
                        crate::scan::Proc {
                            ppid,
                            cpu_ms: 0,
                            rss_kb: 0,
                            name: name.into(),
                            cwd: Some("/w/t".into()),
                            deleted: false,
                            args: Some(args.into()),
                            started: None,
                            pgid: Some(pid),
                            sid: None,
                            zombie: false,
                            service: None,
                        },
                    )
                })
                .collect(),
        )
    }

    fn spawn_of(agent: &str, since: chrono::DateTime<chrono::Utc>) -> crate::state::Spawn {
        crate::state::Spawn::requested(
            crate::event::SpawnRequested {
                name: "x".into(),
                agent: agent.into(),
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: None,
                branch: "b".into(),
                profile: "p".into(),
                brief: "b".into(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: String::new(),
            },
            "agent:h/s/q".into(),
            "p".into(),
            since,
        )
    }

    fn landed(
        mut sp: crate::state::Spawn,
        at: chrono::DateTime<chrono::Utc>,
    ) -> crate::state::Spawn {
        sp.set_answer_for_test(
            Some(crate::event::SpawnResult {
                agent: sp.request.agent.clone(),
                ok: true,
                pane: None,
                worktree: None,
                error: None,
            }),
            Some(at),
        );
        sp
    }

    #[test]
    fn dead_for_measures_the_down_and_a_later_spawn_is_not_dead() {
        let now = chrono::Utc::now();
        let mut s = crate::state::State::default();
        let a = "agent:h/s/x";
        // Nothing remembers it: unproven, not dead.
        assert_eq!(dead_for(&s, a, now), None);
        // An agent never up but spawned long ago: its request's ts is the proof.
        s.spawns
            .insert("e0".into(), spawn_of(a, now - chrono::Duration::hours(7)));
        assert_eq!(dead_for(&s, a, now).unwrap().as_secs(), 7 * 3600);
        // A later activity — a `gone` more recent than the request — is what counts.
        s.agents
            .insert_away(a.into(), now - chrono::Duration::hours(2));
        assert_eq!(dead_for(&s, a, now).unwrap().as_secs(), 2 * 3600);
        // A respawn asked for under `DEAD_AFTER` ago may come back: not dead yet.
        s.spawns.insert(
            "e1".into(),
            spawn_of(a, now - chrono::Duration::minutes(30)),
        );
        assert_eq!(dead_for(&s, a, now), None);
        // Up is never dead.
        s.agents.insert(
            a.into(),
            crate::state::Agent {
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
            },
        );
        assert_eq!(dead_for(&s, a, now), None);
    }

    #[test]
    fn a_dead_tree_goes_only_when_every_proof_holds() {
        let after = Duration::from_secs(6 * 3600);
        let dead = Some(Duration::from_secs(7 * 3600));
        // 10: an agent-less pane's idle login shell; 11: a process in it; 12: a pane shell
        // that forked 13; 14: a login shell no pane holds; 15: a non-login shell argv.
        let procs = procs_of(&[
            (10, 2, "zsh", "-zsh"),
            (11, 2, "vim", "vim a.rs"),
            (12, 2, "zsh", "-zsh"),
            (13, 12, "sleep", "sleep 9"),
            (14, 2, "zsh", "-zsh"),
            (15, 2, "zsh", "zsh"),
        ]);
        let panes = BTreeSet::from([10, 12, 15]);
        let prs = |state: &str| {
            vec![crate::worktree::Pr {
                branch: "feat".into(),
                state: state.into(),
                tip: "t1".into(),
                number: 7,
            }]
        };
        let (open, merged, closed) = (prs("OPEN"), prs("MERGED"), prs("CLOSED"));
        let now = chrono::Utc::now();
        let v = |down: Option<Duration>,
                 branch: Option<&'static str>,
                 tip: &'static str,
                 prs: &[crate::worktree::Pr],
                 ahead: u64,
                 holders: &[u32],
                 unseen: usize| {
            dead_tree(
                &Dead {
                    tree: &down.map_or(crate::tree::Tree::Foreign, |d| crate::tree::Tree::Dead {
                        since: now - chrono::Duration::from_std(d).unwrap(),
                    }),
                    now,
                    branch,
                    tip,
                    prs,
                    ahead,
                    holders,
                    shell_panes: &panes,
                    unseen,
                },
                &procs,
                after,
            )
        };
        // Dead, nothing unpushed, only the idle shell inside: the tree may go.
        assert!(v(dead, Some("feat"), "t1", &[], 0, &[10], 0).is_ok());
        // A live agent keeps its tree, and one down too recently keeps it too.
        assert!(v(None, Some("feat"), "t1", &[], 0, &[10], 0).is_err());
        assert!(
            v(
                Some(Duration::from_secs(60)),
                Some("feat"),
                "t1",
                &[],
                0,
                &[10],
                0
            )
            .is_err()
        );
        // Commits ahead with an open PR keep it; a merged or closed PR at its tip does not.
        assert!(v(dead, Some("feat"), "t1", &open, 2, &[10], 0).is_err());
        assert!(v(dead, Some("feat"), "t1", &merged, 2, &[10], 0).is_ok());
        assert!(v(dead, Some("feat"), "t1", &closed, 2, &[10], 0).is_ok());
        // A PR head the tree has moved past is no proof, and nor is a detached HEAD.
        assert!(v(dead, Some("feat"), "t2", &merged, 2, &[10], 0).is_err());
        assert!(v(dead, None, "t1", &merged, 2, &[10], 0).is_err());
        // A non-shell process, a shell that forked, a shell in no agent-less pane, and a
        // non-login shell: each keeps the tree.
        for pid in [11, 12, 14, 15] {
            assert!(
                v(dead, Some("feat"), "t1", &[], 0, &[pid], 0).is_err(),
                "pid {pid}"
            );
        }
        // A same-uid process the probe could not read that postdates the tree's birth
        // keeps it — unseen is odd, not proof of absence (#438).
        assert!(v(dead, Some("feat"), "t1", &[], 0, &[10], 1).is_err());
    }

    #[test]
    fn an_unseen_pid_keeps_the_tree_only_when_started_after_it() {
        let now = chrono::Utc::now();
        let born = now - chrono::Duration::hours(2);
        let proc = |pid: u32, started| crate::scan::Proc {
            ppid: 1,
            cpu_ms: 0,
            rss_kb: 0,
            name: "x".into(),
            cwd: None,
            deleted: false,
            args: None,
            started,
            pgid: Some(pid),
            sid: None,
            zombie: false,
            service: None,
        };
        let procs = crate::scan::Procs(std::collections::HashMap::from([
            (1, proc(1, Some(now - chrono::Duration::hours(9)))),
            (2, proc(2, Some(now - chrono::Duration::hours(1)))),
        ]));
        // Started before the tree was made it cannot have entered it; started inside
        // its lifetime — or start unknown (pid 9 is not even in the table) — it keeps it.
        assert_eq!(unseen_after(&procs, &[1], born), 0);
        assert_eq!(unseen_after(&procs, &[2], born), 1);
        assert_eq!(unseen_after(&procs, &[9], born), 1);
    }

    /// #577's done-when: a disk at the floor, filled with every regenerable class, is back
    /// above it with nothing asked: fresh targets (the shared one too), ccache, DerivedData,
    /// a retired agent's scratch dir a leaked process sits in. A live agent's scratch stays,
    /// and so does a target a live process holds.
    #[tokio::test]
    async fn a_disk_at_the_floor_recovers_from_every_regenerable_class_unasked() {
        let root = tmp("t577");
        let mb = |d: &Path| {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("blob"), vec![0u8; 1_000_000]).unwrap();
        };
        let cargo = |d: &Path| {
            mb(d);
            std::fs::write(
                d.join("CACHEDIR.TAG"),
                format!("Signature: x\n{CARGO_TAG}\n"),
            )
            .unwrap();
            std::fs::write(d.join(".rustc_info.json"), "{}").unwrap();
        };
        let cache = root.join("cache");
        cargo(&cache.join("agent-fleet-target"));
        cargo(&cache.join("agent-fleet-target-o-1"));
        mb(&cache.join("ios-target"));
        cargo(&cache.join("build"));
        std::fs::create_dir_all(cache.join("pip")).unwrap();
        let base = root.join("tmp");
        let live = base.join("sess/live");
        mb(&live);
        cargo(&live.join("claude-1/s/id/scratchpad/target"));
        let held = live.join("claude-1/s/id/scratchpad/held");
        cargo(&held);
        let dead = base.join("sess/dead");
        mb(&dead.join("proof"));
        let ccache = root.join("ccache");
        mb(&ccache.join("0"));
        std::fs::write(ccache.join("ccache.conf"), "max_size = 50G\n").unwrap();
        let dd = root.join("DerivedData/App-abcdefghijklmnopqrstuvwxyz");
        mb(&dd);
        let leaked = std::process::Command::new("sleep")
            .arg("300")
            .current_dir(&dead)
            .spawn()
            .unwrap();
        let holder = std::process::Command::new("sleep")
            .arg("300")
            .current_dir(&held)
            .spawn()
            .unwrap();
        let used = |r: &Path| crate::tmpdir::size(r);
        // 9 MB on disk: the floor is met only once every regenerable MB but the live
        // agent's own 1 MB and the held target's is gone.
        let floor: u64 = 10_000_000;
        let cap = floor + 2_100_000;
        let free = |_: &Path| Some(cap.saturating_sub(used(&root)));
        assert!(free(&root).unwrap() < floor);
        let mut cands = floor_candidates(
            Some(&cache),
            Some(&base),
            std::slice::from_ref(&dead),
            &[ccache.clone(), root.join("DerivedData")],
        );
        cands.sort();
        let stopped = std::sync::Mutex::new(Vec::new());
        let mut rep = Report::default();
        relieve(
            cands,
            floor,
            free,
            real_probe,
            |pids: Vec<u32>| {
                for p in &pids {
                    // SAFETY: only pids the probe found in the retired agent's dir: our own sleep.
                    unsafe { libc::kill(*p as i32, libc::SIGKILL) };
                }
                stopped.lock().unwrap().extend(pids);
            },
            |p: &Path| p == dead,
            &mut rep,
        )
        .await;
        let mut leaked = leaked;
        let mut holder = holder;
        let gone = leaked.try_wait().unwrap().is_some() || {
            std::thread::sleep(Duration::from_millis(200));
            leaked.try_wait().unwrap().is_some()
        };
        let _ = holder.kill();
        let _ = holder.wait();
        let _ = leaked.kill();
        let _ = leaked.wait();
        assert!(gone, "the retired agent's leaked process is stopped");
        assert_eq!(*stopped.lock().unwrap(), vec![leaked.id()]);
        assert!(free(&root).unwrap() >= floor, "{rep:?}");
        for d in [
            cache.join("agent-fleet-target"),
            cache.join("agent-fleet-target-o-1"),
            cache.join("ios-target"),
            cache.join("build"),
            live.join("claude-1/s/id/scratchpad/target"),
            dead.clone(),
            ccache.join("0"),
            dd.clone(),
        ] {
            assert!(!d.exists(), "{} should be gone: {rep:?}", d.display());
        }
        assert!(live.join("blob").exists(), "a live agent's scratch stays");
        assert!(
            ccache.join("ccache.conf").exists(),
            "a person's settings stay"
        );
        assert!(held.exists(), "a target a live process holds stays");
        assert!(cache.join("pip").exists(), "not build output");
        assert_eq!(rep.kept.len(), 1, "{rep:?}");
        assert!(rep.kept[0].2.contains("in use"), "{rep:?}");
        assert!(
            rep.kept[0].1 >= 1_000_000,
            "a kept line carries its size: {rep:?}"
        );
        assert_eq!(rep.removed.len(), 8, "{rep:?}");
    }

    #[test]
    fn the_floor_takes_build_output_before_retired_scratch_and_oldest_first() {
        let root = tmp("t577o");
        let cache = root.join("cache");
        for n in ["b-target", "a-target"] {
            std::fs::create_dir_all(cache.join(n)).unwrap();
        }
        ancient(&cache.join("b-target"));
        std::fs::create_dir_all(cache.join(".x-target.agent-fleet-removing")).unwrap();
        std::fs::create_dir_all(cache.join(".hidden-target")).unwrap();
        let dead = root.join("dead");
        std::fs::create_dir_all(&dead).unwrap();
        ancient(&dead);
        let mut c = floor_candidates(Some(&cache), None, std::slice::from_ref(&dead), &[]);
        c.sort();
        let order: Vec<_> = c.iter().map(|r| r.path.clone()).collect();
        // Two dirs made in one clock tick tie on mtime: only the oldest and the class order
        // are fixed.
        assert_eq!(order.len(), 4, "{order:?}");
        assert_eq!(order[0], cache.join("b-target"));
        assert!(order[1..3].contains(&cache.join("a-target")), "{order:?}");
        assert!(
            order[1..3].contains(&cache.join(".x-target.agent-fleet-removing")),
            "a removal that failed half way is a candidate again: {order:?}"
        );
        assert_eq!(order[3], dead, "retired scratch after build output");
    }

    #[test]
    fn the_floor_card_is_one_message_largest_first_and_none_with_room() {
        let kept = vec![
            (
                "/w/a".to_string(),
                1_000_000_000,
                "2 commits on no remote".to_string(),
            ),
            (
                "/w/b".to_string(),
                3_000_000_000,
                "pid 7 (cargo) in it".to_string(),
            ),
        ];
        assert_eq!(floor_card(&[], &kept), None);
        let none = floor_card(&["/home: 1.2 GB free".into()], &[]).unwrap();
        assert!(none.contains("used outside the fleet"), "{none}");
        let c = floor_card(&["/home: 1.2 GB free".into()], &kept).unwrap();
        assert!(c.starts_with("DECIDE disk floor"), "{c}");
        assert!(c.contains("/home: 1.2 GB free"), "{c}");
        let b = c.find("/w/b (3.0 GB)").unwrap();
        let a = c.find("/w/a (1.0 GB): 2 commits on no remote").unwrap();
        assert!(b < a, "{c}");
    }

    /// #577: the job's list of retired dirs is minutes old; a respawn of the same id reuses
    /// the dir, so one no longer retired stays.
    #[tokio::test]
    async fn a_dir_no_longer_retired_stays() {
        let root = tmp("t577r");
        let d = root.join("sess/again");
        std::fs::create_dir_all(&d).unwrap();
        let cands = floor_candidates(None, None, std::slice::from_ref(&d), &[]);
        let mut rep = Report::default();
        relieve(
            cands,
            u64::MAX,
            |_| Some(0),
            idle_probe(),
            |_| {},
            |_| false,
            &mut rep,
        )
        .await;
        assert!(d.exists(), "{rep:?}");
        assert!(rep.removed.is_empty(), "{rep:?}");
    }

    /// #577: the floor pass stops once the disk has room, whatever order it was handed:
    /// build output first, so a retired agent's dir and its processes are left alone.
    #[tokio::test]
    async fn the_floor_pass_stops_once_there_is_room() {
        let root = tmp("t577s");
        let t = root.join("cache/x-target");
        std::fs::create_dir_all(&t).unwrap();
        std::fs::write(t.join("blob"), vec![0u8; 1_000_000]).unwrap();
        let dead = root.join("dead");
        std::fs::create_dir_all(&dead).unwrap();
        let mut cands = floor_candidates(
            Some(&root.join("cache")),
            None,
            std::slice::from_ref(&dead),
            &[],
        );
        cands.reverse();
        let free = |_: &Path| Some(if t.exists() { 0 } else { 10 });
        let stopped = std::sync::Mutex::new(0);
        let mut rep = Report::default();
        relieve(
            cands,
            10,
            free,
            idle_probe(),
            |_| *stopped.lock().unwrap() += 1,
            |_| true,
            &mut rep,
        )
        .await;
        assert!(!t.exists() && dead.exists(), "{rep:?}");
        assert_eq!(rep.removed.len(), 1, "{rep:?}");
        assert_eq!(*stopped.lock().unwrap(), 0);
        // An unreadable filesystem is said, not skipped.
        let mut rep = Report::default();
        let c = floor_candidates(None, None, std::slice::from_ref(&dead), &[]);
        relieve(c, 10, |_| None, idle_probe(), |_| {}, |_| true, &mut rep).await;
        assert!(rep.kept[0].2.contains("free space unreadable"), "{rep:?}");
    }

    #[test]
    fn only_a_leaked_process_no_agent_or_mux_is_above_is_stopped() {
        // 1 init; 50 herdr, 51 its pane shell, 52 claude in it, 53 cargo under the agent;
        // 60 a leaked tmux server and 61 a leaked test, reparented to init; 70 is the host;
        // 80 sshd, 81 a person's shell, 82 their `tail`; 90 a user systemd, 91 a leak it adopted.
        let ps = "1 0 init\n50 1 herdr\n51 50 zsh\n52 51 claude\n53 52 cargo\n60 1 tmux\n\
                  61 1 sleep\n70 1 agent-fleet\n80 1 sshd\n81 80 bash\n82 81 tail\n\
                  90 1 systemd\n91 90 node\n";
        let t = crate::kill::parse_ps(ps);
        let mut sent = Vec::new();
        let paused = std::cell::Cell::new(0);
        // In the pause 61 exited and its pid went to a stranger: it gets no KILL.
        let after = ps.replace("61 1 sleep", "61 1 python3");
        stop_leaked_in(
            &t,
            vec![50, 51, 52, 53, 60, 61, 70, 81, 82, 91],
            70,
            |p, s| sent.push((p, s)),
            || paused.set(paused.get() + 1),
            || Some(crate::kill::parse_ps(&after)),
        );
        assert_eq!(
            sent,
            vec![
                (60, libc::SIGTERM),
                (61, libc::SIGTERM),
                (91, libc::SIGTERM),
                (60, libc::SIGKILL),
                (91, libc::SIGKILL)
            ]
        );
        assert_eq!(paused.get(), 1);
    }

    #[test]
    fn a_build_cache_gives_only_children_shaped_like_its_own() {
        let root = tmp("t577c");
        let cc = root.join("ccache");
        let dd = root.join("DerivedData");
        for d in [
            cc.join("0"),
            cc.join("f"),
            cc.join("tmp"),
            cc.join("projects"),
            dd.join("App-abcdefghijklmnopqrstuvwxyz"),
            dd.join("ModuleCache.noindex"),
        ] {
            std::fs::create_dir_all(d).unwrap();
        }
        let mut got: Vec<_> = floor_candidates(None, None, &[], &[cc.clone(), dd.clone()])
            .into_iter()
            .map(|r| r.path)
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                dd.join("App-abcdefghijklmnopqrstuvwxyz"),
                cc.join("0"),
                cc.join("f"),
                cc.join("tmp"),
            ]
        );
    }

    /// #577: under the floor a dead agent's tree waits `FLOOR_DOWN`, long enough for a
    /// requested respawn to land, and its unique work still keeps it.
    #[test]
    fn under_the_floor_a_dead_tree_waits_minutes_and_unique_work_keeps_it() {
        let procs = procs_of(&[]);
        let none = BTreeSet::new();
        let now = chrono::Utc::now();
        let dead = |down: i64| crate::tree::Tree::Dead {
            since: now - chrono::Duration::minutes(down),
        };
        let (d15, d2) = (dead(15), dead(2));
        let d = |down: u64, ahead: u64| Dead {
            tree: if down == 15 { &d15 } else { &d2 },
            now,
            branch: Some("feat"),
            tip: "t1",
            prs: &[],
            ahead,
            holders: &[],
            shell_panes: &none,
            unseen: 0,
        };
        assert!(dead_tree(&d(15, 0), &procs, FLOOR_DOWN).is_ok());
        assert!(
            dead_tree(&d(2, 0), &procs, FLOOR_DOWN)
                .unwrap_err()
                .contains("down only")
        );
        assert!(
            dead_tree(&d(15, 1), &procs, FLOOR_DOWN)
                .unwrap_err()
                .contains("no remote")
        );
    }

    /// #577: the floor's short grace holds only for a tree whose own filesystem is short and
    /// big enough to lift; one with room, or a small `/tmp`, keeps the normal rules.
    #[test]
    fn a_tree_is_on_the_floor_only_where_its_own_disk_is_short() {
        let line = floor_line();
        fn short(_: &Path) -> Option<(u64, u64, u64)> {
            Some((1, 1, 100 * floor_line()))
        }
        fn roomy(_: &Path) -> Option<(u64, u64, u64)> {
            Some((1, 99 * floor_line(), 100 * floor_line()))
        }
        fn small(_: &Path) -> Option<(u64, u64, u64)> {
            Some((1, 1, floor_line()))
        }
        fn unread(_: &Path) -> Option<(u64, u64, u64)> {
            None
        }
        let p = Path::new("/t");
        assert!(line > 0);
        assert!(short_here(short, p));
        assert!(!short_here(roomy, p));
        assert!(!short_here(small, p), "no sweep could lift it");
        assert!(!short_here(unread, p), "unproven is not short");
    }
}
