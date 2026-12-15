//! `agent-fleet merge <owner/repo>#<pr> <sha>`: the one way an approved PR merges. The PR
//! lifecycle's kept `review.verdict` must be READY at the head still named by `sha`; no pin may
//! move backwards; the repository's own gate (fleet.toml `[merge] gate`) or its required CI
//! checks must pass; then `gh pr merge --squash --match-head-commit`, never `--admin`. A PR
//! seen merged (or no longer open) ends with `merge.done` in the log; one only issued to a
//! merge queue is not terminal and spends no verdict.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

use crate::event::Envelope;

/// fleet.toml's `[merge]`, read from the PR's base branch so a PR cannot change its own gate.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// A script in the repository, run in this machine's checkout with the head sha as $1.
    /// Absent: the repository's required CI checks decide.
    #[serde(default)]
    pub gate: Option<String>,
    /// The fleet host that runs the merge (and so the gate). Absent: the host the CLI runs on.
    #[serde(default)]
    pub host: Option<String>,
}

/// The profiles' review routing in fleet.toml, parsed without validating the rest of the file:
/// a worker profile's `review`, and the reviewer profile's prefix and host pin for naming the
/// reviewer a fresh READY is about to spawn.
#[derive(Debug, Clone, Default)]
struct ReviewConfig {
    profiles: BTreeMap<String, ReviewProfile>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct ReviewProfile {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    review: Option<String>,
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    host: Option<String>,
}

fn review_config_of(src: &str) -> Result<ReviewConfig> {
    #[derive(Deserialize)]
    struct File {
        #[serde(default)]
        profiles: BTreeMap<String, ReviewProfile>,
    }
    Ok(ReviewConfig {
        profiles: toml::from_str::<File>(src)?.profiles,
    })
}

/// The `[merge]` table of a fleet.toml's text; the rest of the file is not this command's.
pub fn config_of(src: &str) -> Result<Config> {
    #[derive(Deserialize)]
    struct File {
        #[serde(default)]
        merge: Config,
    }
    let c = toml::from_str::<File>(src)?.merge;
    if let Some(g) = &c.gate {
        crate::spawn::check_ready(g).map_err(|e| anyhow!("[merge] gate {g:?}: {e}"))?;
    }
    Ok(c)
}

/// The kept `review.verdict` for `<repo>#<pr>`, `READY`: its sha and writer. Err says why not:
/// none on the hub, one whose writer the fold refused (the PR's own implementer is named), or
/// a `CHANGES`. The comments the command posts are the human-readable trail only: every fleet
/// agent posts under one GitHub account, so a `VERDICT:` comment's author cannot say whose
/// verdict it is (#434).
fn verdict<'a>(
    repo: &str,
    pr: u64,
    state: Option<&'a crate::state::State>,
) -> Result<(&'a str, &'a str), String> {
    let Some(state) = state else {
        return Err("the hub is unreadable, so no `review.verdict` proves anything; retry".into());
    };
    let key = crate::state::State::verdict_key(repo, pr);
    let missing = || {
        format!(
            "no verdict on the hub: the PR's reviewer or a lead writes one with `agent-fleet verdict {key} READY <sha>`"
        )
    };
    let Some(v) = state.verdict_of(repo, pr) else {
        return Err(missing());
    };
    use crate::pr_lifecycle::VerdictState;
    match v {
        VerdictState::None => Err(missing()),
        VerdictState::Refused { by, why, .. } => {
            Err(format!("the verdict by {by} is refused: {why}"))
        }
        VerdictState::Changes { sha, by, .. } => Err(format!("CHANGES at {} by {}", sha8(sha), by)),
        VerdictState::Ready { sha, by, .. } => Ok((sha.as_str(), by.as_str())),
    }
}

/// The (old, new) pins of a submodule change, from its patch in the PR's file list.
pub fn pin_change(patch: &str) -> Option<(String, String)> {
    let mut l = patch.lines();
    (l.next()? == "@@ -1 +1 @@").then_some(())?;
    let old = l.next()?.strip_prefix("-Subproject commit ")?;
    let new = l.next()?.strip_prefix("+Subproject commit ")?;
    Some((old.trim().into(), new.trim().into()))
}

/// `owner/repo` of a submodule URL on GitHub; a relative URL resolves against `repo`'s owner.
pub fn github_slug(url: &str, repo: &str) -> Option<String> {
    let path = if let Some(rel) = url.strip_prefix("../") {
        format!("{}/{rel}", repo.split('/').next()?)
    } else {
        [
            "https://github.com/",
            "ssh://git@github.com/",
            "git@github.com:",
        ]
        .iter()
        .find_map(|p| url.strip_prefix(p))?
        .to_string()
    };
    let path = path.trim_end_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    let mut parts = path.split('/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(o), Some(r), None) if !o.is_empty() && !r.is_empty() => Some(format!("{o}/{r}")),
        _ => None,
    }
}

/// What `gh pr checks --required --json name,bucket,link` says: Ok(None) all passed (`skipping`
/// counts, but at least one must `pass`), Ok(Some) still running (their names), Err the ones
/// that did not pass: `fail`, `cancel`, or any bucket this does not know. Err(empty): nothing
/// passed at all.
pub fn checks(v: &serde_json::Value) -> Result<Option<Vec<String>>, Vec<String>> {
    let all = v.as_array().map(Vec::as_slice).unwrap_or_default();
    let bucket = |c: &Value| c["bucket"].as_str().unwrap_or_default().to_string();
    let named = |keep: &dyn Fn(&str) -> bool| -> Vec<String> {
        all.iter()
            .filter(|c| keep(&bucket(c)))
            .map(|c| c["name"].as_str().unwrap_or("?").to_string())
            .collect()
    };
    let failed = named(&|b| !matches!(b, "pass" | "skipping" | "pending"));
    if !failed.is_empty() {
        return Err(failed);
    }
    let running = named(&|b| b == "pending");
    if !running.is_empty() {
        return Ok(Some(running));
    }
    if named(&|b| b == "pass").is_empty() {
        return Err(vec![]);
    }
    Ok(None)
}

/// The job id a check's `link` names (`…/actions/runs/<run>/job/<job>`).
pub fn job_of(link: &str) -> Option<&str> {
    let (_, job) = link.split_once("/actions/runs/")?.1.split_once("/job/")?;
    Some(job).filter(|j| !j.is_empty() && j.bytes().all(|b| b.is_ascii_digit()))
}

/// Whether a job (`GET repos/<repo>/actions/jobs/<id>`) was cancelled before any step of its
/// own finished: in the runner queue, or while the runner set up (#320). It proved nothing.
pub fn never_ran(job: &Value) -> bool {
    job["conclusion"] == "cancelled"
        && job["steps"].as_array().into_iter().flatten().all(|st| {
            st["name"] == "Set up job"
                || !matches!(st["conclusion"].as_str(), Some("success" | "failure"))
        })
}

/// The approved `sha` (7 to 40 hex digits) against the PR's head.
pub fn head_matches(head: &str, sha: &str) -> Result<(), String> {
    if !(7..=40).contains(&sha.len()) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("{sha:?} is not a sha (7 to 40 hex digits)"));
    }
    if !head
        .to_ascii_lowercase()
        .starts_with(&sha.to_ascii_lowercase())
    {
        return Err(format!("head moved: {head} (approved {sha})"));
    }
    Ok(())
}

/// A fresh read of the hub's state (`Ask::hub_now`). The returned future owns what it reads
/// with, so it is `'static`.
pub type HubNow = dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<crate::state::State>> + Send>>
    + Sync;

/// One merge to run on this host.
pub struct Ask<'a> {
    /// The `gh` binary (`AGENT_FLEET_GH`, else `gh`).
    pub gh: &'a str,
    /// The fleet host this merge runs on; the worker's tree is inspectable only when it is the
    /// worker's host too.
    pub host: &'a str,
    pub repo: &'a str,
    pub pr: u64,
    pub sha: &'a str,
    pub allow_pin_rewind: Option<&'a str>,
    /// `--skip-review`: why a due independent review may be missing.
    pub skip_review: Option<&'a str>,
    /// The hub's state: the `review.verdict` the gate reads, reviewer spawns and the READYs
    /// that cause them. `None` means it is unreadable, which refuses the merge unless
    /// `--skip-review` overrides.
    pub hub: Option<&'a crate::state::State>,
    /// A fresh hub read for after the gate: `hub`'s snapshot is minutes old by then, and a
    /// verdict written meanwhile (a CHANGES, a READY at another sha) must still refuse. `None`
    /// reuses `hub`; a read that fails refuses.
    pub hub_now: Option<&'a HubNow>,
    /// This machine's checkout of `repo`, asked for when a gate is configured or a READY
    /// must be carried across merges of the base.
    pub checkout: &'a (dyn Fn() -> Result<PathBuf> + Sync),
    /// The unit of every wait (1 s; the tests use 0): `mergeable` 5 × 6, checks 27 × 20, the
    /// merge's landing 5 × 3.
    pub tick: Duration,
}

/// A merged PR.
#[derive(Debug, PartialEq)]
pub struct Merged {
    pub head: String,
    /// The merge commit; `None` when `gh pr merge` answered but the PR was not seen `MERGED`
    /// (a merge queue, or GitHub lagging).
    pub commit: Option<String>,
    /// It was merged at this head before this run (a repeated request): nothing was done.
    pub already: bool,
}

/// GitHub answered 404 (`gh` says `(HTTP 404)` on stderr).
#[derive(Debug)]
struct NotFound;

impl std::fmt::Display for NotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HTTP 404")
    }
}

impl std::error::Error for NotFound {}

fn not_found(e: &anyhow::Error) -> bool {
    e.downcast_ref::<NotFound>().is_some()
}

/// `gh args`' stdout; Err carries its stderr. `ok_codes` are exit codes that still answer
/// (`gh pr checks` exits 8 while checks are pending).
async fn gh(bin: &str, args: &[&str], ok_codes: &[i32]) -> Result<String> {
    let out = tokio::process::Command::new(bin)
        .args(args)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .with_context(|| format!("run gh {}", args.join(" ")))?;
    let code = out.status.code().unwrap_or(-1);
    // An allowed failure still has to answer: empty stdout is the plain failure it looks like.
    if !out.status.success() && (!ok_codes.contains(&code) || out.stdout.is_empty()) {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let what = format!("gh {}: {err}", args.join(" "));
        // Only gh's own words decide a 404, never the arguments (a branch named `fix-404`).
        if err.contains("(HTTP 404)") {
            return Err(anyhow::Error::new(NotFound).context(what));
        }
        bail!("{what}");
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

struct Pr {
    state: String,
    head: String,
    base: String,
    mergeable: String,
    commit: Option<String>,
}

async fn pr_view(a: &Ask<'_>) -> Result<Pr> {
    let n = a.pr.to_string();
    let out = gh(
        a.gh,
        &[
            "pr",
            "view",
            &n,
            "-R",
            a.repo,
            "--json",
            "state,headRefOid,baseRefName,mergeable,mergeCommit",
        ],
        &[],
    )
    .await?;
    let v: Value = serde_json::from_str(&out).context("gh pr view: bad JSON")?;
    let s = |k: &str| v[k].as_str().unwrap_or_default().to_string();
    let pr = Pr {
        state: s("state"),
        head: s("headRefOid"),
        base: s("baseRefName"),
        mergeable: s("mergeable"),
        commit: v["mergeCommit"]["oid"].as_str().map(str::to_string),
    };
    if pr.head.is_empty() || pr.base.is_empty() {
        bail!(
            "gh pr view {n} -R {}: no head or base branch in {out}",
            a.repo
        );
    }
    Ok(pr)
}

/// fleet.toml on the PR's base branch; `None` only when GitHub says it is not there.
async fn fleet_toml(gh_bin: &str, repo: &str, base: &str) -> Result<Option<String>> {
    let path = format!(
        "repos/{repo}/contents/.agent-fleet/fleet.toml?ref={}",
        enc(base)
    );
    match gh(
        gh_bin,
        &[
            "api",
            "-H",
            "Accept: application/vnd.github.raw+json",
            &path,
        ],
        &[],
    )
    .await
    {
        Ok(src) => Ok(Some(src)),
        Err(e) if not_found(&e) => Ok(None),
        Err(e) => Err(e.context(format!("read {repo}'s fleet.toml on {base}"))),
    }
}

/// fleet.toml's `[merge]` on the PR's base branch; none when the file is not there.
pub async fn config(gh_bin: &str, repo: &str, base: &str) -> Result<Config> {
    match fleet_toml(gh_bin, repo, base).await? {
        Some(src) => {
            config_of(&src).with_context(|| format!("{repo}'s .agent-fleet/fleet.toml on {base}"))
        }
        None => Ok(Config::default()),
    }
}

/// What one read of the base fleet.toml tells a merge: its merge config and review routing.
#[derive(Default)]
struct BaseConfig {
    merge: Config,
    review: ReviewConfig,
}

async fn base_config(gh_bin: &str, repo: &str, base: &str) -> Result<BaseConfig> {
    let Some(src) = fleet_toml(gh_bin, repo, base).await? else {
        return Ok(BaseConfig::default());
    };
    let at = || format!("{repo}'s .agent-fleet/fleet.toml on {base}");
    Ok(BaseConfig {
        merge: config_of(&src).with_context(at)?,
        review: review_config_of(&src).with_context(at)?,
    })
}

/// The PR's base branch and its `[merge]`: where `agent-fleet merge` decides which host runs.
pub async fn plan(gh_bin: &str, repo: &str, pr: u64) -> Result<Config> {
    let n = pr.to_string();
    let out = gh(
        gh_bin,
        &["pr", "view", &n, "-R", repo, "--json", "baseRefName"],
        &[],
    )
    .await?;
    let v: Value = serde_json::from_str(&out).context("gh pr view: bad JSON")?;
    let Some(base) = v["baseRefName"].as_str().filter(|b| !b.is_empty()) else {
        bail!("gh pr view {n} -R {repo}: no base branch in {out}");
    };
    config(gh_bin, repo, base).await
}

/// The verdict check: the hub's kept `review.verdict` (a comment never proves one, #434). Ok
/// is the sha the READY named — the head itself, or the ancestor a clean base-merge chain
/// carried it from — and `say` has already printed who gave it.
async fn approved(
    a: &Ask<'_>,
    state: Option<&crate::state::State>,
    base: &str,
    head: &str,
    say: &(dyn Fn(String) + Sync),
) -> Result<String> {
    let (x, by) = verdict(a.repo, a.pr, state).map_err(|e| anyhow!("#{}: {e}", a.pr))?;
    // A READY still counts when the head only moved by clean merges of the base.
    let at = if x.eq_ignore_ascii_case(head) {
        head.to_string()
    } else {
        let x = x.to_string();
        carried(a, base, head, &x, say).await?;
        x
    };
    say(format!("#{}: READY at {} by {}", a.pr, sha8(&at), by));
    Ok(at)
}

/// The first 9 chars of a sha, for messages.
fn short(s: &str) -> &str {
    &s[..9.min(s.len())]
}

/// The first 8 chars of a sha, as reviewer names and titles use it.
fn sha8(s: &str) -> &str {
    &s[..8.min(s.len())]
}

/// A due review's state once the hub evidence is read.
#[derive(Debug, PartialEq)]
enum ReviewDue {
    /// The reviewer is still accountable for the review: its agent, the sha it reviews and
    /// when the run began.
    Waiting {
        agent: String,
        sha: String,
        since: DateTime<Utc>,
        /// False while the lifecycle is `Due`: the worker host owes the spawn, nothing runs yet.
        spawned: bool,
    },
    /// The reviewer is gone without posting one, with why.
    Gone { sha: String, why: String },
    /// The reviewer wrote `review.posted` at this sha, with this findings count.
    Reviewed { sha: String, findings: u64 },
}

/// `agent:<host>/<session>/<name>`'s host and session.
fn worker_place(agent: &str) -> Option<(&str, &str)> {
    let mut parts = agent.strip_prefix("agent:")?.split('/');
    let host = parts.next()?;
    let session = parts.next()?;
    (!host.is_empty() && !session.is_empty()).then_some((host, session))
}

/// The reviewer a READY whose spawn is not folded yet will become, or why none can start. The
/// READY itself is durable lifecycle evidence, so this no longer expires with `State.reports`.
#[allow(clippy::too_many_arguments)]
fn reviewer_candidate(
    state: &crate::state::State,
    repo: &str,
    pr: u64,
    sha: &str,
    worker: &str,
    since: DateTime<Utc>,
    worker_repo: Option<&str>,
    reviewer_profile: &str,
    cfg: &ReviewConfig,
    now: DateTime<Utc>,
    merge_host: &str,
) -> ReviewDue {
    let reviewer = cfg.profiles.get(reviewer_profile);
    let name = crate::review::reviewer_name(
        state,
        reviewer.map(|p| p.prefix.as_str()).unwrap_or_default(),
        worker,
        repo,
        pr,
        sha,
    );
    let Some((worker_host, session)) = worker_place(worker) else {
        return ReviewDue::Gone {
            sha: sha.into(),
            why: format!("the worker id {worker} does not name its host and session"),
        };
    };
    let host = state.hosts.get(worker_host);
    let stale = host.is_some_and(|h| now - h.ts > crate::doctor::HOST_LIVE);
    // A missing record may be a host that has just started and not reported yet. Past one liveness
    // window, though, there is no writer left that can owe this spawn.
    let missing = host.is_none() && now - since > crate::doctor::HOST_LIVE;
    if stale || missing {
        return ReviewDue::Gone {
            sha: sha.into(),
            why: format!(
                "the worker host {worker_host} is not live, so it cannot write this reviewer spawn"
            ),
        };
    }
    // The tree is the worker spawn's answered one, when there is one. Whether its absence is
    // fatal is placement-specific: a borrowed review — the worker's tree or a submodule
    // checkout inside it — needs it; a fresh one does not.
    let sp = crate::spawn::find_spawn(state, worker);
    let worker_repo = sp
        .map(|sp| sp.request.repo.as_str())
        .or(worker_repo)
        .unwrap_or(repo);
    let tree = sp.and_then(|sp| {
        (!sp.request.in_place).then_some(())?;
        sp.result()
            .filter(|r| r.ok)
            .and_then(|r| r.worktree.as_deref())
    });
    // review::want borrows a proven initialized submodule checkout for a cross-repository PR
    // (#617). Otherwise it makes a fresh tree in the PR's repository when the host that will run
    // it connects one and its fleet.toml knows the reviewer profile, or in the worker's
    // repository fetching the PR there. Claude's trust question is about the checkout the
    // reviewer actually opens, so the gate mirrors that choice.
    let pin = reviewer.and_then(|p| p.host.as_deref());
    let pinned = pin.filter(|p| *p != worker_host);
    let borrowed = if pinned.is_none()
        && !worker_repo.eq_ignore_ascii_case(repo)
        && merge_host == worker_host
        && let Some(tree) = tree
    {
        crate::review::submodule_checkout(tree, worker_repo, repo, sha)
    } else {
        None
    };
    let running_host = pinned.unwrap_or(worker_host);
    // Away from the worker this process cannot inspect its tree for a borrowed checkout, so it
    // judges the fresh placement instead. That keeps a cross-repository merge bounded when no
    // fresh reviewer can start; only the borrowed-placement detail is approximate (#617), as is
    // the base-branch copy of the review profile's pin.
    let connected = |host: &str, slug: &str| {
        state.hosts.get(host).and_then(|h| {
            h.repos
                .iter()
                .find(|r| r.eq_ignore_ascii_case(slug))
                .map(String::as_str)
        })
    };
    let writer_pr = connected(worker_host, repo);
    let target_pr = connected(running_host, repo);
    let target_worker = connected(running_host, worker_repo).is_some();
    let checkout_repo = if borrowed.is_some() {
        repo
    } else if !worker_repo.eq_ignore_ascii_case(repo) && cfg.profiles.contains_key(reviewer_profile)
    {
        match (writer_pr, target_pr, target_worker) {
            (Some(at), Some(_), _) => at,
            (Some(at), None, false) => at,
            _ => worker_repo,
        }
    } else {
        worker_repo
    };
    let borrowable_tree = if worker_repo.eq_ignore_ascii_case(repo) {
        tree.is_some()
    } else {
        borrowed.is_some()
    };
    match crate::review::reviewer_place(
        state,
        (reviewer.map(|p| p.kind.as_str()).unwrap_or_default(), pin),
        worker_host,
        worker_repo,
        repo,
        checkout_repo,
        borrowable_tree,
        worker,
    ) {
        Ok(place) => ReviewDue::Waiting {
            agent: format!("agent:{}/{session}/{name}", place.host),
            sha: sha.into(),
            since,
            spawned: false,
        },
        Err(why) => ReviewDue::Gone {
            sha: sha.into(),
            why: format!("no reviewer host: {why}"),
        },
    }
}

/// The independent review due for `<repo>#<pr>` at its newest durable READY, if the worker's
/// profile names a reviewer. The PR lifecycle is the evidence: a later ordinary tell cannot
/// erase the READY, and the reviewer spawn/report events move that one value. `merge` never
/// recomputes this from last reports, free-text spawns or PR comments.
fn review_due(
    state: &crate::state::State,
    repo: &str,
    pr: u64,
    cfg: &ReviewConfig,
    now: DateTime<Utc>,
    merge_host: &str,
) -> Option<ReviewDue> {
    use crate::pr_lifecycle::{ReviewState, same_sha};
    let open = state.open_pr(repo, pr)?;
    let ready = open.ready.as_ref()?;
    match &open.review {
        ReviewState::Reviewed {
            sha: at, findings, ..
        } if same_sha(at, &ready.sha) => Some(ReviewDue::Reviewed {
            sha: at.clone(),
            findings: *findings,
        }),
        ReviewState::Gone { sha: at, why, .. } if same_sha(at, &ready.sha) => {
            Some(ReviewDue::Gone {
                sha: at.clone(),
                why: why.clone(),
            })
        }
        ReviewState::Requested {
            sha: at,
            reviewer,
            since,
            ..
        }
        | ReviewState::Running {
            sha: at,
            reviewer,
            since,
            ..
        } if same_sha(at, &ready.sha) => {
            if let Some((reviewer_host, _)) = worker_place(reviewer) {
                let host = state.hosts.get(reviewer_host);
                let stale = host.is_some_and(|h| now - h.ts > crate::doctor::HOST_LIVE);
                // A missing record may be a host that has just started and not reported yet.
                // Past one liveness window, though, there is no live writer behind this reviewer.
                let missing = host.is_none() && now - *since > crate::doctor::HOST_LIVE;
                if stale || missing {
                    return Some(ReviewDue::Gone {
                        sha: at.clone(),
                        why: format!("its host {reviewer_host} is not live"),
                    });
                }
            }
            let down_since = match &open.review {
                ReviewState::Requested { down_since, .. }
                | ReviewState::Running { down_since, .. } => down_since,
                _ => &None,
            };
            if let Some(down) = down_since
                && now - *down >= crate::state::GONE_AFTER
            {
                return Some(ReviewDue::Gone {
                    sha: at.clone(),
                    why: format!("its agent is down since {} UTC", down.format("%H:%M")),
                });
            }
            Some(ReviewDue::Waiting {
                agent: reviewer.clone(),
                sha: at.clone(),
                since: *since,
                spawned: true,
            })
        }
        _ => {
            let profile = ready.profile.as_deref().or_else(|| {
                crate::spawn::find_spawn(state, &ready.worker).map(|sp| sp.request.profile.as_str())
            })?;
            let reviewer_profile = cfg.profiles.get(profile)?.review.as_ref()?;
            Some(reviewer_candidate(
                state,
                repo,
                pr,
                &ready.sha,
                &ready.worker,
                ready.at,
                ready.repo.as_deref(),
                reviewer_profile,
                cfg,
                now,
                merge_host,
            ))
        }
    }
}

/// `7m`, `1h2m` or `45s`: how long a review has run, compact enough for a refusal line.
fn ran_for(now: DateTime<Utc>, since: DateTime<Utc>) -> String {
    let secs = (now - since).num_seconds().max(0);
    if secs >= 3600 {
        format!("{}h{}m", secs / 3600, (secs % 3600) / 60)
    } else if secs >= 60 {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    }
}

/// The independent-review gate. `approved_sha` is the verdict's sha, which carries across clean
/// base merges; the review itself is due at the lifecycle's newest durable worker READY, so a
/// newer READY cannot silently retire the second check. Nothing changes when the worker's
/// profile names no reviewer; an unreadable hub refuses. PR comments are the human-readable
/// trail only: the durable evidence is the lifecycle's `review.posted`.
async fn review_gate(
    a: &Ask<'_>,
    approved_sha: &str,
    state: Option<&crate::state::State>,
    cfg: &ReviewConfig,
    say: &(dyn Fn(String) + Sync),
) -> Result<()> {
    let approved_at = sha8(approved_sha);
    if let Some(reason) = a.skip_review {
        say(format!(
            "#{p}: review skipped at {approved_at}: {reason}",
            p = a.pr
        ));
        return Ok(());
    }
    let Some(state) = state else {
        bail!(
            "#{}: cannot read the hub to check the due review; retry or --skip-review <reason>",
            a.pr
        );
    };
    let now = Utc::now();
    // The worker's host writes the spawn even when the reviewer itself is pinned elsewhere:
    // that host's log is the one that says why no request landed.
    let owed_by = state
        .open_pr(a.repo, a.pr)
        .and_then(|open| open.ready.as_ref())
        .and_then(|ready| worker_place(&ready.worker))
        .map(|(host, _)| host);
    match review_due(state, a.repo, a.pr, cfg, now, a.host) {
        None => Ok(()),
        Some(ReviewDue::Reviewed { sha, findings }) => {
            say(format!(
                "#{p}: review at {}: {findings} findings",
                sha8(&sha),
                p = a.pr
            ));
            Ok(())
        }
        Some(ReviewDue::Gone { sha, why }) => {
            say(format!(
                "#{p}: review missing at {}: {why}",
                sha8(&sha),
                p = a.pr
            ));
            Ok(())
        }
        Some(ReviewDue::Waiting {
            agent,
            sha,
            since,
            spawned: true,
        }) => bail!(
            "#{p}: review at {} is due from {agent} (running {ran}); wait for its review or use --skip-review <reason>",
            sha8(&sha),
            p = a.pr,
            ran = ran_for(now, since)
        ),
        Some(ReviewDue::Waiting {
            agent,
            sha,
            since,
            spawned: false,
        }) => bail!(
            "#{p}: review at {} is due from {agent}, but no reviewer spawn written since the READY {ago} ago; host {h} owes it (its log says why if it cannot); wait for its review or use --skip-review <reason>",
            sha8(&sha),
            p = a.pr,
            ago = ran_for(now, since),
            h = owed_by.unwrap_or("?")
        ),
    }
}

/// A READY at `x` still counts at `head` when every commit on head's first-parent chain down
/// to `x` is a clean two-parent merge: the other parent an ancestor of `origin/<base>` and the
/// merge's tree equal to `git merge-tree --write-tree`'s own answer, so nothing hand-edited
/// rides in on an approval. Up to 50 merges; Err says why the carry refuses.
async fn carried(
    a: &Ask<'_>,
    base: &str,
    head: &str,
    x: &str,
    say: &(dyn Fn(String) + Sync),
) -> Result<()> {
    let n = a.pr;
    let no = |m: String| {
        anyhow!(
            "#{n}: READY at {} does not carry to {}: {m}",
            short(x),
            short(head)
        )
    };
    let co = (a.checkout)().map_err(|e| no(format!("no checkout to prove it: {e:#}")))?;
    let remote = format!("refs/remotes/origin/{base}");
    git(
        &co,
        &[
            "fetch",
            "-q",
            "origin",
            &format!("+refs/heads/{base}:{remote}"),
            &format!("pull/{n}/head"),
        ],
    )
    .await
    .map_err(|e| no(format!("git fetch in {}: {e}", co.display())))?;
    if git(&co, &["cat-file", "-e", &format!("{x}^{{commit}}")])
        .await
        .is_err()
        || git(&co, &["merge-base", "--is-ancestor", x, head])
            .await
            .is_err()
    {
        return Err(no(format!("{x} is not an ancestor of {head}")));
    }
    let mut c = head.to_string();
    let mut count = 0u32;
    while c != *x {
        count += 1;
        if count > 50 {
            return Err(no("more than 50 commits between them".into()));
        }
        let line = git(&co, &["rev-list", "--parents", "-n", "1", &c])
            .await
            .map_err(|e| no(format!("rev-list {c}: {e}")))?;
        let p: Vec<&str> = line.split_whitespace().collect();
        if p.len() != 3 {
            return Err(no(format!("{} is not a two-parent merge", short(&c))));
        }
        let (p1, p2) = (p[1].to_string(), p[2].to_string());
        if git(&co, &["merge-base", "--is-ancestor", &p2, &remote])
            .await
            .is_err()
        {
            return Err(no(format!(
                "{}'s other parent {} is not on origin/{base}",
                short(&c),
                short(&p2)
            )));
        }
        let t = git(&co, &["merge-tree", "--write-tree", &p1, &p2])
            .await
            .map_err(|e| {
                no(format!(
                    "{} does not merge clean: {}",
                    short(&c),
                    if e.is_empty() { "conflicts" } else { &e }
                ))
            })?;
        let ct = git(&co, &["rev-parse", &format!("{c}^{{tree}}")])
            .await
            .map_err(|e| no(format!("rev-parse {c}: {e}")))?;
        if t.lines().next().unwrap_or_default() != ct {
            return Err(no(format!(
                "{} is not the clean auto-merge (its tree is not merge-tree's answer)",
                short(&c)
            )));
        }
        c = p1;
    }
    say(format!(
        "#{n} READY at {} carried to {} ({count} clean merge(s) of {base}, each the auto-merge)",
        short(x),
        short(head)
    ));
    Ok(())
}

/// `s` safe in a URL query value.
fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Every submodule pin the PR moves must move forward from the base branch's: the base's pin
/// is an ancestor of the PR's. A pin that cannot be proved forward is refused like a rewind.
async fn pins(a: &Ask<'_>, base: &str, say: &(dyn Fn(String) + Sync)) -> Result<()> {
    let files = format!("repos/{}/pulls/{}/files", a.repo, a.pr);
    let out = gh(
        a.gh,
        &[
            "api",
            "--paginate",
            &files,
            "--jq",
            ".[] | select((.patch // \"\") | startswith(\"@@ -1 +1 @@\\n-Subproject commit \")) | [.filename, .patch] | @json",
        ],
        &[],
    )
    .await
    .context("the PR's files are unreadable, so its pins are")?;
    for line in out.lines().filter(|l| !l.trim().is_empty()) {
        let (path, patch): (String, String) =
            serde_json::from_str(line).context("gh api pulls/files: bad JSON")?;
        let Some((_, new)) = pin_change(&patch) else {
            bail!(
                "#{}: {path} looks like a submodule change, but its patch does not parse: {patch:?}",
                a.pr
            );
        };
        let at_base = format!("repos/{}/contents/{path}?ref={}", a.repo, enc(base));
        // A `-1 +1` patch is a pin the merge base had: one the base branch lacks (removed there,
        // or a token that cannot read it) is not provably forward, so it refuses too.
        let main = gh(
            a.gh,
            &[
                "api",
                &at_base,
                "--jq",
                "[.type, .sha, (.submodule_git_url // \"\")] | @json",
            ],
            &[],
        )
        .await
        .with_context(|| format!("#{}: {path}'s pin on {base} is unreadable", a.pr))?;
        let (kind, old, url): (String, String, String) =
            serde_json::from_str(main.trim()).context("gh api contents: bad JSON")?;
        if kind != "submodule" || old == new {
            continue;
        }
        let forward = match github_slug(&url, a.repo) {
            None => Err(format!("{url} is not on GitHub")),
            Some(sub) => gh(
                a.gh,
                &[
                    "api",
                    &format!("repos/{sub}/compare/{old}...{new}"),
                    "--jq",
                    ".status",
                ],
                &[],
            )
            .await
            .map_err(|e| format!("{e:#}"))
            .and_then(|st| match st.trim() {
                "ahead" | "identical" => Ok(()),
                st => Err(format!("{sub} says the PR's pin is {st} of {base}'s")),
            }),
        };
        if let Err(why) = forward {
            let what = format!("{path} moves from {base}'s {old} to {new}, not forward ({why})");
            match a.allow_pin_rewind {
                Some(reason) => say(format!("#{}: ALLOWED pin rewind: {what} — {reason}", a.pr)),
                None => bail!(
                    "#{}: refused: {what}. Rebase onto {base} or restore the pin; a deliberate rewind: --allow-pin-rewind=<reason>",
                    a.pr
                ),
            }
        }
    }
    Ok(())
}

/// Environment that would point git at another repository or inject configuration. SSH and
/// credential helpers stay inherited; these never do.
fn scrub_git_env(cmd: &mut tokio::process::Command) {
    for key in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_PREFIX",
        "GIT_CONFIG",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
    ] {
        cmd.env_remove(key);
    }
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        if key.starts_with("GIT_CONFIG_KEY_") || key.starts_with("GIT_CONFIG_VALUE_") {
            cmd.env_remove(key.as_ref());
        }
    }
}

/// `git -C dir args`: Ok(stdout) on exit 0, Err(stderr) otherwise.
async fn git(dir: &Path, args: &[&str]) -> Result<String, String> {
    let mut cmd = tokio::process::Command::new("git");
    cmd.arg("-C")
        .arg(dir)
        .args(args)
        .stdin(std::process::Stdio::null());
    scrub_git_env(&mut cmd);
    let out = cmd
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| format!("run git: {e}"))?;
    let said = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
    if out.status.success() {
        Ok(said(&out.stdout))
    } else {
        Err(said(&out.stderr))
    }
}

/// Where a gate runs: the connected checkout when it is itself on the base branch, else a
/// scratch worktree detached at `origin/<base>`. The scratch tree is what makes a non-main base
/// independent of what the connected checkout happens to hold.
enum GateTree {
    Checkout,
    Scratch(PathBuf),
}

impl GateTree {
    fn path<'a>(&'a self, checkout: &'a Path) -> &'a Path {
        match self {
            Self::Checkout => checkout,
            Self::Scratch(path) => path,
        }
    }

    /// Remove the scratch tree and, when git cannot, its administrative entry too. The entry is
    /// unique to this run, so deleting it directly is safe; `worktree prune` would keep one fresh
    /// entry for months. Err names what is left, because a leftover base tree must never be silent.
    async fn cleanup(self, checkout: &Path) -> Result<(), String> {
        let Self::Scratch(path) = self else {
            return Ok(());
        };
        let name = path.display().to_string();
        if git(checkout, &["worktree", "remove", "--force", &name])
            .await
            .is_ok()
        {
            return Ok(());
        }
        let mut problems = Vec::new();
        match tokio::fs::remove_dir_all(&path).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => problems.push(format!("remove {}: {e}", path.display())),
        }
        if path.exists() {
            problems.push(format!("{} still exists", path.display()));
        }
        let common = git(
            checkout,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )
        .await;
        match (common, path.file_name()) {
            (Ok(common), Some(leaf)) => {
                let admin = PathBuf::from(common).join("worktrees").join(leaf);
                if admin.exists() {
                    match tokio::fs::remove_dir_all(&admin).await {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => problems.push(format!("remove {}: {e}", admin.display())),
                    }
                    if admin.exists() {
                        problems.push(format!("{} still exists", admin.display()));
                    }
                }
            }
            (Err(e), _) => problems.push(format!("read the git common dir: {e}")),
            (_, None) => problems.push(format!("{} has no leaf name", path.display())),
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("; "))
        }
    }
}

/// Every `merge-gate.base.*` worktree still registered once the repository lock is held is a
/// crashed gate's, never a live one's. Remove it before making this run's own.
async fn reap_scratch(checkout: &Path) -> Result<()> {
    let list = git(checkout, &["worktree", "list", "--porcelain"])
        .await
        .map_err(|e| anyhow!("git worktree list in {}: {e}", checkout.display()))?;
    let mut paths = Vec::new();
    for line in list.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            paths.push(PathBuf::from(path));
        }
    }
    for path in paths {
        let scratch = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("merge-gate.base."));
        if scratch {
            GateTree::Scratch(path.clone())
                .cleanup(checkout)
                .await
                .map_err(|e| anyhow!("a previous merge gate's {} is left: {e}", path.display()))?;
        }
    }
    Ok(())
}

/// The gate tree for `base`: the checkout when its own branch is `base`, with the same
/// provenance checks as before; otherwise a fresh detached worktree of `origin/<base>`, clean
/// by construction. Ok is the tree and the short commit the gate script comes from.
async fn gate_tree(checkout: &Path, base: &str, gate: &str) -> Result<(GateTree, String)> {
    let remote = format!("refs/remotes/origin/{base}");
    git(
        checkout,
        &[
            "fetch",
            "-q",
            "origin",
            &format!("+refs/heads/{base}:{remote}"),
        ],
    )
    .await
    .map_err(|e| anyhow!("git fetch origin {base} in {}: {e}", checkout.display()))?;
    reap_scratch(checkout).await?;
    let branch = git(checkout, &["symbolic-ref", "-q", "--short", "HEAD"])
        .await
        .ok()
        .filter(|b| !b.is_empty());
    if branch.as_deref() != Some(base) {
        let parent = checkout.parent().unwrap_or_else(|| Path::new("/"));
        let path = parent.join(format!(
            "merge-gate.base.{}",
            ulid::Ulid::new().to_string().to_lowercase()
        ));
        let name = path.display().to_string();
        if let Err(e) = git(checkout, &["worktree", "add", "--detach", &name, &remote]).await {
            let _ = tokio::fs::remove_dir_all(&path).await;
            bail!("git worktree add {remote} in {}: {e}", checkout.display());
        }
        let at = match git(&path, &["rev-parse", "--short", "HEAD"]).await {
            Ok(at) => at,
            Err(e) => {
                let cleanup = GateTree::Scratch(path).cleanup(checkout).await;
                if let Err(c) = cleanup {
                    bail!("the detached base worktree has no HEAD: {e}; cleanup: {c}");
                }
                bail!("the detached base worktree has no HEAD: {e}");
            }
        };
        return Ok((GateTree::Scratch(path), at));
    }

    let at = git(checkout, &["rev-parse", "--short", "HEAD"])
        .await
        .map_err(|e| anyhow!("{} has no HEAD: {e}", checkout.display()))?;
    if git(checkout, &["merge-base", "--is-ancestor", "HEAD", &remote])
        .await
        .is_err()
    {
        bail!(
            "{} is at {at}, which is not on origin/{base} (a PR's branch?): its {gate} is not the base branch's, so it does not judge this PR",
            checkout.display()
        );
    }
    let dirty = git(checkout, &["status", "--porcelain", "--", gate])
        .await
        .map_err(|e| anyhow!("git status in {}: {e}", checkout.display()))?;
    if !dirty.is_empty() {
        bail!(
            "{gate} has local changes in {}: {dirty}",
            checkout.display()
        );
    }
    Ok((GateTree::Checkout, at))
}

/// The gate process itself, in its own process group. The caller owns any worktree cleanup,
/// so an error here cannot skip it.
async fn gate_output(
    script: &Path,
    cwd: &Path,
    gate: &str,
    head: &str,
    merge_pr: &str,
    allow_pin_rewind: Option<&str>,
    pr: u64,
) -> Result<std::process::Output> {
    let mut cmd = tokio::process::Command::new(script);
    cmd.arg(head)
        .current_dir(cwd)
        .env("AGENT_FLEET_MERGE_PR", merge_pr)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        // Its own group, so a timeout stops what it started (a test run) too.
        .process_group(0)
        .kill_on_drop(true);
    if let Some(r) = allow_pin_rewind {
        cmd.env("AGENT_FLEET_ALLOW_PIN_REWIND", r);
    }
    scrub_git_env(&mut cmd);
    let child = cmd
        .spawn()
        .with_context(|| format!("the merge gate {gate} did not start"))?;
    let pgid = child.id();
    match tokio::time::timeout(GATE_MAX, child.wait_with_output()).await {
        Ok(out) => out.context("the merge gate"),
        Err(_) => {
            // kill(-g, 0) probes first: a leader that died cleanly — with its whole group —
            // does not lend its pgid a SIGKILL a reuser could catch.
            if let Some(g) = pgid
                && unsafe { libc::kill(-(g as i32), 0) } == 0
            {
                // SAFETY: killpg only sends a signal.
                unsafe { libc::killpg(g as libc::pid_t, libc::SIGKILL) };
            }
            bail!(
                "#{}: the merge gate timed out (60 min); its process group was killed",
                pr
            );
        }
    }
}

/// The repository's gate, `<base tree>/<gate> <head>`. A checkout already on the base branch is
/// proven and used in place; any other checkout only lends its git objects to a detached
/// worktree of the base, so neither its branch nor its local edits can judge the PR.
async fn run_gate(
    a: &Ask<'_>,
    gate: &str,
    base: &str,
    head: &str,
    say: &(dyn Fn(String) + Sync),
) -> Result<()> {
    let checkout = (a.checkout)()?;
    let checkout = checkout
        .canonicalize()
        .with_context(|| format!("canonicalize {}", checkout.display()))?;
    // One gate at a time per repository on this machine, the checkout read only once it is
    // held: gates share the checkout, and one that moved it would otherwise hand this one a
    // tree (and a gate script) nobody checked.
    let common = git(
        &checkout,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .await
    .map_err(|e| anyhow!("git rev-parse in {}: {e}", checkout.display()))?;
    let lock = PathBuf::from(common).join("agent-fleet-merge.lock");
    let _held = crate::retire::lock_file(&lock, GATE_MAX, "another merge gate").await?;
    let (tree, at) = gate_tree(&checkout, base, gate)
        .await
        .map_err(|e| e.context(format!("#{}: refused", a.pr)))?;
    let gate_root = tree.path(&checkout).to_path_buf();
    let script = gate_root.join(gate);
    if !script.is_file() {
        let missing = format!(
            "#{}: the merge gate {gate} is not in {}",
            a.pr,
            gate_root.display()
        );
        if let Err(c) = tree.cleanup(&checkout).await {
            bail!("{missing}; base worktree cleanup: {c}");
        }
        bail!(missing);
    }
    say(format!(
        "#{}: merge gate {gate} at {head} (in {}, at {at})",
        a.pr,
        gate_root.display()
    ));
    let merge_pr = format!("{}#{}", a.repo, a.pr);
    let out = gate_output(
        &script,
        &gate_root,
        gate,
        head,
        &merge_pr,
        a.allow_pin_rewind,
        a.pr,
    )
    .await;
    let cleanup = tree.cleanup(&checkout).await;
    let out = match (out, cleanup) {
        (Err(gate), Err(c)) => bail!("{gate:#}; base worktree cleanup: {c}"),
        (Err(gate), Ok(())) => return Err(gate),
        (Ok(_), Err(c)) => bail!("#{}: base worktree cleanup: {c}", a.pr),
        (Ok(out), Ok(())) => out,
    };
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let said = crate::spawn::tail(said.trim());
    if !said.is_empty() {
        say(said);
    }
    if !out.status.success() {
        bail!("#{}: MERGE GATE FAILED ({})", a.pr, out.status);
    }
    Ok(())
}

/// How long a gate may run, and wait for another gate on this machine.
pub(crate) const GATE_MAX: Duration = Duration::from_secs(60 * 60);

/// The required checks, waited on while they run.
async fn required_checks(a: &Ask<'_>, say: &(dyn Fn(String) + Sync)) -> Result<()> {
    let n = a.pr.to_string();
    let args = [
        "pr",
        "checks",
        &n,
        "-R",
        a.repo,
        "--required",
        "--json",
        "name,bucket,link",
    ];
    // Checks re-run because they were cancelled before any step ran (once each per merge), and
    // the jobs re-run: a poll still showing one of those jobs is the old attempt, not news.
    let mut rerun = Rerun::default();
    for _ in 0..27 {
        let out = gh(a.gh, &args, &[1, 8]).await.map_err(|e| {
            anyhow!(
                "#{}: no [merge] gate and its required checks are unreadable ({e:#}); nothing proves the head",
                a.pr
            )
        })?;
        let v: Value = serde_json::from_str(&out).context("gh pr checks: bad JSON")?;
        match checks(&v) {
            Ok(None) => return Ok(()),
            Ok(Some(_)) => {}
            Err(f) if f.is_empty() => bail!(
                "#{}: no [merge] gate and no required checks: nothing proves the head",
                a.pr
            ),
            Err(f) => match rerun.plan(&v) {
                Plan::Refuse => bail!("#{}: REQUIRED CHECK FAILED: {}", a.pr, f.join(", ")),
                Plan::Wait => {}
                Plan::Rerun(jobs) => {
                    if !rerun_unrun(a, jobs, &mut rerun, say).await? {
                        bail!("#{}: REQUIRED CHECK FAILED: {}", a.pr, f.join(", "))
                    }
                }
            },
        }
        tokio::time::sleep(a.tick * 20).await;
    }
    bail!("#{}: required checks still running after 9 min", a.pr)
}

/// What `required_checks` re-ran, per merge (#320).
#[derive(Default)]
struct Rerun {
    names: std::collections::HashSet<String>,
    jobs: std::collections::HashSet<String>,
}

/// What to do about required checks that did not pass.
#[derive(Debug, PartialEq)]
enum Plan {
    Refuse,
    /// A re-run is not visible yet, or other checks still run (a job cannot be re-run while
    /// its run goes on): poll again.
    Wait,
    /// Each `(check, job)` was cancelled and not re-run yet: read its job, then maybe re-run.
    Rerun(Vec<(String, String)>),
}

impl Rerun {
    /// Judged per failing entry, not per name: two checks may share one.
    fn plan(&self, v: &Value) -> Plan {
        let all = v.as_array().map(Vec::as_slice).unwrap_or_default();
        let mut fresh = Vec::new();
        let mut stale = false;
        for c in all {
            let bucket = c["bucket"].as_str().unwrap_or_default();
            if matches!(bucket, "pass" | "skipping" | "pending") {
                continue;
            }
            let name = c["name"].as_str().unwrap_or("?").to_string();
            let Some(job) = c["link"].as_str().and_then(job_of).map(str::to_string) else {
                return Plan::Refuse;
            };
            if bucket != "cancel" {
                return Plan::Refuse;
            }
            if self.jobs.contains(&job) {
                stale = true;
            } else if self.names.contains(&name) {
                // Cancelled again after its re-run.
                return Plan::Refuse;
            } else {
                fresh.push((name, job));
            }
        }
        let pending = all.iter().any(|c| c["bucket"] == "pending");
        if stale || pending || fresh.is_empty() {
            Plan::Wait
        } else {
            Plan::Rerun(fresh)
        }
    }
}

/// When every job in `jobs` was cancelled before any step of its own ran, re-runs each once
/// and says so: true. One that ran, or whose job cannot be read, keeps the refusal: false.
/// Branch protection counts a cancelled check as failed, so a re-run is the only way it can
/// stop blocking without `--admin` (#320).
async fn rerun_unrun(
    a: &Ask<'_>,
    jobs: Vec<(String, String)>,
    rerun: &mut Rerun,
    say: &(dyn Fn(String) + Sync),
) -> Result<bool> {
    for (_, job) in &jobs {
        let read = gh(
            a.gh,
            &["api", &format!("repos/{}/actions/jobs/{job}", a.repo)],
            &[],
        )
        .await;
        let ran = read
            .ok()
            .and_then(|o| serde_json::from_str::<Value>(&o).ok())
            .is_none_or(|j| !never_ran(&j));
        if ran {
            return Ok(false);
        }
    }
    for (name, job) in jobs {
        gh(
            a.gh,
            &[
                "api",
                "-X",
                "POST",
                &format!("repos/{}/actions/jobs/{job}/rerun", a.repo),
            ],
            &[],
        )
        .await
        .with_context(|| format!("#{}: re-run the job of {name}", a.pr))?;
        say(format!(
            "#{}: required check {name} was cancelled before any step ran: re-running its job once",
            a.pr
        ));
        rerun.names.insert(name);
        rerun.jobs.insert(job);
    }
    Ok(true)
}

/// Post the `--skip-review` reason on the PR. This is part of the override's audit trail, so a
/// failure refuses the merge rather than silently losing it.
async fn post_skip_review(a: &Ask<'_>, sha: &str, reason: &str) -> Result<()> {
    let path = format!("repos/{}/issues/{}/comments", a.repo, a.pr);
    let body = format!(
        "agent-fleet merge: review at {} skipped: {}",
        sha8(sha),
        reason
    );
    gh(
        a.gh,
        &["api", "-X", "POST", &path, "-f", &format!("body={body}")],
        &[],
    )
    .await
    .with_context(|| format!("#{}: could not post the skip-review reason", a.pr))?;
    Ok(())
}

/// Whether `sha` is the PR's head on GitHub right now. Err: why the head could not be read.
pub async fn is_live_head(gh_bin: &str, repo: &str, pr: u64, sha: &str) -> Result<bool, String> {
    let n = pr.to_string();
    let args = [
        "pr",
        "view",
        &n,
        "-R",
        repo,
        "--json",
        "headRefOid",
        "-q",
        ".headRefOid",
    ];
    // Well inside the client's 10 s write timeout.
    match tokio::time::timeout(std::time::Duration::from_secs(5), gh(gh_bin, &args, &[])).await {
        Ok(Ok(head)) if !head.trim().is_empty() => Ok(head.trim().eq_ignore_ascii_case(sha)),
        Ok(Ok(_)) => Err("gh answered no head sha".into()),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(_) => Err("gh pr view timed out".into()),
    }
}

/// Post the `VERDICT:` trail comment `agent-fleet verdict` leaves on the PR. It proves nothing —
/// the gate reads the `review.verdict` event — so it names its writer for the humans reading it.
/// The `VERDICT:` line stays last, as readers that still scan comments expect it.
pub async fn post_verdict(
    gh_bin: &str,
    repo: &str,
    pr: u64,
    v: crate::event::Verdict,
    sha: &str,
    by: &str,
) -> Result<()> {
    let v = match v {
        crate::event::Verdict::Ready => "READY",
        crate::event::Verdict::Changes => "CHANGES",
    };
    let path = format!("repos/{repo}/issues/{pr}/comments");
    let body = format!("by {by}\n\nVERDICT: {v} {sha}");
    gh(
        gh_bin,
        &["api", "-X", "POST", &path, "-f", &format!("body={body}")],
        &[],
    )
    .await
    .with_context(|| format!("#{pr}: could not post the verdict comment"))?;
    Ok(())
}

/// `run`'s refusal when the PR's lifecycle already ended — `CLOSED`, or `MERGED` at another
/// head — so there is nothing to merge. The caller writes `merge.done` for it, spending the
/// PR's kept verdict and implementer binding.
#[derive(Debug)]
pub struct NotOpen {
    pub pr: u64,
    pub state: String,
}

impl std::fmt::Display for NotOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "#{} is {}, not open", self.pr, self.state)
    }
}

impl std::error::Error for NotOpen {}

/// Every check, then `gh pr merge`. Err is the refusal, as `agent-fleet merge` prints it.
pub async fn run(a: &Ask<'_>, say: &(dyn Fn(String) + Sync)) -> Result<Merged> {
    let n = a.pr;
    let pr = pr_view(a).await?;
    // A repeated request (a host restarted before its answer went out) finds its own merge.
    if pr.state == "MERGED" && head_matches(&pr.head, a.sha).is_ok() {
        return Ok(Merged {
            head: pr.head,
            commit: pr.commit,
            already: true,
        });
    }
    if pr.state != "OPEN" {
        return Err(NotOpen {
            pr: n,
            state: pr.state,
        }
        .into());
    }
    head_matches(&pr.head, a.sha).map_err(|e| anyhow!("#{n}: {e}"))?;
    let head = pr.head;
    let cfg = base_config(a.gh, a.repo, &pr.base).await?;
    let approved_sha = approved(a, a.hub, &pr.base, &head, say).await?;
    review_gate(a, &approved_sha, a.hub, &cfg.review, say).await?;
    pins(a, &pr.base, say).await?;
    let mut mergeable = pr.mergeable;
    for _ in 0..5 {
        if mergeable != "UNKNOWN" {
            break;
        }
        tokio::time::sleep(a.tick * 6).await;
        mergeable = pr_view(a).await?.mergeable;
    }
    if mergeable == "CONFLICTING" {
        bail!("#{n} CONFLICTS with {}", pr.base);
    }
    match &cfg.merge.gate {
        Some(g) => run_gate(a, g, &pr.base, &head, say).await?,
        None => required_checks(a, say).await?,
    }
    // Again right before the merge: the gate takes minutes, and a push, a verdict or a fresh
    // READY written meanwhile must still stop it.
    let now = pr_view(a).await?;
    if now.head != head {
        bail!(
            "#{n}: head moved during the gate: {} (approved {head})",
            now.head
        );
    }
    let fresh = match &a.hub_now {
        Some(f) => f().await,
        None => a.hub.cloned(),
    };
    let approved_sha = approved(a, fresh.as_ref(), &pr.base, &head, say).await?;
    review_gate(a, &approved_sha, fresh.as_ref(), &cfg.review, say).await?;
    let nn = n.to_string();
    gh(
        a.gh,
        &[
            "pr",
            "merge",
            &nn,
            "-R",
            a.repo,
            "--squash",
            "--match-head-commit",
            &head,
        ],
        &[],
    )
    .await?;
    // From here the merge is issued: a read that fails or lags is not a refusal.
    for _ in 0..5 {
        tokio::time::sleep(a.tick * 3).await;
        match pr_view(a).await {
            Ok(p) if p.state == "MERGED" => {
                if let Some(reason) = a.skip_review
                    && let Err(e) = post_skip_review(a, &approved_sha, reason).await
                {
                    say(format!(
                        "#{n}: merged, but the skip-review reason was not posted: {e:#}"
                    ));
                }
                return Ok(Merged {
                    head,
                    commit: p.commit,
                    already: false,
                });
            }
            Ok(_) => {}
            Err(e) => say(format!("#{n}: reading the merged PR: {e:#}")),
        }
    }
    say(format!(
        "#{n}: gh pr merge answered, but the PR is not MERGED after 15 s (a merge queue, or GitHub lagging): check it"
    ));
    if let Some(reason) = a.skip_review
        && let Err(e) = post_skip_review(a, &approved_sha, reason).await
    {
        say(format!(
            "#{n}: merge issued, but the skip-review reason was not posted: {e:#}"
        ));
    }
    Ok(Merged {
        head,
        commit: None,
        already: false,
    })
}

/// What `agent-fleet merge` prints for a merged PR.
pub fn merged_line(repo: &str, pr: u64, m: &Merged) -> String {
    match (&m.commit, m.already) {
        (Some(c), false) => format!("{repo}#{pr} MERGED at {c} (head {})", m.head),
        (Some(c), true) => format!("{repo}#{pr} was already MERGED at {c} (head {})", m.head),
        (None, _) => format!(
            "{repo}#{pr} merge issued at head {}, not seen MERGED yet",
            m.head
        ),
    }
}

/// The `merge.done` a terminal run owes, if it is terminal: a PR seen merged (whether this
/// run merged it or a repeated request found it so) ends the lifecycle. A merge merely issued
/// to a queue is not terminal, so it owes none yet.
pub(crate) fn terminal_done(
    repo: &str,
    pr: u64,
    m: Merged,
    skip_review: Option<&str>,
) -> Option<crate::event::MergeDone> {
    if !m.already && m.commit.is_none() {
        return None;
    }
    Some(done(repo, pr, m, skip_review))
}

/// What a local `agent-fleet merge` says when it only queued the merge: no host watches it, so
/// its PR lifecycle stays open until a run finds the PR merged and writes `merge.done`.
pub(crate) fn queued_note(repo: &str, pr: u64, sha: &str) -> String {
    format!(
        "{repo}#{pr}: merge.done is not written while the merge is queued; once GitHub shows it MERGED, run `agent-fleet merge {repo}#{pr} {sha}` again to end its PR lifecycle"
    )
}

/// The `merge.done` of a merged PR.
pub fn done(repo: &str, pr: u64, m: Merged, skip_review: Option<&str>) -> crate::event::MergeDone {
    crate::event::MergeDone {
        repo: repo.into(),
        pr,
        sha: m.head,
        commit: m.commit,
        skip_review: skip_review.map(str::to_string),
    }
}

/// How long a `merge.requested` waits for its host: a gate takes minutes.
pub(crate) const WAIT: Duration = Duration::from_secs(75 * 60);

/// Follows the hub until the request's `merge.result` arrives.
pub async fn wait_result(
    client: &crate::client::Client,
    id: &str,
) -> Result<crate::event::MergeResult> {
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut last: Option<String> = None;
    loop {
        match client.state().await {
            Ok(s) => {
                if let Some(r) = s.merges.get(id).and_then(|m| m.result.clone()) {
                    return Ok(r);
                }
                last = None;
            }
            Err(e) if e.downcast_ref::<crate::client::Refused>().is_some() => {
                bail!("waiting for the merge result: {e:#}");
            }
            Err(e) => {
                let e = format!("{e:#}");
                if last.as_deref() != Some(e.as_str()) {
                    eprintln!("waiting for the merge result: the hub: {e}");
                }
                last = Some(e);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "no merge.result for {id} within 75 min: the host may be down (or too old an agent-fleet to answer merge requests){}",
                last.map(|e| format!("; last hub error: {e}"))
                    .unwrap_or_default()
            );
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// The `merge.requested` ids this host should act on, each once: (to run, to answer
/// `expired`). Its own and unanswered; one older than a spawn request may be is expired.
pub fn due(
    state: &crate::state::State,
    host: &str,
    seen: &mut std::collections::HashSet<String>,
    now: chrono::DateTime<chrono::Utc>,
) -> (Vec<String>, Vec<String>) {
    seen.retain(|id| state.merges.get(id).is_some_and(|m| m.result.is_none()));
    let (mut run, mut expired) = (vec![], vec![]);
    for (id, m) in &state.merges {
        if m.request.host == host && m.result.is_none() && seen.insert(id.clone()) {
            if now - m.since <= crate::spawn::REQUEST_MAX_AGE {
                run.push(id.clone());
            } else {
                expired.push(id.clone());
            }
        }
    }
    (run, expired)
}

/// Answered ok merge requests of this host whose PR lifecycle is still open. One can be a
/// merge only issued to a queue; the host keeps watching it until GitHub makes it terminal and
/// then writes the missing `merge.done`.
fn terminal_watch_due(state: &crate::state::State, host: &str) -> Vec<String> {
    state
        .merges
        .iter()
        .filter(|(_, m)| {
            m.request.host == host
                && m.result.as_ref().is_some_and(|r| r.ok)
                && !matches!(
                    state.prs.get(&crate::state::State::verdict_key(
                        &m.request.repo,
                        m.request.pr
                    )),
                    Some(crate::pr_lifecycle::PrLifecycle::Ended(_))
                )
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// The terminal decision of one GitHub read for a merge watch: `Some` is the `merge.done` to
/// write, `None` means the PR is still open and the watch continues.
fn terminal_watch_done(
    repo: &str,
    pr: u64,
    requested_sha: &str,
    skip_review: Option<&str>,
    p: &Pr,
) -> Option<crate::event::MergeDone> {
    if p.state == "MERGED" {
        let matching = head_matches(&p.head, requested_sha).is_ok();
        let merged = Merged {
            head: p.head.clone(),
            commit: p.commit.clone(),
            already: true,
        };
        let skip = matching.then_some(skip_review).flatten();
        return terminal_done(repo, pr, merged, skip);
    }
    (p.state != "OPEN").then(|| crate::event::MergeDone {
        repo: repo.into(),
        pr,
        sha: requested_sha.into(),
        commit: None,
        skip_review: None,
    })
}

/// Keep GitHub in view for a merge the host answered ok while its PR lifecycle is still open:
/// usually one only issued to a merge queue. When GitHub makes the PR terminal, write the
/// `merge.done` the lifecycle needs. The task lives until then or until the host restarts; a
/// restart selects the still-open request again.
async fn watch_terminal(host: std::sync::Arc<crate::host::Host>, m: crate::state::Merge) {
    let r = &m.request;
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    let none = || bail!("no checkout");
    let ask = Ask {
        gh: &gh,
        host: &host.cfg.host,
        repo: &r.repo,
        pr: r.pr,
        sha: &r.sha,
        allow_pin_rewind: None,
        skip_review: None,
        hub: None,
        hub_now: None,
        checkout: &none,
        tick: Duration::from_secs(1),
    };
    follow_terminal(
        (&r.repo, r.pr, &r.sha, r.skip_review.as_deref()),
        Duration::from_secs(15),
        || pr_view(&ask),
        |done| {
            host.publish(Envelope::new(
                host.actor(),
                &m.project,
                crate::event::Known::MergeDone(done),
            ))
        },
        &|l| eprintln!("agent-fleet host: merge: {l}"),
    )
    .await;
}

/// `watch_terminal`'s loop: reads the PR with backoff from `wait` up to 5 min until it is
/// terminal and its `merge.done` is written. A failed write is tried again on the next read; a
/// read error is said once until it changes.
async fn follow_terminal<V, P>(
    (repo, pr, sha, skip_review): (&str, u64, &str, Option<&str>),
    mut wait: Duration,
    mut view: impl FnMut() -> V,
    mut publish: impl FnMut(crate::event::MergeDone) -> P,
    say: &(dyn Fn(String) + Sync),
) where
    V: std::future::Future<Output = Result<Pr>>,
    P: std::future::Future<Output = bool>,
{
    let mut last: Option<String> = None;
    loop {
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(300));
        let p = match view().await {
            Ok(p) => p,
            Err(e) => {
                let e = format!("{e:#}");
                if last.as_deref() != Some(e.as_str()) {
                    say(format!("{repo}#{pr}: watching for its end: {e}"));
                }
                last = Some(e);
                continue;
            }
        };
        last = None;
        if let Some(done) = terminal_watch_done(repo, pr, sha, skip_review, &p) {
            if publish(done).await {
                return;
            }
            say(format!(
                "{repo}#{pr}: merge.done not written; tried again on the next read"
            ));
        }
    }
}

/// `merge.result` for request `id`, tried 3 times: a lost answer leaves its asker waiting 75 min.
async fn answer(host: &crate::host::Host, id: &str, ok: bool, text: String) {
    for _ in 0..3 {
        let e = host
            .presence(crate::event::Known::MergeResult(
                crate::event::MergeResult {
                    ok,
                    text: text.clone(),
                },
            ))
            .re(id);
        if host.publish(e).await {
            return;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// The host's side: each merge asked of this host runs in its own task (a gate takes minutes,
/// the spawn loop must not wait on it) and is answered with `merge.result`, plus `merge.done`.
// ponytail: two host agents on one host (two OpenCode servers) both run it; the second finds the
// PR merged (`already`). A per-host claim if a doubled gate run ever costs too much.
pub fn serve(
    host: &std::sync::Arc<crate::host::Host>,
    seen: &mut std::collections::HashSet<String>,
    terminal_seen: &mut std::collections::HashSet<String>,
) {
    let Ok(view) = host.view() else { return };
    for id in terminal_watch_due(&view.state, &host.cfg.host) {
        if terminal_seen.insert(id.clone())
            && let Some(m) = view.state.merges.get(&id).cloned()
        {
            let host = host.clone();
            tokio::spawn(async move { watch_terminal(host, m).await });
        }
    }
    let (todo, expired) = due(&view.state, &host.cfg.host, seen, chrono::Utc::now());
    for id in expired {
        let Some(m) = view.state.merges.get(&id).cloned() else {
            continue;
        };
        let host = host.clone();
        tokio::spawn(async move {
            // Another run (a crash after `gh pr merge`, a second host agent) may have merged it.
            let r = &m.request;
            let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
            let none = || bail!("no checkout");
            let ask = Ask {
                gh: &gh,
                host: &host.cfg.host,
                repo: &r.repo,
                pr: r.pr,
                sha: &r.sha,
                allow_pin_rewind: None,
                skip_review: None,
                hub: None,
                hub_now: None,
                checkout: &none,
                tick: Duration::from_secs(1),
            };
            let (ok, text, terminal) = match pr_view(&ask).await {
                Ok(p) if p.state == "MERGED" && head_matches(&p.head, &r.sha).is_ok() => {
                    let merged = Merged {
                        head: p.head,
                        commit: p.commit,
                        already: true,
                    };
                    let text = merged_line(&r.repo, r.pr, &merged);
                    let terminal = terminal_done(&r.repo, r.pr, merged, r.skip_review.as_deref());
                    (true, text, terminal)
                }
                _ => (
                    false,
                    "expired: not picked up within 15 min, so not run here".to_string(),
                    None,
                ),
            };
            if let Some(done) = terminal {
                host.publish(Envelope::new(
                    host.actor(),
                    &m.project,
                    crate::event::Known::MergeDone(done),
                ))
                .await;
            }
            answer(&host, &id, ok, text).await;
        });
    }
    for id in todo {
        let Some(m) = view.state.merges.get(&id).cloned() else {
            continue;
        };
        let host = host.clone();
        let view = view.clone();
        tokio::spawn(async move {
            let r = &m.request;
            // A self-update drain waits for this: a restart mid-gate would kill it half done.
            // Draining: the restarted host runs it (or answers it expired).
            let Some(_busy) = host.busy_guard(format!("merge of {}#{}", r.repo, r.pr)) else {
                return;
            };
            let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
            let machine = host.cfg.config_dir.clone();
            let here = host
                .cfg
                .checkouts_now()
                .ok()
                .and_then(|mut c| c.remove(&r.repo));
            let co = || checkout(&r.repo, machine.as_deref(), here.clone());
            let said = std::sync::Mutex::new(Vec::<String>::new());
            let hub_now = {
                let client = host.client.clone();
                move || {
                    let client = client.clone();
                    Box::pin(async move { client.state().await.ok() })
                        as std::pin::Pin<
                            Box<
                                dyn std::future::Future<Output = Option<crate::state::State>>
                                    + Send,
                            >,
                        >
                }
            };
            let ask = Ask {
                gh: &gh,
                host: &host.cfg.host,
                repo: &r.repo,
                pr: r.pr,
                sha: &r.sha,
                allow_pin_rewind: r.allow_pin_rewind.as_deref(),
                skip_review: r.skip_review.as_deref(),
                hub: Some(&view.state),
                hub_now: Some(&hub_now),
                checkout: &co,
                tick: Duration::from_secs(1),
            };
            let out = run(&ask, &|l| said.lock().unwrap().push(l)).await;
            let mut text = said.into_inner().unwrap();
            let ok = match out {
                Ok(merged) => {
                    text.push(merged_line(&r.repo, r.pr, &merged));
                    if let Some(done) =
                        terminal_done(&r.repo, r.pr, merged, r.skip_review.as_deref())
                    {
                        host.publish(Envelope::new(
                            host.actor(),
                            &m.project,
                            crate::event::Known::MergeDone(done),
                        ))
                        .await;
                    }
                    true
                }
                Err(e) => {
                    // A closed PR's merge lifecycle is over: spend its kept verdict and
                    // implementer binding, as a merge does.
                    if e.downcast_ref::<NotOpen>().is_some() {
                        host.publish(Envelope::new(
                            host.actor(),
                            &m.project,
                            crate::event::Known::MergeDone(crate::event::MergeDone {
                                repo: r.repo.clone(),
                                pr: r.pr,
                                sha: r.sha.clone(),
                                commit: None,
                                skip_review: None,
                            }),
                        ))
                        .await;
                    }
                    text.push(format!("{e:#}"));
                    false
                }
            };
            let text = crate::spawn::tail(&text.join("\n"));
            eprintln!("agent-fleet host: merge of {}#{}: {text}", r.repo, r.pr);
            answer(&host, &id, ok, text).await;
        });
    }
}

/// This machine's checkout of `repo` for its gate: the connected one (`agent-fleet repo add`,
/// in `machine`), else `here` when its `origin` is `repo`.
pub fn checkout(repo: &str, machine: Option<&Path>, here: Option<PathBuf>) -> Result<PathBuf> {
    let registered = machine
        .map(crate::setup::registered)
        .transpose()?
        .and_then(|mut r| r.remove(repo));
    crate::retire::checkout_for(repo, registered, here)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const H: &str = "0123456789abcdef0123456789abcdef01234567";

    /// A fake `gh` answering from files in its own directory, logging every call to `calls`.
    struct Fake {
        dir: tempfile::TempDir,
    }

    impl Fake {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let d = dir.path().display();
            let script = format!(
                r#"#!/bin/sh
d={d}
echo "$*" >> $d/calls
base=$(cat $d/base 2>/dev/null || echo main)
case "$*" in
  "pr view 7 -R o/r --json state,headRefOid,baseRefName,mergeable,mergeCommit")
    h=$(cat $d/head); [ -f $d/head2 ] && [ -f $d/gated ] && h=$(cat $d/head2)
    st=OPEN; mc=null; [ -f $d/merged ] && {{ st=MERGED; mc='{{"oid":"m1"}}'; }}
    echo "{{\"state\":\"$st\",\"headRefOid\":\"$h\",\"baseRefName\":\"$base\",\"mergeable\":\"MERGEABLE\",\"mergeCommit\":$mc}}" ;;
  "api -H Accept: application/vnd.github.raw+json repos/o/r/contents/.agent-fleet/fleet.toml?ref="*)
    [ -f $d/config_err ] && {{ cat $d/config_err >&2; exit 1; }}
    [ -f $d/fleet.toml ] && cat $d/fleet.toml || {{ echo "gh: Not Found (HTTP 404)" >&2; exit 1; }} ;;
  "api --paginate repos/o/r/issues/7/comments"*) cat $d/comment ;;
  "api --paginate repos/o/r/pulls/7/files"*) cat $d/files 2>/dev/null; true ;;
  "api repos/o/r/contents/sub?ref="*) cat $d/sub ;;
  "api repos/o/sub/compare/"*) [ -f $d/compare ] && cat $d/compare || {{ echo "gh: No commit found (HTTP 404)" >&2; exit 1; }} ;;
  "pr checks 7 -R o/r --required --json name,bucket,link")
    if [ -f $d/rerun ] && [ -f $d/checks2 ]; then
      n=$(($(cat $d/polls 2>/dev/null || echo 0) + 1)); echo $n > $d/polls
      [ $n -ge 2 ] && mv $d/checks2 $d/checks
    fi
    cat $d/checks; exit $(cat $d/checks_rc 2>/dev/null || echo 0) ;;
  "api repos/o/r/actions/jobs/"*) cat $d/job ;;
  "api -X POST repos/o/r/actions/jobs/"*"/rerun") touch $d/rerun; rm -f $d/polls; echo '{{}}' ;;
  "api -X POST repos/o/r/issues/7/comments"*) echo "$*" >> $d/comment_posts; echo '{{}}' ;;
  "pr merge 7"*) touch $d/merged; echo merged ;;
  *) echo "fake gh: unexpected $*" >&2; exit 3 ;;
esac
"#
            );
            let gh = dir.path().join("gh");
            crate::write_script(&gh, &script);
            let f = Self { dir };
            f.put("head", H);
            f.comment(&format!("ok\nVERDICT: READY {H}"), "OWNER");
            f.put("checks", r#"[{"name":"build","bucket":"pass"}]"#);
            f.put(
                "fleet.toml",
                "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
            );
            f
        }
        /// The PR's comments, oldest first: one line per `(body, author association)`.
        fn comments(&self, pages: &[(&str, &str)]) {
            let lines: Vec<String> = pages
                .iter()
                .map(|p| serde_json::to_string(p).unwrap())
                .collect();
            self.put("comment", &lines.join("\n"));
        }
        fn comment(&self, body: &str, who: &str) {
            self.comments(&[(body, who)]);
        }
        fn put(&self, name: &str, body: &str) {
            std::fs::write(self.dir.path().join(name), body).unwrap();
        }
        fn calls(&self) -> String {
            std::fs::read_to_string(self.dir.path().join("calls")).unwrap_or_default()
        }
        fn head(&self) -> String {
            std::fs::read_to_string(self.dir.path().join("head")).unwrap()
        }
        async fn run(&self, sha: &str, allow: Option<&str>) -> (Result<Merged>, Vec<String>) {
            let state = verdict_state(&self.head());
            self.run_review(sha, allow, None, Some(&state)).await
        }

        async fn run_review(
            &self,
            sha: &str,
            allow: Option<&str>,
            skip_review: Option<&str>,
            hub: Option<&crate::state::State>,
        ) -> (Result<Merged>, Vec<String>) {
            self.run_inner(sha, allow, skip_review, hub, None).await
        }

        async fn run_inner(
            &self,
            sha: &str,
            allow: Option<&str>,
            skip_review: Option<&str>,
            hub: Option<&crate::state::State>,
            hub_now: Option<&HubNow>,
        ) -> (Result<Merged>, Vec<String>) {
            let gh = self.dir.path().join("gh").display().to_string();
            let checkout = self.dir.path().join("checkout");
            let said = std::sync::Mutex::new(vec![]);
            let co = move || Ok(checkout.clone());
            let a = Ask {
                gh: &gh,
                host: "h",
                repo: "o/r",
                pr: 7,
                sha,
                allow_pin_rewind: allow,
                skip_review,
                hub,
                hub_now,
                checkout: &co,
                tick: Duration::ZERO,
            };
            let r = run(&a, &|l| said.lock().unwrap().push(l)).await;
            (r, said.into_inner().unwrap())
        }
    }

    fn apply_agent(state: &mut crate::state::State, id: &str, body: crate::event::Known) {
        let e = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Agent,
                id: id.into(),
            },
            "r",
            body,
        );
        state.apply(&e.into_event());
    }

    fn tell(_worker: &str, kind: &str, text: &str) -> crate::event::Known {
        crate::event::Known::MsgSent(crate::event::MsgSent {
            to: "agent:h/s/lead".into(),
            kind: kind.into(),
            reference: "o/r#7".into(),
            text: text.into(),
            closes: Vec::new(),
            group: None,
        })
    }

    fn apply_lead_verdict(state: &mut crate::state::State, v: crate::event::Verdict, sha: &str) {
        let lead = "agent:h/s/lead";
        apply_agent(
            state,
            lead,
            crate::event::Known::AgentRole(crate::event::AgentRole {
                model_role: None,
                agent: lead.into(),
                level: Some(crate::event::Level::DomainLead),
                lead: None,
                domain: None,
            }),
        );
        apply_agent(
            state,
            lead,
            crate::event::Known::ReviewVerdict(crate::event::ReviewVerdict {
                repo: "o/r".into(),
                pr: 7,
                sha: sha.into(),
                verdict: v,
                at_head: None,
            }),
        );
    }

    /// A hub state whose kept verdict for o/r#7 is `v` at `sha`, written by a lead.
    fn verdict_state_at(v: crate::event::Verdict, sha: &str) -> crate::state::State {
        let mut state = crate::state::State::default();
        apply_lead_verdict(&mut state, v, sha);
        state
    }

    /// A hub state whose kept verdict for o/r#7 is a lead's READY at `sha`.
    fn verdict_state(sha: &str) -> crate::state::State {
        verdict_state_at(crate::event::Verdict::Ready, sha)
    }

    /// A parent checkout with `src/platform` initialized as an `o/sub` gitlink submodule, and
    /// the submodule HEAD's sha.
    fn submodule_tree() -> (tempfile::TempDir, PathBuf, PathBuf, String) {
        let d = tempfile::tempdir().unwrap();
        let tree = d.path().join("tree");
        let sub = tree.join("src/platform");
        std::fs::create_dir_all(&sub).unwrap();
        sh(&tree, &["init", "-q", "-b", "main"]);
        std::fs::write(
            tree.join(".gitmodules"),
            "[submodule \"src/platform\"]\n\tpath = src/platform\n\turl = https://github.com/o/sub.git\n",
        )
        .unwrap();
        sh(
            &tree,
            &[
                "config",
                "submodule.src/platform.url",
                "https://github.com/o/sub.git",
            ],
        );
        sh(&sub, &["init", "-q", "-b", "main"]);
        std::fs::write(sub.join("f"), "f\n").unwrap();
        sh(&sub, &["add", "f"]);
        sh(&sub, &["commit", "-qm", "sub"]);
        let sha = sh(&sub, &["rev-parse", "HEAD"]);
        let cacheinfo = format!("160000,{sha},src/platform");
        sh(&tree, &["update-index", "--add", "--cacheinfo", &cacheinfo]);
        (d, tree, sub, sha)
    }

    /// The worker's READY in `o/sub#7`, with its spawn of `o/super` answered at `tree`.
    fn submodule_ready(tree: &Path, sha: &str) -> crate::state::State {
        let mut state = worker_ready(sha);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
                sp.result_mut_for_test().unwrap().worktree =
                    Some(tree.to_string_lossy().into_owned());
            }
        }
        let open = state.prs.remove("o/r#7").unwrap();
        state.prs.insert("o/sub#7".into(), open);
        match state.prs.get_mut("o/sub#7").unwrap() {
            crate::pr_lifecycle::PrLifecycle::Open(open) => {
                open.as_mut().ready.as_mut().unwrap().repo = Some("o/super".into());
            }
            crate::pr_lifecycle::PrLifecycle::Ended(_) => panic!("the PR lifecycle ended"),
        }
        state
    }

    /// A worker spawn of profile devin, up and folded through its READY at `sha`, before any
    /// verdict is written.
    fn worker_ready_unjudged(sha: &str) -> crate::state::State {
        let mut state = crate::state::State::default();
        let worker = "agent:h/s/dv-7";
        state.spawns.insert(
            "worker-spawn".into(),
            crate::state::Spawn::requested(
                serde_json::from_value(json!({
                    "name": "dv-7", "agent": worker, "host": "h", "session": "s",
                    "repo": "o/r", "branch": "dv-7", "profile": "devin", "brief": "",
                    "why": "issue"
                }))
                .unwrap(),
                "agent:h/s/lead".into(),
                "r".into(),
                chrono::Utc::now(),
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    detail: None,
                    agent: worker.into(),
                    ok: true,
                    pane: None,
                    worktree: Some("/w/dv-7".into()),
                    error: None,
                }),
                Some(chrono::Utc::now()),
            ),
        );
        state.hosts.insert(
            "h".into(),
            serde_json::from_value(json!({
                "disk_free": 1, "disk_total": 1, "agents": 1, "repos": ["o/r"],
                "ts": chrono::Utc::now(),
            }))
            .unwrap(),
        );
        state.agents.insert(
            worker.into(),
            crate::state::Agent {
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Working,
                since: chrono::Utc::now(),
                worked: None,
                finished: None,
                session: "s".into(),
                usage: None,
                life: String::new(),
            },
        );
        apply_agent(
            &mut state,
            worker,
            tell(worker, "READY", &format!("gates green at {sha}")),
        );
        state
    }

    /// The worker's READY plus the lead's kept READY verdict at the same sha.
    fn worker_ready(sha: &str) -> crate::state::State {
        let mut state = worker_ready_unjudged(sha);
        apply_lead_verdict(&mut state, crate::event::Verdict::Ready, sha);
        state
    }

    /// A hub state folded from a worker's READY at `sha`, then a later ordinary tell: the
    /// last-report projection no longer holds the READY, while the PR lifecycle must.
    fn ready_then_talked_state(sha: &str) -> crate::state::State {
        let mut state = worker_ready(sha);
        let worker = "agent:h/s/dv-7";
        apply_agent(
            &mut state,
            worker,
            tell(worker, "NOTE", "one more fix in the same PR"),
        );
        state
    }

    #[tokio::test]
    async fn a_later_tell_does_not_erase_the_ready_that_makes_review_due() {
        let f = Fake::new();
        f.put(
            "fleet.toml",
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        );
        let state = ready_then_talked_state(H);
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("review at 01234567 is due"), "{e}");
        assert!(
            !e.contains("running")
                && e.contains("no reviewer spawn written")
                && e.contains("host h owes it"),
            "a reviewer never spawned is not running: {e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[test]
    fn a_newer_ready_reopens_the_review_gate_when_the_verdict_is_at_the_old_sha() {
        let new = "ffffffffffffffffffffffffffffffffffffffff";
        let mut state = worker_ready(H);
        let worker = "agent:h/s/dv-7";
        apply_agent(
            &mut state,
            worker,
            tell(worker, "READY", &format!("gates green at {new}")),
        );
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "the newer READY's review must gate even though the verdict names the old sha"
        );
    }

    #[test]
    fn a_host_runs_only_its_own_fresh_unanswered_merges_once() {
        use crate::event::{MergeRequested, MergeResult};
        use crate::state::{Merge, State};
        let now = chrono::Utc::now();
        let mut state = State::default();
        for (id, host, age_min, answered) in [
            ("mine", "box", 1, false),
            ("old", "box", 20, false),
            ("answered", "box", 1, true),
            ("theirs", "mac", 1, false),
        ] {
            state.merges.insert(
                id.into(),
                Merge {
                    request: MergeRequested {
                        repo: "o/r".into(),
                        pr: 7,
                        sha: H.into(),
                        host: host.into(),
                        allow_pin_rewind: None,
                        skip_review: None,
                    },
                    by: "agent:mac/s/me".into(),
                    project: "p".into(),
                    result: answered.then(|| MergeResult {
                        ok: true,
                        text: String::new(),
                    }),
                    since: now - chrono::Duration::minutes(age_min),
                },
            );
        }
        let mut seen = Default::default();
        assert_eq!(
            due(&state, "box", &mut seen, now),
            (vec!["mine".to_string()], vec!["old".to_string()])
        );
        assert_eq!(due(&state, "box", &mut seen, now), (vec![], vec![]), "once");
        assert_eq!(
            head_matches(H, "xyz"),
            Err("\"xyz\" is not a sha (7 to 40 hex digits)".into())
        );
    }

    #[test]
    fn terminal_watch_follows_only_this_hosts_answered_ok_merges_while_the_pr_is_open() {
        use crate::event::{MergeRequested, MergeResult};
        use crate::state::{Merge, State};
        let mut state = State::default();
        for (id, pr, host, result) in [
            ("watch", 7, "box", Some(true)),
            ("refused", 8, "box", Some(false)),
            ("theirs", 9, "mac", Some(true)),
            ("running", 10, "box", None),
            ("ended", 11, "box", Some(true)),
        ] {
            state.merges.insert(
                id.into(),
                Merge {
                    request: MergeRequested {
                        repo: "o/r".into(),
                        pr,
                        sha: H.into(),
                        host: host.into(),
                        allow_pin_rewind: None,
                        skip_review: None,
                    },
                    by: "agent:mac/s/me".into(),
                    project: "p".into(),
                    result: result.map(|ok| MergeResult {
                        ok,
                        text: String::new(),
                    }),
                    since: Utc::now(),
                },
            );
        }
        state.prs.insert(
            "o/r#11".into(),
            crate::pr_lifecycle::PrLifecycle::Ended(crate::pr_lifecycle::PrEnded {
                sha: H.into(),
                commit: Some("m1".into()),
                skip_review: None,
                at: Utc::now(),
            }),
        );
        assert_eq!(terminal_watch_due(&state, "box"), vec!["watch".to_string()]);
    }

    #[tokio::test]
    async fn an_approved_head_with_green_required_checks_squash_merges_without_admin() {
        let f = Fake::new();
        let (r, _) = f.run(&H[..9], None).await;
        assert_eq!(
            r.unwrap(),
            Merged {
                head: H.into(),
                commit: Some("m1".into()),
                already: false,
            }
        );
        let calls = f.calls();
        assert!(
            calls.contains(&format!(
                "pr merge 7 -R o/r --squash --match-head-commit {H}"
            )),
            "{calls}"
        );
        assert!(!calls.contains("--admin"), "{calls}");
    }

    #[tokio::test]
    async fn only_the_live_head_is_the_live_head() {
        let dir = tempfile::tempdir().unwrap();
        let gh = |name: &str, body: &str| {
            let p = dir.path().join(name);
            crate::write_script(&p, &format!("#!/bin/sh\n{body}\n"));
            p.to_str().unwrap().to_string()
        };
        let answers = gh("ok", "echo abc123");
        assert_eq!(is_live_head(&answers, "o/r", 7, "ABC123").await, Ok(true));
        assert_eq!(is_live_head(&answers, "o/r", 7, "def456").await, Ok(false));
        assert!(
            is_live_head(&gh("empty", "true"), "o/r", 7, "")
                .await
                .is_err()
        );
        assert!(
            is_live_head(&gh("fails", "exit 1"), "o/r", 7, "abc123")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_comment_is_trail_only_the_hub_verdict_decides() {
        // #434: a `VERDICT: READY` comment is no verdict — the PR the issue saw merged on the
        // implementer's own comment. Only the hub's `review.verdict` counts.
        let f = Fake::new();
        f.comment(&format!("ok\nVERDICT: READY {H}"), "OWNER");
        let (r, _) = f
            .run_review(H, None, None, Some(&crate::state::State::default()))
            .await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("no verdict on the hub"), "{e}");
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
        // Any comment mix is fine once the hub's verdict is there: it is the trail.
        let f = Fake::new();
        f.comments(&[
            ("lgtm", "NONE"),
            ("hold: found a bug", "NONE"),
            (&format!("VERDICT: BLOCK {H} flaky"), "NONE"),
        ]);
        let (r, _) = f.run(H, None).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
        // A CHANGES the hub keeps refuses, and says who asked for them.
        let f = Fake::new();
        let state = verdict_state_at(crate::event::Verdict::Changes, H);
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains(&format!("CHANGES at {} by agent:h/s/lead", &H[..8])),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
        // A refused verdict names its writer: the fold kept the implementer's verdict as
        // refused, with why.
        let f = Fake::new();
        let mut state = worker_ready_unjudged(H);
        apply_agent(
            &mut state,
            "agent:h/s/dv-7",
            crate::event::Known::ReviewVerdict(crate::event::ReviewVerdict {
                repo: "o/r".into(),
                pr: 7,
                sha: H.into(),
                verdict: crate::event::Verdict::Ready,
                at_head: None,
            }),
        );
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains("the verdict by agent:h/s/dv-7 is refused")
                && e.contains("o/r#7's implementer"),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    /// A spawn as `review::serve` writes it for this PR at `sha`.
    fn reviewer_spawn(sha: &str, result: Option<crate::event::SpawnResult>) -> crate::state::Spawn {
        let sha8 = &sha[..8];
        let name = format!("s-rv7-{sha8}");
        let agent = format!("agent:h/s/{name}");
        crate::state::Spawn::requested(
            crate::event::SpawnRequested {
                model_role: None,
                name: name.clone(),
                agent,
                host: "h".into(),
                session: "s".into(),
                repo: "o/r".into(),
                issue: None,
                branch: name,
                profile: "sonnet".into(),
                brief: String::new(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: format!(
                    "agent:h/s/dv-7 READY o/r#7 at {sha8}; profile devin has review = \"sonnet\""
                ),
            },
            "host:h".into(),
            "r".into(),
            chrono::Utc::now() - chrono::Duration::minutes(7),
        )
        .with_answer_for_test(result, None)
    }

    fn reviewer_running(sha: &str) -> crate::state::Spawn {
        let mut sp = reviewer_spawn(sha, None);
        sp.set_result_for_test(Some(crate::event::SpawnResult {
            detail: None,
            agent: sp.request.agent.clone(),
            ok: true,
            pane: Some("w:rv".into()),
            worktree: None,
            error: None,
        }));
        sp
    }

    /// The canonical review state this spawn represents, for merge-gate test setup.
    fn review_state_of(sp: &crate::state::Spawn, sha: &str) -> crate::pr_lifecycle::ReviewState {
        use crate::pr_lifecycle::ReviewState;
        let task = crate::review::task_of(sp);
        let reviewer = sp.request.agent.clone();
        match sp.result() {
            None => ReviewState::Requested {
                sha: sha.into(),
                worker: "agent:h/s/dv-7".into(),
                spawn: "sp".into(),
                task,
                reviewer,
                since: sp.since,
                down_since: None,
            },
            Some(r) if r.ok => ReviewState::Running {
                sha: sha.into(),
                worker: "agent:h/s/dv-7".into(),
                spawn: "sp".into(),
                task,
                reviewer,
                since: sp.since,
                down_since: None,
            },
            Some(r) => ReviewState::Gone {
                sha: sha.into(),
                why: format!(
                    "its spawn failed{}",
                    r.error
                        .as_deref()
                        .map(|e| format!(": {e}"))
                        .unwrap_or_default()
                ),
                at: sp.since,
            },
        }
    }

    fn lifecycle_mut(state: &mut crate::state::State) -> &mut crate::pr_lifecycle::OpenPr {
        match state.prs.get_mut("o/r#7").expect("a PR lifecycle") {
            crate::pr_lifecycle::PrLifecycle::Open(open) => open.as_mut(),
            crate::pr_lifecycle::PrLifecycle::Ended(_) => panic!("the PR lifecycle ended"),
        }
    }

    /// A hub state with the lead's READY verdict, the worker's durable READY and `sp` on top.
    fn with_spawn_at(sp: crate::state::Spawn, sha: &str) -> crate::state::State {
        let mut state = worker_ready(sha);
        lifecycle_mut(&mut state).review = review_state_of(&sp, sha);
        state.spawns.insert("sp".into(), sp);
        state
    }

    fn with_spawn(sp: crate::state::Spawn) -> crate::state::State {
        with_spawn_at(sp, H)
    }

    #[tokio::test]
    async fn an_unreadable_hub_refuses_the_verdict_first() {
        let f = Fake::new();
        let (r, _) = f.run_review(H, None, None, None).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains("the hub is unreadable, so no `review.verdict` proves anything"),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
        // --skip-review excuses a missing review, never a verdict the hub cannot prove.
        let f = Fake::new();
        let (r, _) = f
            .run_review(H, None, Some("lead reviewed it by hand"), None)
            .await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("the hub is unreadable"), "{e}");
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[tokio::test]
    async fn a_due_review_without_its_comment_refuses_and_names_the_reviewer() {
        let f = Fake::new();
        let state = with_spawn(reviewer_spawn(H, None));
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("agent:h/s/s-rv7-01234567"), "{e}");
        assert!(e.contains("7m"), "{e}");
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[tokio::test]
    async fn a_review_at_the_head_merges_and_prints_its_findings() {
        let f = Fake::new();
        let mut state = with_spawn(reviewer_running(H));
        let ready = format!("ok\nVERDICT: READY {H}");
        let review = format!("1. nit\n\nREVIEW: {} 3 findings", &H[..8]);
        f.comments(&[(&ready, "OWNER"), (&review, "MEMBER")]);
        apply_agent(
            &mut state,
            "agent:h/s/s-rv7-01234567",
            crate::event::Known::ReviewPosted(crate::event::ReviewPosted {
                repo: "o/r".into(),
                pr: 7,
                sha: H.into(),
                findings: 3,
            }),
        );
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("review at 01234567: 3 findings")),
            "{said:?}"
        );
        assert!(
            said.iter()
                .any(|l| l.contains("READY at 01234567 by agent:h/s/lead")),
            "merge says who gave the verdict: {said:?}"
        );
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[tokio::test]
    async fn a_retire_older_than_the_reviewers_spawn_does_not_make_it_gone() {
        let f = Fake::new();
        let sp = reviewer_spawn(H, None);
        let agent = sp.request.agent.clone();
        let since = sp.since;
        let mut state = with_spawn(sp);
        let old = crate::state::Retire::requested(
            crate::event::RetireRequested {
                agent,
                host: "h".into(),
                decide: None,
                rule: None,
                replace_lead: None,
            },
            "agent:h/s/me".into(),
            "p".into(),
            since - chrono::Duration::hours(1),
            None,
        )
        .answered(crate::event::RetireOutcome::Retired);
        state.retires.insert("r".into(), old);
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("is due from"), "{e} {said:?}");
    }

    /// A reviewer whose pane closed, never retired and never back past `GONE_AFTER`, does not
    /// hold the merge forever; while it may still come back, it does.
    #[tokio::test]
    async fn a_reviewer_down_past_gone_after_merges_with_the_missing_note() {
        let f = Fake::new();
        let sp = reviewer_spawn(
            H,
            Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/s-rv7-01234567".into(),
                ok: true,
                pane: Some("w:1".into()),
                worktree: None,
                error: None,
            }),
        );
        let task = crate::review::task_of(&sp);
        let mut state = with_spawn(sp);
        state.spawns.get_mut("sp").unwrap().since = chrono::Utc::now() - chrono::Duration::hours(1);
        let down = chrono::Utc::now() - crate::state::GONE_AFTER + chrono::Duration::minutes(1);
        if let crate::pr_lifecycle::ReviewState::Running { down_since, .. } =
            &mut lifecycle_mut(&mut state).review
        {
            *down_since = Some(down);
        }
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("is due from agent:h/s/s-rv7-01234567"), "{e}");
        if let crate::pr_lifecycle::ReviewState::Running { down_since, .. } =
            &mut lifecycle_mut(&mut state).review
        {
            *down_since = Some(down - chrono::Duration::minutes(2));
        }
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("review missing") && l.contains("its agent is down")),
            "{said:?}"
        );
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
        // A handoff moved its task to a replacement that is up: that one still reviews.
        let (f, mut state) = (Fake::new(), state);
        let next = "agent:h/s/cx-rv7-01234567";
        state.agents.insert(
            next.into(),
            serde_json::from_value(serde_json::json!({
                "host": "h", "kind": null, "pane": null, "state": "working",
                "since": chrono::Utc::now(), "worked": null, "finished": null,
                "session": "x", "usage": null
            }))
            .unwrap(),
        );
        state.tasks.insert(
            task.clone(),
            serde_json::from_value(serde_json::json!({
                "project": "r", "title": "review", "url": null,
                "phase": {
                    "kind": "owned", "owner": next, "assignment": "h1",
                    "assigned_at": chrono::Utc::now(), "sub": "working"
                },
                "since": chrono::Utc::now(), "lead": null,
                "blocked_by": [], "handoffs": ["h1"]
            }))
            .unwrap(),
        );
        let replacement: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "cx-rv7-01234567", "agent": next, "host": "h", "session": "s",
            "repo": "o/r", "branch": "cx-rv7-01234567", "profile": "sonnet", "brief": "",
            "replaces": "agent:h/s/s-rv7-01234567", "why": "handoff"
        }))
        .unwrap();
        let spawn = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            },
            "r",
            crate::event::Known::SpawnRequested(Box::new(replacement)),
        )
        .into_event();
        state.apply(&spawn);
        let assignment = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            },
            "r",
            crate::event::Known::TaskAssigned(crate::event::TaskAssigned {
                agent: next.into(),
                lead: None,
                expect: None,
            }),
        )
        .task(&task)
        .into_event();
        state.apply(&assignment);
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains(&format!("is due from {next}")), "{e}");
    }

    #[tokio::test]
    async fn a_failed_reviewer_spawn_merges_with_the_missing_note() {
        let f = Fake::new();
        let mut sp = reviewer_spawn(H, None);
        sp.set_result_for_test(Some(crate::event::SpawnResult {
            detail: None,
            agent: sp.request.agent.clone(),
            ok: false,
            pane: None,
            worktree: None,
            error: Some("no pane".into()),
        }));
        let state = with_spawn(sp);
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("review missing") && l.contains("spawn failed")),
            "{said:?}"
        );
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[tokio::test]
    async fn skip_review_merges_posts_the_reason_and_logs_it_on_merge_done() {
        let f = Fake::new();
        let state = with_spawn(reviewer_spawn(H, None));
        let (r, said) = f
            .run_review(H, None, Some("lead reviewed it by hand"), Some(&state))
            .await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("review skipped") && l.contains("lead reviewed it by hand")),
            "{said:?}"
        );
        let posts = std::fs::read_to_string(f.dir.path().join("comment_posts")).unwrap();
        assert!(posts.contains("lead reviewed it by hand"), "{posts}");
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
        let done = done(
            "o/r",
            7,
            Merged {
                head: H.into(),
                commit: Some("m1".into()),
                already: false,
            },
            Some("lead reviewed it by hand"),
        );
        assert_eq!(
            done.skip_review.as_deref(),
            Some("lead reviewed it by hand")
        );
    }

    /// A worker spawn, its fresh READY and a lead's verdict at `H` in the hub state.
    fn worker_ready_state(profile_toml: &str) -> (Fake, crate::state::State) {
        let f = Fake::new();
        f.put("fleet.toml", profile_toml);
        let mut state = worker_ready(H);
        let age = chrono::Duration::minutes(2);
        {
            let open = lifecycle_mut(&mut state);
            if let Some(ready) = &mut open.ready {
                ready.at -= age;
            }
            if let crate::pr_lifecycle::ReviewState::Due { since, .. } = &mut open.review {
                *since -= age;
            }
        }
        (f, state)
    }

    #[tokio::test]
    async fn a_fresh_ready_whose_reviewer_spawn_is_not_written_yet_refuses() {
        let (f, state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        );
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("agent:h/s/s-rv7-01234567"), "{e}");
        assert!(e.contains("2m"), "{e}");
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    /// #616: a worker whose tree is of another repository than the PR's cannot lend that tree,
    /// so the reviewer is a fresh one on the worker's host and the gate waits for it.
    #[tokio::test]
    async fn a_fresh_ready_from_a_tree_of_another_repository_waits_for_a_fresh_reviewer() {
        let (f, mut state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        );
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains("review at 01234567 is due from agent:h/s/s-rv7-01234567"),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());
    }

    /// #617: the merge gate judges the same borrowed tree as the reviewer spawn: when the PR's
    /// repository is an initialized submodule of the worker's tree, the review is waiting, and
    /// Claude's trust question is about that submodule repository.
    #[test]
    fn a_due_review_in_a_worktree_submodule_waits_for_its_reviewer() {
        let (_d, tree, _sub, sha) = submodule_tree();
        let mut state = submodule_ready(&tree, &sha);
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "the submodule checkout holds the PR commit, so the host can spawn the reviewer"
        );
        state.hosts.get_mut("h").unwrap().claude_untrusted = Some(vec!["o/sub".into()]);
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Gone { .. })
            ),
            "the checkout opened is the submodule's, so its trust decides here too"
        );
    }

    /// The gate mirrors the spawn's stale-checkout fallback: a submodule at another commit is
    /// not borrowed, so the fresh placement decides instead.
    #[test]
    fn a_due_review_whose_submodule_checkout_is_stale_keeps_the_fresh_judgment() {
        let (_d, tree, _sub, sha) = submodule_tree();
        assert_ne!(
            sha, H,
            "the fixture must not accidentally use the READY sha"
        );
        let mut state = submodule_ready(&tree, H);
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "a fresh tree can start while its checkout repository is trusted"
        );
        state.hosts.get_mut("h").unwrap().claude_untrusted = Some(vec!["o/super".into()]);
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Gone { .. })
            ),
            "the fresh tree would be of untrusted o/super here, so no reviewer can start"
        );
    }

    /// A pin away cannot use the worker's local submodule checkout. Even with that checkout at
    /// the PR commit, the gate predicts the pinned fresh reviewer.
    #[test]
    fn a_due_review_pinned_elsewhere_does_not_borrow_a_worktree_submodule() {
        let (_d, tree, _sub, sha) = submodule_tree();
        let mut state = submodule_ready(&tree, &sha);
        state.hosts.insert(
            "h2".into(),
            serde_json::from_value(json!({
                "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/super"],
                "claude_untrusted": [], "ts": chrono::Utc::now(),
            }))
            .unwrap(),
        );
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\nhost = \"h2\"\n",
        )
        .unwrap();
        match review_due(&state, "o/sub", 7, &cfg, Utc::now(), "h") {
            Some(ReviewDue::Waiting { agent, spawned, .. }) => {
                assert_eq!(agent, format!("agent:h2/s/s-rv7-{}", &sha[..8]));
                assert!(!spawned);
            }
            got => panic!("{got:?}"),
        }
    }

    /// A merge running away from the worker cannot inspect the worker's tree for a borrowed
    /// submodule checkout. It still judges the fresh cross-repository placement, so a placement
    /// that can never start is missing rather than waiting without a bound.
    #[test]
    fn a_due_review_in_a_foreign_workers_tree_keeps_the_fresh_missing_judgment() {
        let mut state = worker_ready(H);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        let open = state.prs.remove("o/r#7").unwrap();
        state.prs.insert("o/sub#7".into(), open);
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "merge-host"),
                Some(ReviewDue::Waiting { .. })
            ),
            "a fresh tree can start while it is trusted"
        );
        state.hosts.get_mut("h").unwrap().claude_untrusted = Some(vec!["o/super".into()]);
        assert!(
            matches!(
                review_due(&state, "o/sub", 7, &cfg, Utc::now(), "merge-host"),
                Some(ReviewDue::Gone { .. })
            ),
            "the fresh tree would be of untrusted o/super here, so no reviewer can start"
        );
    }

    /// #616: a review profile's pin is honored by giving the reviewer its own tree on that host,
    /// not by refusing because the author's tree is elsewhere.
    #[test]
    fn a_due_review_whose_profile_is_pinned_elsewhere_waits_on_that_host() {
        let mut state = worker_ready(H);
        state.hosts.insert(
            "h2".into(),
            serde_json::from_value(json!({
                "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
                "claude_untrusted": [], "ts": chrono::Utc::now(),
            }))
            .unwrap(),
        );
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
host = \"h2\"
",
        )
        .unwrap();
        match review_due(&state, "o/r", 7, &cfg, Utc::now(), "h") {
            Some(ReviewDue::Waiting { agent, spawned, .. }) => {
                assert_eq!(agent, "agent:h2/s/s-rv7-01234567");
                assert!(!spawned);
            }
            got => panic!("{got:?}"),
        }
    }

    /// `review::want` chooses the checkout by the host that will run the reviewer, not by the
    /// host that writes its spawn; the gate's prediction must make the same choice.
    #[test]
    fn a_pinned_cross_repository_review_is_predicted_in_the_repository_its_pin_connects() {
        let mut state = worker_ready(H);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        lifecycle_mut(&mut state).ready.as_mut().unwrap().repo = Some("o/super".into());
        for (host, repos) in [("h", vec!["o/r"]), ("h2", vec!["o/super"])] {
            state.hosts.insert(
                host.into(),
                serde_json::from_value(json!({
                    "disk_free": 1, "disk_total": 1, "agents": 0, "repos": repos,
                    "claude_untrusted": [], "ts": chrono::Utc::now(),
                }))
                .unwrap(),
            );
        }
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
host = \"h2\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "h2 can open o/super and fetch o/r there"
        );
    }

    /// The PR repository is a choice only when the writer can read its fleet.toml and the
    /// reviewer host can open it; otherwise the fresh tree is of the worker's repository.
    #[test]
    fn a_cross_repository_review_needs_the_pr_repo_connected_on_both_hosts() {
        let mut state = worker_ready(H);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        lifecycle_mut(&mut state).ready.as_mut().unwrap().repo = Some("o/super".into());
        for (host, repos, untrusted) in [
            ("h", vec!["o/super"], vec![]),
            ("h2", vec!["o/super", "o/r"], vec!["o/r"]),
        ] {
            state.hosts.insert(
                host.into(),
                serde_json::from_value(json!({
                    "disk_free": 1, "disk_total": 1, "agents": 0, "repos": repos,
                    "claude_untrusted": untrusted, "ts": chrono::Utc::now(),
                }))
                .unwrap(),
            );
        }
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
host = \"h2\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "o/super is trusted on h2 even though o/r is not"
        );
    }

    /// GitHub slugs compare case-insensitively, but a host finds its checkout by the spelling
    /// the writer puts in the request. The gate must predict with that same spelling, or it
    /// waits forever for a spawn the writer refuses as unconnected on the pin.
    #[test]
    fn a_cross_repository_checkout_keeps_the_writer_s_spelling() {
        let mut state = worker_ready(H);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        lifecycle_mut(&mut state).ready.as_mut().unwrap().repo = Some("o/super".into());
        for (host, repos) in [("h", vec!["O/R"]), ("h2", vec!["o/r"])] {
            state.hosts.insert(
                host.into(),
                serde_json::from_value(json!({
                    "disk_free": 1, "disk_total": 1, "agents": 0, "repos": repos,
                    "claude_untrusted": [], "ts": chrono::Utc::now(),
                }))
                .unwrap(),
            );
        }
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
host = \"h2\"
",
        )
        .unwrap();
        match review_due(&state, "o/r", 7, &cfg, Utc::now(), "h") {
            Some(ReviewDue::Gone { why, .. }) => {
                assert!(why.contains("h2 does not connect O/R"), "{why}")
            }
            got => panic!("{got:?}"),
        }
    }

    /// #616: the worker's host writes the reviewer spawn even when the reviewer will run on the
    /// pinned host; the pre-spawn refusal must send the operator to the writer's log.
    #[tokio::test]
    async fn a_pinned_reviews_missing_spawn_names_the_worker_host_as_owing_it() {
        let (f, mut state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\nhost = \"h2\"\n",
        );
        state.hosts.insert(
            "h2".into(),
            serde_json::from_value(json!({
                "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
                "claude_untrusted": [], "ts": chrono::Utc::now(),
            }))
            .unwrap(),
        );
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("agent:h2/s/s-rv7-01234567"), "{e}");
        assert!(e.contains("host h owes it"), "{e}");
        assert!(!e.contains("host h2 owes it"), "{e}");
    }

    /// Once any reviewer spawn is written, that lifecycle evidence gates the merge even when
    /// this PR repository's fleet.toml is too old to explain the review routing again.
    #[test]
    fn a_written_reviewer_gates_even_when_the_pr_config_no_longer_names_it() {
        let state = with_spawn(reviewer_spawn(H, None));
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { spawned: true, .. })
            ),
            "the written spawn is the evidence"
        );
    }

    /// #569: a worker with no tree of its own gets no reviewer (`review::want`), so the gate
    /// says so at once.
    #[tokio::test]
    async fn a_fresh_ready_from_a_worker_with_no_tree_merges_with_the_missing_note() {
        let (f, mut state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        );
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.set_result_for_test(None);
            }
        }
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("review missing") && l.contains("no worktree of its own")),
            "{said:?}"
        );
    }

    /// #487: a claude reviewer no host can take never starts, so the gate says so at once
    /// instead of waiting the READY's hour on an agent that will not exist.
    #[tokio::test]
    async fn a_fresh_ready_whose_claude_reviewer_has_no_host_merges_with_the_missing_note() {
        let (f, mut state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        );
        let host = serde_json::json!({
            "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
            "claude_untrusted": ["o/r"], "ts": chrono::Utc::now(),
        });
        state
            .hosts
            .insert("h".into(), serde_json::from_value(host).unwrap());
        let (r, said) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter().any(|l| l.contains("review missing")
                && l.contains("no reviewer host")
                && l.contains("trust o/r on h")),
            "{said:?}"
        );
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
    }

    /// #616: when a cross-repository PR's own repository is connected and knows the reviewer,
    /// `review::want` makes the fresh tree there. Claude's trust question is therefore about
    /// that checkout, not about the worker repository the reviewer never opens.
    #[test]
    fn a_cross_repository_claude_review_is_trusted_by_the_tree_it_checks_out() {
        let mut state = worker_ready(H);
        for sp in state.spawns.values_mut() {
            if sp.request.name == "dv-7" {
                sp.request.repo = "o/super".into();
            }
        }
        lifecycle_mut(&mut state).ready.as_mut().unwrap().repo = Some("o/super".into());
        let host = serde_json::json!({
            "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r", "o/super"],
            "claude_untrusted": ["o/super"], "ts": chrono::Utc::now(),
        });
        state
            .hosts
            .insert("h".into(), serde_json::from_value(host).unwrap());
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "o/r is trusted on h even though the worker's o/super is not"
        );
    }

    #[test]
    fn a_due_review_falls_back_to_the_workers_repo_when_the_pr_repo_lacks_the_reviewer_profile() {
        let mut state = worker_ready(H);
        lifecycle_mut(&mut state).ready.as_mut().unwrap().repo = Some("o/worker".into());
        let host = serde_json::json!({
            "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
            "claude_untrusted": ["o/r"], "ts": chrono::Utc::now(),
        });
        state
            .hosts
            .insert("h".into(), serde_json::from_value(host).unwrap());
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Waiting { .. })
            ),
            "review::want places the reviewer in the worker's repo here"
        );
    }

    #[test]
    fn a_running_review_whose_reviewer_host_is_stale_is_missing_not_waiting_forever() {
        let sp = reviewer_spawn(
            H,
            Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/s-rv7-01234567".into(),
                ok: true,
                pane: Some("w:1".into()),
                worktree: None,
                error: None,
            }),
        );
        let mut state = with_spawn(sp);
        state.hosts.get_mut("h").unwrap().ts =
            chrono::Utc::now() - crate::doctor::HOST_LIVE - chrono::Duration::seconds(1);
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Gone { .. })
            ),
            "a reviewer host silent past its liveness window cannot still post the review"
        );
    }

    #[test]
    fn a_running_review_whose_reviewer_host_never_reported_is_missing_after_the_window() {
        let sp = reviewer_spawn(
            H,
            Some(crate::event::SpawnResult {
                detail: None,
                agent: "agent:h/s/s-rv7-01234567".into(),
                ok: true,
                pane: Some("w:1".into()),
                worktree: None,
                error: None,
            }),
        );
        let mut state = with_spawn(sp);
        state.hosts.clear();
        let older = chrono::Utc::now() - crate::doctor::HOST_LIVE - chrono::Duration::seconds(1);
        match &mut lifecycle_mut(&mut state).review {
            crate::pr_lifecycle::ReviewState::Running { since, .. } => *since = older,
            _ => panic!("not running"),
        }
        let cfg = review_config_of(
            "[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Gone { .. })
            ),
            "a reviewer host with no liveness evidence at all cannot be waited on forever"
        );
    }

    #[test]
    fn a_due_review_whose_worker_host_is_stale_is_missing_not_waiting_forever() {
        let mut state = worker_ready(H);
        let host = serde_json::json!({
            "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
            "ts": chrono::Utc::now() - chrono::Duration::minutes(11),
        });
        state
            .hosts
            .insert("h".into(), serde_json::from_value(host).unwrap());
        let cfg = review_config_of(
            "[profiles.devin]
kind = \"devin\"
review = \"sonnet\"
[profiles.sonnet]
kind = \"claude\"
prefix = \"s-\"
",
        )
        .unwrap();
        assert!(
            matches!(
                review_due(&state, "o/r", 7, &cfg, Utc::now(), "h"),
                Some(ReviewDue::Gone { .. })
            ),
            "a dead worker host cannot ever write this reviewer"
        );
    }

    #[tokio::test]
    async fn a_fresh_ready_from_a_profile_without_review_changes_nothing() {
        let (f, state) = worker_ready_state(
            "brief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\n",
        );
        let (r, _) = f.run_review(H, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(f.calls().contains("pr merge"), "{}", f.calls());
    }

    #[tokio::test]
    async fn a_moved_head_a_missing_verdict_or_red_checks_refuse_and_merge_nothing() {
        async fn refused(f: Fake, sha: &str, says: &str) {
            let e = format!("{:#}", f.run(sha, None).await.0.unwrap_err());
            assert!(e.contains(says), "{e}");
            assert!(!f.calls().contains("pr merge"), "{}", f.calls());
        }
        refused(Fake::new(), "abcdef12", "head moved").await;
        refused(Fake::new(), "xyz", "not a sha").await;

        // No verdict on the hub: comments are the trail only, whatever they say (#434).
        let f = Fake::new();
        let (r, _) = f
            .run_review(H, None, None, Some(&crate::state::State::default()))
            .await;
        assert!(format!("{:#}", r.unwrap_err()).contains("no verdict on the hub"));
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());

        // A kept CHANGES — a veto anyone may write — stops the merge (#434).
        let f = Fake::new();
        let (r, _) = f
            .run_review(
                H,
                None,
                None,
                Some(&verdict_state_at(crate::event::Verdict::Changes, H)),
            )
            .await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains("CHANGES at") && e.contains("by agent:h/s/lead"),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"), "{}", f.calls());

        let f = Fake::new();
        f.put("config_err", "gh: Server Error (HTTP 500)");
        refused(f, H, "HTTP 500").await;

        let f = Fake::new();
        f.put("checks", r#"[{"name":"build","bucket":"skipping"}]"#);
        refused(f, H, "no required checks").await;

        let f = Fake::new();
        f.put(
            "checks",
            r#"[{"name":"build","bucket":"pass"},{"name":"x","bucket":"weird"}]"#,
        );
        refused(f, H, "REQUIRED CHECK FAILED: x").await;

        let f = Fake::new();
        f.put("checks", r#"[{"name":"build","bucket":"fail"}]"#);
        f.put("checks_rc", "1");
        refused(f, H, "REQUIRED CHECK FAILED: build").await;

        let f = Fake::new();
        f.put("checks", r#"[{"name":"build","bucket":"pending"}]"#);
        f.put("checks_rc", "8");
        refused(f, H, "still running").await;

        let f = Fake::new();
        f.put("checks", "[]");
        refused(f, H, "no required checks").await;

        let f = Fake::new();
        f.put("checks", "");
        f.put("checks_rc", "1");
        refused(f, H, "unreadable").await;
    }

    #[tokio::test]
    async fn a_required_check_cancelled_before_any_step_ran_is_rerun_once() {
        let cancelled = r#"[{"name":"build","bucket":"cancel","link":"https://github.com/o/r/actions/runs/8/job/9"}]"#;
        let queued = r#"{"conclusion":"cancelled","steps":[]}"#;
        // Cancelled in the queue (#320): its job is re-run once, and its pass merges.
        let f = Fake::new();
        f.put("checks", cancelled);
        f.put("checks_rc", "1");
        f.put("job", queued);
        f.put("checks2", r#"[{"name":"build","bucket":"pass"}]"#);
        let (r, said) = f.run(H, None).await;
        r.unwrap();
        assert!(
            f.calls()
                .contains("api -X POST repos/o/r/actions/jobs/9/rerun")
        );
        assert!(
            said.iter()
                .any(|l| l.contains("build was cancelled before any step ran")),
            "{said:?}"
        );
        // Only once: its new attempt (job 10) cancelled again, it blocks.
        let f = Fake::new();
        f.put("checks", cancelled);
        f.put("checks_rc", "1");
        f.put("job", queued);
        f.put("checks2", &cancelled.replace("job/9", "job/10"));
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("REQUIRED CHECK FAILED: build"), "{e}");
        assert_eq!(f.calls().matches("/rerun").count(), 1, "{}", f.calls());
        // No re-run while another required check still runs (GitHub refuses one mid-run).
        let f = Fake::new();
        f.put(
            "checks",
            r#"[{"name":"build","bucket":"cancel","link":"https://github.com/o/r/actions/runs/8/job/9"},{"name":"test","bucket":"pending","link":"https://github.com/o/r/actions/runs/8/job/11"}]"#,
        );
        f.put("checks_rc", "1");
        f.put("job", queued);
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("still running"), "{e}");
        assert!(!f.calls().contains("/rerun"), "{}", f.calls());
        // Two checks named alike, one failed for real: refused, nothing re-run.
        let f = Fake::new();
        f.put(
            "checks",
            r#"[{"name":"build","bucket":"cancel","link":"https://github.com/o/r/actions/runs/8/job/9"},{"name":"build","bucket":"fail","link":"https://github.com/o/r/actions/runs/7/job/5"}]"#,
        );
        f.put("checks_rc", "1");
        f.put("job", queued);
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("REQUIRED CHECK FAILED"), "{e}");
        assert!(!f.calls().contains("/rerun"), "{}", f.calls());
        // A job whose own steps ran and was then cancelled is a real signal: no re-run.
        let f = Fake::new();
        f.put("checks", cancelled);
        f.put("checks_rc", "1");
        f.put(
            "job",
            r#"{"conclusion":"cancelled","steps":[{"name":"Set up job","conclusion":"success"},{"name":"cargo test","conclusion":"cancelled"},{"name":"checkout","conclusion":"success"}]}"#,
        );
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("REQUIRED CHECK FAILED: build"), "{e}");
        assert!(!f.calls().contains("/rerun"), "{}", f.calls());
    }

    #[test]
    fn a_job_never_ran_when_no_step_of_its_own_finished() {
        let job = |steps: &str| -> Value {
            serde_json::from_str(&format!(r#"{{"conclusion":"cancelled","steps":{steps}}}"#))
                .unwrap()
        };
        assert!(never_ran(&job("[]")));
        assert!(never_ran(&job(
            r#"[{"name":"Set up job","conclusion":"success"},{"name":"checkout","conclusion":null}]"#
        )));
        assert!(!never_ran(&job(
            r#"[{"name":"checkout","conclusion":"success"}]"#
        )));
        assert!(!never_ran(&job(
            r#"[{"name":"test","conclusion":"failure"}]"#
        )));
        let failed: Value = serde_json::from_str(r#"{"conclusion":"failure","steps":[]}"#).unwrap();
        assert!(!never_ran(&failed), "only a cancelled job");
        assert_eq!(
            job_of("https://github.com/o/r/actions/runs/8/job/9"),
            Some("9")
        );
        assert_eq!(job_of("https://example.com/status/1"), None);
    }

    /// A `git` call in `dir` with a throwaway identity; returns stdout, panics on failure.
    fn sh(dir: &Path, args: &[&str]) -> String {
        let o = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "git {args:?} in {}: {}",
            dir.display(),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8(o.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn a_ready_at_another_sha_carries_only_across_clean_merges_of_the_base() {
        // `checkout` is a working clone of the bare `origin`: `main` and the PR head
        // (`pull/7/head`) are pushed to it, so `carried` has real objects to walk.
        let pair = |f: &Fake| -> PathBuf {
            let dir = f.dir.path();
            let co = dir.join("checkout");
            sh(dir, &["init", "-q", "--bare", "origin"]);
            std::fs::create_dir(&co).unwrap();
            sh(&co, &["init", "-q", "-b", "main"]);
            sh(&co, &["remote", "add", "origin", "../origin"]);
            sh(&co, &["commit", "-q", "--allow-empty", "-m", "m0"]);
            sh(&co, &["push", "-q", "origin", "main"]);
            co
        };
        // On feat: commit the approved sha, advance main, merge it back, push the PR head.
        let approved_at_x = |f: &Fake, co: &Path, build: &dyn Fn(&Path)| {
            let x = {
                sh(co, &["checkout", "-q", "-B", "feat", "main"]);
                sh(co, &["commit", "-q", "--allow-empty", "-m", "x"]);
                sh(co, &["rev-parse", "HEAD"])
            };
            sh(co, &["checkout", "-q", "main"]);
            sh(co, &["commit", "-q", "--allow-empty", "-m", "m1"]);
            sh(co, &["push", "-q", "-f", "origin", "main"]);
            sh(co, &["checkout", "-q", "feat"]);
            build(co);
            let h = sh(co, &["rev-parse", "HEAD"]);
            sh(co, &["push", "-q", "-f", "origin", "HEAD:refs/pull/7/head"]);
            sh(co, &["checkout", "-q", "main"]);
            f.put("head", &h);
            (h, x)
        };

        // A READY at X counts at a head that is only X plus a clean merge of main.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            sh(co, &["merge", "-q", "--no-edit", "main"]);
        });
        let state = with_spawn_at(reviewer_running(&x), &x);
        let ready = format!("ok\nVERDICT: READY {x}");
        let review = format!("looks good\nREVIEW: {x} 0 findings");
        f.comments(&[(&ready, "OWNER"), (&review, "OWNER")]);
        let mut state = state;
        apply_agent(
            &mut state,
            &format!("agent:h/s/s-rv7-{}", &x[..8]),
            crate::event::Known::ReviewPosted(crate::event::ReviewPosted {
                repo: "o/r".into(),
                pr: 7,
                sha: x.clone(),
                findings: 0,
            }),
        );
        let (r, said) = f.run_review(&h, None, None, Some(&state)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(said.iter().any(|l| l.contains("carried")), "{said:?}");
        assert!(
            said.iter()
                .any(|l| l.contains(&format!("review at {}: 0 findings", &x[..8]))),
            "{said:?}"
        );
        assert!(f.calls().contains("pr merge"));

        // ... and across a chain of them.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            for _ in 0..3 {
                sh(co, &["merge", "-q", "--no-edit", "main"]);
                sh(co, &["checkout", "-q", "main"]);
                sh(co, &["commit", "-q", "--allow-empty", "-m", "more"]);
                sh(co, &["push", "-q", "-f", "origin", "main"]);
                sh(co, &["checkout", "-q", "feat"]);
                sh(co, &["merge", "-q", "--no-edit", "main"]);
            }
        });
        let (r, _) = f.run_review(&h, None, None, Some(&verdict_state(&x))).await;
        assert!(r.is_ok(), "{r:?}");

        // A hand-edited merge (its tree is not merge-tree's) does not carry.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            sh(co, &["merge", "-q", "--no-commit", "main"]);
            std::fs::write(co.join("edited"), "by hand").unwrap();
            sh(co, &["add", "edited"]);
            sh(co, &["commit", "-q", "-m", "merged, and touched"]);
        });
        let (r, _) = f.run_review(&h, None, None, Some(&verdict_state(&x))).await;
        assert!(
            format!("{:#}", r.as_ref().unwrap_err()).contains("not the clean auto-merge"),
            "{r:?}"
        );
        assert!(!f.calls().contains("pr merge"));

        // A plain commit on top of X is not a merge to carry over.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            sh(co, &["commit", "-q", "--allow-empty", "-m", "not a merge"]);
        });
        let (r, _) = f.run_review(&h, None, None, Some(&verdict_state(&x))).await;
        assert!(
            format!("{:#}", r.as_ref().unwrap_err()).contains("not a two-parent merge"),
            "{r:?}"
        );

        // A merge whose other parent never landed on the base does not carry.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            sh(co, &["checkout", "-q", "-b", "topic"]);
            sh(co, &["commit", "-q", "--allow-empty", "-m", "topic"]);
            sh(co, &["checkout", "-q", "feat"]);
            sh(co, &["merge", "-q", "--no-ff", "--no-edit", "topic"]);
        });
        let (r, _) = f.run_review(&h, None, None, Some(&verdict_state(&x))).await;
        assert!(
            format!("{:#}", r.as_ref().unwrap_err()).contains("not on origin/main"),
            "{r:?}"
        );

        // A READY at a sha that is not an ancestor of the head does not carry.
        let f = Fake::new();
        pair(&f);
        let (r, _) = f
            .run_review(H, None, None, Some(&verdict_state(&"f".repeat(40))))
            .await;
        assert!(
            format!("{:#}", r.as_ref().unwrap_err()).contains("does not carry"),
            "{r:?}"
        );

        // More than 50 commits between the verdict and the head refuse to be walked.
        let f = Fake::new();
        let co = pair(&f);
        let (h, x) = approved_at_x(&f, &co, &|co| {
            for _ in 0..51 {
                sh(co, &["checkout", "-q", "main"]);
                sh(co, &["commit", "-q", "--allow-empty", "-m", "m"]);
                sh(co, &["checkout", "-q", "feat"]);
                sh(co, &["merge", "-q", "--no-ff", "--no-edit", "main"]);
            }
            sh(co, &["push", "-q", "-f", "origin", "main"]);
        });
        let (r, _) = f.run_review(&h, None, None, Some(&verdict_state(&x))).await;
        assert!(
            format!("{:#}", r.as_ref().unwrap_err()).contains("more than 50"),
            "{r:?}"
        );

        // A CHANGES the hub keeps is never carried past.
        let f = Fake::new();
        let co = pair(&f);
        let (h, _) = approved_at_x(&f, &co, &|co| {
            sh(co, &["merge", "-q", "--no-edit", "main"]);
        });
        let (r, _) = f
            .run_review(
                &h,
                None,
                None,
                Some(&verdict_state_at(crate::event::Verdict::Changes, &h)),
            )
            .await;
        assert!(r.is_err());
        assert!(!f.calls().contains("pr merge"));
    }

    #[tokio::test]
    async fn a_pin_rewind_refuses_unless_allowed_with_a_reason() {
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        let rewind = || {
            let f = Fake::new();
            let patch = format!("@@ -1 +1 @@\n-Subproject commit {a}\n+Subproject commit {b}");
            f.put("files", &serde_json::to_string(&("sub", patch)).unwrap());
            f.put(
                "sub",
                &serde_json::to_string(&("submodule", "c".repeat(40), "../sub.git")).unwrap(),
            );
            f.put("compare", "behind\n");
            f
        };
        let f = rewind();
        let (r, _) = f.run(H, None).await;
        let e = format!("{:#}", r.unwrap_err());
        assert!(
            e.contains("sub moves from main's") && e.contains("--allow-pin-rewind"),
            "{e}"
        );
        assert!(!f.calls().contains("pr merge"));

        let f = rewind();
        let (r, said) = f.run(H, Some("revert of a bad bump")).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter()
                .any(|l| l.contains("ALLOWED pin rewind") && l.contains("revert of a bad bump"))
        );

        let f = rewind();
        f.put("compare", "ahead\n");
        assert!(f.run(H, None).await.0.is_ok(), "a forward pin merges");

        let f = rewind();
        std::fs::remove_file(f.dir.path().join("compare")).unwrap();
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("not forward"), "an unprovable pin refuses: {e}");
        assert!(!f.calls().contains("pr merge"));

        let f = rewind();
        f.put(
            "sub",
            &serde_json::to_string(&("submodule", "c".repeat(40), "https://gitlab.com/o/sub.git"))
                .unwrap(),
        );
        let e = format!("{:#}", f.run(H, None).await.0.unwrap_err());
        assert!(e.contains("not on GitHub"), "{e}");
        assert!(!f.calls().contains("pr merge"));

        let f = rewind();
        f.put("compare", "identical\n");
        assert!(f.run(H, None).await.0.is_ok(), "a forward pin merges");
    }

    #[tokio::test]
    async fn the_base_branchs_gate_runs_in_the_checkout_and_a_red_gate_or_a_push_during_it_refuses()
    {
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .status()
                .unwrap()
                .success();
            assert!(ok, "git {args:?}");
        };
        let gated = |exit: u8| {
            let f = Fake::new();
            f.put(
                "fleet.toml",
                "[merge]\ngate = \"gate.sh\"\n[profiles.devin]\nkind = \"devin\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n",
            );
            let co = f.dir.path().join("checkout");
            std::fs::create_dir(&co).unwrap();
            let g = co.join("gate.sh");
            crate::write_script(
                &g,
                &format!(
                    "#!/bin/sh\necho \"gate $1 $AGENT_FLEET_MERGE_PR\"\ntouch {d}/gated\nexit {exit}\n",
                    d = f.dir.path().display()
                ),
            );
            // A checkout on main whose origin is itself: its gate is the base branch's.
            git(&co, &["init", "-q", "-b", "main"]);
            git(
                &co,
                &[
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "add",
                    "gate.sh",
                ],
            );
            git(
                &co,
                &[
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "commit",
                    "-qm",
                    "gate",
                ],
            );
            git(&co, &["remote", "add", "origin", co.to_str().unwrap()]);
            f
        };
        let f = gated(0);
        let (r, said) = f.run(H, None).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            said.iter().any(|l| l == &format!("gate {H} o/r#7")),
            "{said:?}"
        );
        assert!(
            !f.calls().contains("pr checks"),
            "a gate replaces the checks"
        );

        let f = gated(1);
        let (r, _) = f.run(H, None).await;
        assert!(format!("{:#}", r.unwrap_err()).contains("MERGE GATE FAILED"));
        assert!(!f.calls().contains("pr merge"));

        let f = gated(0);
        f.put("head2", &"9".repeat(40));
        let (r, _) = f.run(H, None).await;
        assert!(format!("{:#}", r.unwrap_err()).contains("head moved during the gate"));
        assert!(!f.calls().contains("pr merge"));

        // A CHANGES written while the gate runs stops the merge: the verdict is re-read.
        let f = gated(0);
        let changes = verdict_state_at(crate::event::Verdict::Changes, H);
        let hub_now = move || {
            let s = changes.clone();
            Box::pin(async move { Some(s) })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Option<crate::state::State>> + Send>,
                >
        };
        let (r, _) = f
            .run_inner(H, None, None, Some(&verdict_state(H)), Some(&hub_now))
            .await;
        assert!(format!("{:#}", r.unwrap_err()).contains("CHANGES"));
        assert!(!f.calls().contains("pr merge"));

        // A fresh durable READY written while the gate runs reopens the independent review:
        // the review evidence is re-read with the verdict, not only before the long gate.
        let f = gated(0);
        let mut initial = worker_ready(H);
        if let Some(crate::pr_lifecycle::PrLifecycle::Open(open)) = initial.prs.get_mut("o/r#7") {
            open.review = crate::pr_lifecycle::ReviewState::Reviewed {
                sha: H.into(),
                findings: 0,
                by: "agent:h/s/rv".into(),
                at: Utc::now(),
            };
        }
        let mut reopened = initial.clone();
        let new_ready = "ffffffffffffffffffffffffffffffffffffffff";
        apply_agent(
            &mut reopened,
            "agent:h/s/dv-7",
            tell(
                "agent:h/s/dv-7",
                "READY",
                &format!("gates green at {new_ready}"),
            ),
        );
        let hub_now = move || {
            let s = reopened.clone();
            Box::pin(async move { Some(s) })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Option<crate::state::State>> + Send>,
                >
        };
        let (r, _) = f
            .run_inner(H, None, None, Some(&initial), Some(&hub_now))
            .await;
        assert!(format!("{:#}", r.unwrap_err()).contains("review at ffffffff is due"));
        assert!(!f.calls().contains("pr merge"));

        // The PR's own branch rewrote the gate: a checkout off the base branch still does not
        // judge. The merge runs the base branch's gate from a detached worktree instead.
        let f = gated(0);
        let co = f.dir.path().join("checkout");
        git(&co, &["checkout", "-q", "-b", "pr"]);
        std::fs::write(co.join("gate.sh"), "#!/bin/sh\nexit 0\n").unwrap();
        git(
            &co,
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-qam",
                "pass",
            ],
        );
        let (r, said) = f.run(H, None).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(
            f.dir.path().join("gated").exists(),
            "the base gate did not run"
        );
        assert!(
            said.iter().any(|l| l == &format!("gate {H} o/r#7")),
            "{said:?}"
        );
        assert!(f.calls().contains("pr merge"));

        let f = gated(0);
        std::fs::write(f.dir.path().join("checkout/gate.sh"), "#!/bin/sh\nexit 0\n").unwrap();
        let (r, _) = f.run(H, None).await;
        assert!(format!("{:#}", r.unwrap_err()).contains("local changes"));
    }

    #[tokio::test]
    async fn git_children_do_not_inherit_repository_environment() {
        const CHILD: &str = "AGENT_FLEET_TEST_GIT_ENV_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let out = tokio::process::Command::new(std::env::current_exe().unwrap())
                .arg("merge::tests::git_children_do_not_inherit_repository_environment")
                .arg("--exact")
                .env(CHILD, "1")
                .env("GIT_DIR", "elsewhere")
                .env("GIT_WORK_TREE", "elsewhere")
                .env("GIT_INDEX_FILE", "elsewhere")
                .env("GIT_COMMON_DIR", "elsewhere")
                .env("GIT_CONFIG_COUNT", "1")
                .env("GIT_CONFIG_KEY_7", "core.hooksPath")
                .env("GIT_CONFIG_VALUE_7", "elsewhere")
                .output()
                .await
                .unwrap();
            assert!(
                out.status.success(),
                "child: {}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            return;
        }
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c")
            .arg("[ -z \"$GIT_DIR\" ] && [ -z \"$GIT_WORK_TREE\" ] && [ -z \"$GIT_INDEX_FILE\" ] && [ -z \"$GIT_COMMON_DIR\" ] && [ -z \"$GIT_CONFIG_COUNT\" ] && [ -z \"$GIT_CONFIG_KEY_7\" ] && [ -z \"$GIT_CONFIG_VALUE_7\" ]");
        scrub_git_env(&mut cmd);
        assert!(cmd.status().await.unwrap().success());
    }

    #[tokio::test]
    async fn a_non_main_base_is_judged_from_a_detached_base_worktree() {
        let f = Fake::new();
        f.put("fleet.toml", "[merge]\ngate = \"gate.sh\"\n");
        f.put("base", "feat/calai-meals");
        // Canonical: a macOS tempdir is /var/folders/… while a shell's $PWD resolves /private/var.
        let dir = &f.dir.path().canonicalize().unwrap();
        let co = dir.join("checkout");
        std::fs::create_dir(&co).unwrap();
        sh(dir, &["init", "-q", "--bare", "origin"]);
        sh(&co, &["init", "-q", "-b", "main"]);
        sh(&co, &["remote", "add", "origin", "../origin"]);
        crate::write_script(&co.join("gate.sh"), "#!/bin/sh\nexit 3\n");
        sh(&co, &["add", "gate.sh"]);
        sh(&co, &["commit", "-qm", "main gate"]);
        sh(&co, &["push", "-q", "origin", "main"]);
        sh(&co, &["checkout", "-q", "-b", "feat/calai-meals"]);
        std::fs::write(
            co.join("gate.sh"),
            format!(
                "#!/bin/sh\ngit worktree lock .\necho \"gate $1 $PWD\"\nprintf %s \"$PWD\" > {d}/gate-pwd\nexit 0\n",
                d = dir.display()
            ),
        )
        .unwrap();
        sh(&co, &["add", "gate.sh"]);
        sh(&co, &["commit", "-qm", "feat gate"]);
        sh(&co, &["push", "-q", "origin", "feat/calai-meals"]);
        sh(&co, &["checkout", "-q", "main"]);
        let stale = dir.join("merge-gate.base.stale");
        sh(
            &co,
            &[
                "worktree",
                "add",
                "--detach",
                stale.to_str().unwrap(),
                "origin/main",
            ],
        );
        let orphan = dir.join("merge-gate.base.orphan");
        std::fs::create_dir(&orphan).unwrap();

        let (r, said) = f.run(H, None).await;
        assert!(r.is_ok(), "{r:?}; said {said:?}");
        let used = std::fs::read_to_string(dir.join("gate-pwd")).unwrap();
        assert_ne!(used, co.display().to_string());
        assert!(
            used.contains("merge-gate.base."),
            "the gate ran outside a detached base worktree: {used}"
        );
        assert!(
            said.iter()
                .any(|l| l.contains("merge gate gate.sh") && l.contains(&used)),
            "{said:?}"
        );
        assert!(
            !Path::new(&used).exists(),
            "the base worktree was not cleaned up"
        );
        assert!(
            !sh(&co, &["worktree", "list", "--porcelain"]).contains(&used),
            "the base worktree is still registered"
        );
        assert!(
            !stale.exists(),
            "the crashed gate's worktree was not reaped"
        );
        assert!(
            !sh(&co, &["worktree", "list", "--porcelain"]).contains("merge-gate.base.stale"),
            "the crashed gate's worktree is still registered"
        );
        assert!(
            orphan.exists(),
            "an unregistered sibling is not this repository's to remove"
        );
    }

    #[tokio::test]
    async fn a_checkout_moved_under_another_gate_still_cannot_inject_its_gate() {
        let f = Fake::new();
        f.put("fleet.toml", "[merge]\ngate = \"gate.sh\"\n");
        let co = f.dir.path().join("checkout");
        std::fs::create_dir(&co).unwrap();
        crate::write_script(&co.join("gate.sh"), "#!/bin/sh\nexit 0\n");
        let git = |args: &[&str]| {
            let ok = std::process::Command::new("git")
                .arg("-C")
                .arg(&co)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .status()
                .unwrap()
                .success();
            assert!(ok, "git {args:?}");
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["add", "gate.sh"]);
        git(&["commit", "-qm", "gate"]);
        git(&["remote", "add", "origin", co.to_str().unwrap()]);
        // Another gate holds the lock, then moves the checkout to a PR branch with a red gate.
        // The waiting merge must still use origin/main's gate, never that checkout's.
        let lock = co.join(".git/agent-fleet-merge.lock");
        let held = crate::retire::lock_file(&lock, Duration::ZERO, "test")
            .await
            .unwrap();
        let other = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            git(&["checkout", "-q", "-b", "pr"]);
            std::fs::write(co.join("gate.sh"), "#!/bin/sh\nexit 1\n").unwrap();
            git(&["commit", "-qam", "red gate"]);
            drop(held);
        };
        let ((r, _), ()) = tokio::join!(f.run(H, None), other);
        assert!(r.is_ok(), "{r:?}");
        assert!(f.calls().contains("pr merge"));
    }

    /// A gh error is said once, not dropped, and a `merge.done` the hub did not take is written
    /// again instead of leaving the lifecycle open until a restart.
    #[tokio::test]
    async fn the_terminal_watch_says_a_gh_error_once_and_retries_a_failed_write() {
        let pr = |state: &str| Pr {
            state: state.into(),
            head: H.into(),
            base: "main".into(),
            mergeable: "MERGEABLE".into(),
            commit: (state == "MERGED").then(|| "m1".into()),
        };
        let views = std::sync::Mutex::new(vec![
            Ok(pr("MERGED")),
            Ok(pr("MERGED")),
            Ok(pr("OPEN")),
            Err(anyhow!("gh: rate limited")),
            Err(anyhow!("gh: rate limited")),
        ]);
        let (writes, said) = (
            std::sync::Mutex::new(0),
            std::sync::Mutex::new(Vec::<String>::new()),
        );
        follow_terminal(
            ("o/r", 7, H, None),
            Duration::from_millis(1),
            || {
                let v = views.lock().unwrap().pop().unwrap();
                async move { v }
            },
            |done| {
                assert_eq!(done.commit.as_deref(), Some("m1"));
                let mut n = writes.lock().unwrap();
                *n += 1;
                let ok = *n > 1;
                async move { ok }
            },
            &|l| said.lock().unwrap().push(l),
        )
        .await;
        assert_eq!(*writes.lock().unwrap(), 2, "the failed write is retried");
        let said = said.into_inner().unwrap();
        assert_eq!(
            said.iter().filter(|l| l.contains("rate limited")).count(),
            1,
            "{said:?}"
        );
        assert!(views.lock().unwrap().is_empty());
    }

    #[test]
    fn the_terminal_watch_writes_done_only_when_github_is_terminal() {
        let view = |state: &str, head: &str| Pr {
            state: state.into(),
            head: head.into(),
            base: "main".into(),
            mergeable: "MERGEABLE".into(),
            commit: (state == "MERGED").then(|| "m1".into()),
        };
        let done = terminal_watch_done("o/r", 7, H, Some("manually reviewed"), &view("MERGED", H))
            .expect("merged at the requested head");
        assert_eq!(done.sha, H);
        assert_eq!(done.commit.as_deref(), Some("m1"));
        assert_eq!(done.skip_review.as_deref(), Some("manually reviewed"));
        let moved = terminal_watch_done(
            "o/r",
            7,
            H,
            Some("manually reviewed"),
            &view("MERGED", "ffffffffffffffffffffffffffffffffffffffff"),
        )
        .expect("merged at another head is still terminal");
        assert_eq!(moved.sha, "ffffffffffffffffffffffffffffffffffffffff");
        assert_eq!(
            moved.skip_review, None,
            "the reason only belongs to its own head"
        );
        let closed = terminal_watch_done("o/r", 7, H, None, &view("CLOSED", H))
            .expect("closed without merging is terminal");
        assert_eq!(closed.sha, H);
        assert_eq!(closed.commit, None);
        assert!(
            terminal_watch_done("o/r", 7, H, None, &view("OPEN", H)).is_none(),
            "open: keep watching"
        );
    }

    #[test]
    fn merge_done_is_owed_for_a_merged_pr_never_for_one_only_issued() {
        let merged = |commit, already| Merged {
            head: H.into(),
            commit,
            already,
        };
        assert!(
            terminal_done("o/r", 7, merged(Some("m1".into()), false), None).is_some(),
            "a merge seen landed is terminal"
        );
        assert!(
            terminal_done("o/r", 7, merged(None, true), None).is_some(),
            "a repeated request that finds the PR merged is terminal even without a commit id"
        );
        assert!(
            terminal_done("o/r", 7, merged(None, false), None).is_none(),
            "a merge merely issued to a queue is not terminal: its verdict is not spent"
        );
    }

    /// No host watches a merge the CLI only queued (#509): the note says how its lifecycle ends.
    #[test]
    fn a_locally_queued_merge_says_how_to_write_its_merge_done() {
        let n = queued_note("o/r", 7, H);
        assert!(n.contains("merge.done is not written"), "{n}");
        assert!(n.contains(&format!("agent-fleet merge o/r#7 {H}")), "{n}");
    }

    #[tokio::test]
    async fn a_pr_already_merged_at_the_approved_head_is_reported_not_merged_again() {
        let f = Fake::new();
        f.put("merged", "");
        let (r, _) = f.run(H, None).await;
        let m = r.unwrap();
        assert!(m.already && m.commit.as_deref() == Some("m1"), "{m:?}");
        assert!(!f.calls().contains("pr merge"));
    }

    #[test]
    fn the_merge_table_is_read_and_the_rest_ignored() {
        let c = config_of("brief = \"b.md\"\n[merge]\ngate = \"scripts/merge-gate.sh\"\nhost = \"box\"\n[profiles.x]\nkind = \"claude\"\n").unwrap();
        assert_eq!(c.gate.as_deref(), Some("scripts/merge-gate.sh"));
        assert_eq!(c.host.as_deref(), Some("box"));
        assert_eq!(config_of("brief = \"b.md\"\n").unwrap(), Config::default());
        assert!(
            config_of("[merge]\ngates = \"x\"\n").is_err(),
            "unknown key"
        );
        assert!(
            config_of("[merge]\ngate = \"../x.sh\"\n").is_err(),
            "outside the repo"
        );
        assert!(
            config_of("[merge]\ngate = \"/bin/true\"\n").is_err(),
            "absolute"
        );
        let full = "brief = \"b.md\"\n[merge]\ngate = \"g.sh\"\n[profiles.x]\nkind = \"claude\"\n[[rules]]\nprofile = \"x\"\n";
        crate::spawn::FleetConfig::parse(full).expect("spawn reads a fleet.toml with [merge]");
    }

    #[test]
    fn a_submodule_patch_gives_both_pins_and_a_file_patch_none() {
        let a = "5762a54520a35acae97c676c68c7306f9d27d330";
        let b = "b5500707cad7da0f8fb8736bcfa09a0206872d2c";
        let p = format!("@@ -1 +1 @@\n-Subproject commit {a}\n+Subproject commit {b}");
        assert_eq!(pin_change(&p), Some((a.into(), b.into())));
        assert_eq!(
            pin_change(&format!("@@ -0,0 +1 @@\n+Subproject commit {b}")),
            None
        );
        assert_eq!(pin_change("@@ -1 +1 @@\n-a\n+b"), None);
    }

    #[test]
    fn submodule_urls_on_github_name_their_repo() {
        for u in [
            "https://github.com/o/sub.git",
            "https://github.com/o/sub",
            "git@github.com:o/sub.git",
            "ssh://git@github.com/o/sub.git",
            "../sub.git",
        ] {
            assert_eq!(github_slug(u, "o/r").as_deref(), Some("o/sub"), "{u}");
        }
        assert_eq!(github_slug("https://gitlab.com/o/sub.git", "o/r"), None);
        assert_eq!(github_slug("https://github.com/o", "o/r"), None);
    }

    #[test]
    fn required_checks_pass_wait_or_fail() {
        let v = |b: &[(&str, &str)]| {
            json!(
                b.iter()
                    .map(|(n, b)| json!({"name": n, "bucket": b}))
                    .collect::<Vec<_>>()
            )
        };
        assert_eq!(
            checks(&v(&[("build", "pass"), ("lint", "skipping")])),
            Ok(None)
        );
        assert_eq!(
            checks(&v(&[("build", "pass"), ("mac", "pending")])),
            Ok(Some(vec!["mac".into()]))
        );
        assert_eq!(
            checks(&v(&[
                ("build", "fail"),
                ("mac", "pending"),
                ("x", "cancel")
            ])),
            Err(vec!["build".into(), "x".into()])
        );
        assert_eq!(
            checks(&v(&[])),
            Err(vec![]),
            "no required checks proves nothing"
        );
    }
}
