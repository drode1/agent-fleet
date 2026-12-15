//! An independent reviewer at READY (#369), for a worker that cannot run review subagents: a
//! profile's `review = "<profile>"` makes its agent's `READY <owner/repo>#<pr> ... <sha>` spawn one
//! reviewer of that profile for the PR at that sha. It borrows the worker's own worktree when
//! that tree can hold the PR (#569), including through an initialized submodule checkout at the
//! PR commit in it (#617), and otherwise gets a fresh worktree of the PR head (#616). The
//! reviewer posts one PR comment ending
//! `REVIEW: <sha> <n findings>` (never a `VERDICT`), writes the durable `review.posted`, marks
//! its task done and tells the worker's lead `DONE`; the lead still decides and merges, and
//! `auto_retire` retires it.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Duration, Utc};

use crate::event::{Known, Level, SpawnRequested, TaskAssigned, TaskCreated};
use crate::host::Host;
use crate::spawn::{FleetConfig, find_spawn, load_in, name_problem, render, task_project};
use crate::state::State;

/// The reviewer brief when the repository's fleet.toml names no `review_brief`.
pub const GENERIC: &str = "\
You are @@NAME@@, an independent reviewer: you review pull request @@SLUG@@#@@PR@@ at commit @@SHA@@, opened by @@WORKER@@, and change nothing. Your lead is @@LEAD@@.

@@TREE@@

1. `git rev-parse HEAD` must print @@SHA@@. If it prints anything else, post one PR comment saying `not reviewed: HEAD of the tree is <what it printed>, not @@SHA8@@` (no `REVIEW:` line), `agent-fleet tell @@LEAD@@ BLOCKED @@SLUG@@#@@PR@@ \"HEAD is <what it printed>, not @@SHA8@@: not reviewed\"`, and stop with your task left open: the lead decides.
2. Read the PR (`gh pr view @@PR@@ -R @@SLUG@@`), the issue it closes, and the repository's rules (AGENTS.md, CLAUDE.md, CONTRIBUTING.md, whichever exist).
3. Review the commit, not the working files: `git diff <merge base> @@SHA@@` and `git show @@SHA@@:<path>`. Check correctness, tests, what the issue asks, the repository's rules. Build and run tests only while `git status --porcelain` prints nothing (they reuse the tree's own build output); otherwise say in your comment that they were not run because the tree had uncommitted changes.
4. Post ONE comment on the PR: the findings ranked, most severe first, each with file:line, what is wrong and why. Its last line is exactly `REVIEW: @@SHA@@ <n findings>`.
5. Never write a `VERDICT`, never push, never merge: the lead decides.
6. `agent-fleet task done @@TASK@@`, then `agent-fleet tell @@LEAD@@ DONE @@SLUG@@#@@PR@@ \"review at @@SHA8@@: <n> findings\"`, and stop.
";

/// What a reviewer spawn's `why` says before the review profile; `made` reads it back.
const MADE: &str = " has review = ";

/// Whether `sp` is a reviewer's spawn, as `serve` writes it (a host asks, `why` names the
/// review profile): its tree holds no work, which `retire` reads (#383).
pub fn made(sp: &crate::state::Spawn) -> bool {
    sp.by.starts_with("host:") && sp.request.why.contains(MADE)
}

/// The worker, PR and full sha a reviewer spawn's `why` carries, as `serve` writes it:
/// `<worker> READY <owner/repo>#<pr> at <sha>; profile …`.
pub(crate) fn made_parts(why: &str) -> Option<(String, String, u64, String)> {
    let (worker, rest) = why.split_once(" READY ")?;
    let (target, rest) = rest.split_once(" at ")?;
    let (slug, pr) = pr_of(target, "")?;
    let sha = rest
        .split_whitespace()
        .next()?
        .trim_end_matches(';')
        .to_ascii_lowercase();
    ((7..=40).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit())).then_some((
        worker.to_string(),
        slug,
        pr,
        sha,
    ))
}

/// How many reviewer spawns the log already holds for this PR at this sha. One PR's review is
/// one attempt chain, however its implementer was handed off: they make the next attempt's name
/// unique, so a re-asked review at the same sha cannot reuse the first attempt's agent or task id.
fn prior_attempts(s: &State, _worker: &str, slug: &str, pr: u64, sha: &str) -> usize {
    let short = &sha[..sha.len().min(8)];
    let base = format!("rv{pr}-{short}");
    let number = |name: &str| {
        let short = name.rsplit('/').next().unwrap_or(name);
        let at = short.find(&base)?;
        match &short[at + base.len()..] {
            "" => Some(1),
            n => n
                .strip_prefix("-r")
                .and_then(|n| n.parse::<usize>().ok())
                .filter(|n| *n > 1),
        }
    };
    let mut prior = 0;
    for sp in s.spawns.values().filter(|sp| made(sp)) {
        let matches = made_parts(&sp.request.why).is_some_and(|(_w, sl, p, at)| {
            p == pr && sl.eq_ignore_ascii_case(slug) && crate::pr_lifecycle::same_sha(&at, sha)
        });
        if matches {
            prior = prior.max(number(&sp.request.name).unwrap_or(1));
        }
    }
    // Tasks do not prune when spawns do. A first attempt whose record is gone still occupies
    // its deterministic task id, so the task titles count as attempts too.
    let title = format!("review {slug}#{pr} at {short}");
    for (id, task) in &s.tasks {
        if task.title == title {
            prior = prior.max(number(id).unwrap_or(1));
        }
    }
    prior
}

/// The reviewer agent's short name for this attempt: the first is `<prefix>rv<pr>-<sha8>`,
/// a re-asked one at the same sha gets `-r2`, `-r3` and so on. `s` is the shared fold, so the
/// host that asks and `merge`'s pre-spawn refusal derive the same name.
pub(crate) fn reviewer_name(
    s: &State,
    prefix: &str,
    worker: &str,
    slug: &str,
    pr: u64,
    sha: &str,
) -> String {
    let base = format!("{}rv{pr}-{}", prefix, &sha[..sha.len().min(8)]);
    match prior_attempts(s, worker, slug, pr, sha) + 1 {
        1 => base,
        n => format!("{base}-r{n}"),
    }
}

/// The reviewer spawn at the root of `sp`'s handoff chain when it borrows its author's tree.
pub(crate) fn borrowed_root<'a>(
    s: &'a State,
    sp: &'a crate::state::Spawn,
) -> Option<&'a crate::state::Spawn> {
    let mut at = sp;
    loop {
        if made(at) && at.request.worktree.is_some() {
            return Some(at);
        }
        // Each step goes to an older spawn, so the walk ends.
        at = at
            .request
            .replaces
            .as_deref()
            .and_then(|r| s.replacement_target(r).map(|(_, sp)| sp))
            .filter(|p| p.since < at.since)?;
    }
}

/// Whether `sp` is a reviewer that works in its author's tree (#569), or a handoff of one
/// (`replaces`, followed back through the fold): that borrowed tree is the author's, never the
/// reviewer's to retire or to be counted against. A fresh reviewer owns its own tree (#616).
pub fn borrowed(s: &State, sp: &crate::state::Spawn) -> bool {
    borrowed_root(s, sp).is_some()
}

/// The deterministic task id `serve` gives the reviewer spawn.
pub fn task_of(sp: &crate::state::Spawn) -> String {
    format!(
        "task:{}/{}",
        task_project(&sp.request.repo),
        sp.request.name
    )
}

/// Whether this host process wrote the reviewer spawn and therefore owes its task writes. The
/// request's `host`/`session` name where the reviewer runs, not who wrote the spawn; the worker
/// named in its `why` carries the writer's session.
fn written_here(sp: &crate::state::Spawn, host: &str, session: &str) -> bool {
    sp.by == format!("host:{host}")
        && made_parts(&sp.request.why)
            .and_then(|(worker, ..)| agent_place(&worker).map(|place| place.1.to_string()))
            .is_some_and(|worker_session| worker_session == session)
}

/// This host's reviewers whose task is open and has no owner, as `TaskAssigned` to write: an
/// assignment that failed after its spawn and task were written (hub down, spool not empty) is
/// asked again each tick until the hub takes it.
pub fn unassigned(s: &State, host: &str, session: &str) -> Vec<(String, TaskAssigned)> {
    s.spawns
        .values()
        .filter(|sp| made(sp) && written_here(sp, host, session))
        .filter_map(|sp| {
            let task = task_of(sp);
            let t = s.tasks.get(&task)?;
            // A reviewer that came up and went down is not handed its task again.
            use crate::presence::Life;
            let down = matches!(
                s.life(&sp.request.agent, chrono::Utc::now()),
                Life::Down { .. } | Life::Gone { .. } | Life::Retired
            );
            (t.owner().is_none() && !t.state().is_terminal() && !down).then(|| {
                let a = TaskAssigned {
                    expect: None,
                    agent: sp.request.agent.clone(),
                    lead: sp.request.lead.clone(),
                };
                (task, a)
            })
        })
        .collect()
}

/// Why a fresh READY starts no reviewer: the host logs it once, and tells `tell` (the worker's
/// lead) when only the operator can unblock it (#487): with no spawn written, nothing else
/// would show it.
#[derive(Debug)]
pub struct Skip {
    pub why: String,
    pub tell: Option<String>,
    /// The `<owner/repo>`, `<pr>` a due review is for, when there is one: `serve` tells or logs
    /// nothing until GitHub calls that PR open (#610).
    pub pr: Option<(String, u64)>,
}

impl From<String> for Skip {
    fn from(why: String) -> Self {
        Skip {
            why,
            tell: None,
            pr: None,
        }
    }
}

/// What `due` asks for: the reviewer's task, and the spawn that starts it.
#[derive(Debug, Clone, PartialEq)]
pub struct Want {
    pub task: String,
    pub title: String,
    /// The pull request under review, checked still open before its reviewer is spawned: a
    /// durable READY of a PR closed outside `agent-fleet merge` must not resurrect one.
    pub repo: String,
    pub pr: u64,
    pub request: SpawnRequested,
}

/// The worker facts a durable READY carries even after the worker's own spawn record prunes.
struct WorkerFacts {
    id: String,
    host: String,
    session: String,
    repo: String,
    profile: String,
    lead: Option<String>,
    /// The worktree and branch the worker's spawn was answered with (#569): none when its spawn
    /// is unanswered, failed, in place or pruned, and then there is no tree to review in.
    tree: Option<(String, String)>,
}

/// `agent:<host>/<session>/<name>`'s host and session.
fn agent_place(agent: &str) -> Option<(&str, &str)> {
    let mut parts = agent.strip_prefix("agent:")?.split('/');
    let host = parts.next()?;
    let session = parts.next()?;
    (!host.is_empty() && !session.is_empty()).then_some((host, session))
}

/// A connected repository's fleet.toml and its `review_brief` template, read.
pub struct Repo {
    pub cfg: FleetConfig,
    pub brief: Option<String>,
}

/// What a word in a tell may be wrapped in.
const PUNCT: &[char] = &[',', '.', ';', ':', '(', ')', '[', ']', '`', '"', '\'', '*'];

/// The first `<owner>/<repo>#<n>` word in `ref`, then in `text`: any repository's, since a
/// worker may open its PR in another one (a submodule's, say).
pub(crate) fn pr_of(reference: &str, text: &str) -> Option<(String, u64)> {
    let part = |p: &str| {
        !p.is_empty()
            && p.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    [reference, text]
        .iter()
        .flat_map(|s| s.split_whitespace())
        .find_map(|w| {
            let (slug, n) = w.trim_matches(PUNCT).split_once('#')?;
            let (owner, repo) = slug.split_once('/')?;
            (part(owner) && part(repo)).then_some(())?;
            Some((slug.to_string(), n.parse().ok()?))
        })
}

/// The last word of `text` that is a full commit sha (40 hex digits), lowercased. A short sha
/// would give the same commit a second reviewer name; `merge` needs the full one anyway.
pub(crate) fn sha_of(text: &str) -> Option<String> {
    text.split_whitespace()
        .map(|w| w.trim_matches(PUNCT))
        .rfind(|w| w.len() == 40 && w.chars().all(|c| c.is_ascii_hexdigit()))
        .map(str::to_ascii_lowercase)
}

/// The reviewers to spawn now for agents spawned on `host` in `session` (one host process per
/// session, so only one of them asks): one per durable READY whose worker profile names a
/// `review` profile and whose lifecycle still owes the spawn. The lifecycle, not
/// `State.reports`, is the evidence: a later ordinary tell cannot erase it, and it does not
/// age out while the PR waits. `Err` says why a READY that should start one cannot. `repos`:
/// every repository connected on this host, by slug.
pub fn due(
    s: &State,
    host: &str,
    session: &str,
    repos: &BTreeMap<String, Repo>,
) -> Vec<Result<Want, Skip>> {
    use crate::pr_lifecycle::{PrLifecycle, ReviewState, same_sha};
    let mut out = Vec::new();
    for (key, lifecycle) in &s.prs {
        let PrLifecycle::Open(open) = lifecycle else {
            continue;
        };
        let ReviewState::Due {
            sha: due_sha,
            worker,
            ..
        } = &open.review
        else {
            continue;
        };
        let Some(ready) = open.ready.as_ref().filter(|r| same_sha(&r.sha, due_sha)) else {
            continue;
        };
        let Some((slug, pr)) = pr_of(key, "") else {
            continue;
        };
        let Some((worker_host, worker_session)) = agent_place(worker) else {
            continue;
        };
        if worker_host != host || worker_session != session {
            continue;
        };
        let sp = find_spawn(s, worker);
        let ready_lead = ready.lead.clone().or_else(|| {
            sp.and_then(|sp| sp.request.lead.clone())
                .or_else(|| sp.map(|sp| sp.by.clone()))
        });
        // This host owes the spawn and merge waits for it: a skip here tells the lead (#509).
        let owed = |why: String| {
            Err(Skip {
                why: format!("reviewer for {slug}#{pr} not started: {why}"),
                tell: Some(lead_of(s, worker, ready_lead.clone())),
                pr: Some((slug.clone(), pr)),
            })
        };
        // The tree is the spawn's, so its repository wins over the READY's copy, as in merge's
        // `reviewer_candidate`: both judge the same tree.
        let Some(worker_repo) = sp
            .map(|sp| sp.request.repo.clone())
            .or_else(|| ready.repo.clone())
        else {
            out.push(owed(format!("{worker}'s repository is unknown")));
            continue;
        };
        let Some(repo) = repos.get(&worker_repo) else {
            out.push(owed(format!("{worker_repo} is not connected on {host}")));
            continue;
        };
        let Some(profile) = ready
            .profile
            .clone()
            .or_else(|| sp.map(|sp| sp.request.profile.clone()))
        else {
            continue;
        };
        let Some(rv) = repo
            .cfg
            .profiles
            .get(&profile)
            .and_then(|p| p.review.as_ref())
        else {
            continue;
        };
        let facts = WorkerFacts {
            id: worker.clone(),
            host: worker_host.into(),
            session: worker_session.into(),
            repo: worker_repo,
            profile,
            lead: ready_lead,
            tree: sp.and_then(|sp| {
                let r = sp.result().filter(|r| r.ok && !sp.request.in_place)?;
                Some((r.worktree.clone()?, sp.request.branch.clone()))
            }),
        };
        out.push(
            want(s, &facts, repos, rv, (&slug, pr, &ready.sha)).map_err(|mut e| {
                e.pr = Some((slug.clone(), pr));
                e
            }),
        );
    }
    // A malformed READY cannot key a lifecycle, so reports are still scanned — only to say
    // what is wrong. They never prove a valid review is due; the lifecycle alone does that.
    for (id, report) in &s.reports {
        if !report.kind.eq_ignore_ascii_case("READY")
            || pr_of(&report.reference, &report.text).is_some() && sha_of(&report.text).is_some()
        {
            continue;
        }
        let Some(sp) =
            find_spawn(s, id).filter(|sp| sp.request.host == host && sp.request.session == session)
        else {
            continue;
        };
        let Some(repo) = repos.get(&sp.request.repo) else {
            continue;
        };
        if repo
            .cfg
            .profiles
            .get(&sp.request.profile)
            .and_then(|p| p.review.as_ref())
            .is_none()
        {
            continue;
        }
        out.push(Err(Skip::from(format!(
            "{id} READY names no <owner>/<repo>#<pr> and sha: {} {}",
            report.reference, report.text
        ))));
    }
    out.retain(|w| match w {
        Ok(w) => {
            !s.tasks.contains_key(&w.task)
                && !s.agents.contains_key(&w.request.agent)
                && !s
                    .spawns
                    .values()
                    .any(|x| x.request.agent == w.request.agent)
        }
        Err(_) => true,
    });
    out
}

/// Where a reviewer goes, and whether it borrows the author's worktree.
pub(crate) struct Placement {
    pub host: String,
    /// True when the reviewer gets a fresh worktree of its own; false when it borrows the author's.
    pub fresh: bool,
}

/// The host and tree a reviewer of `prof` gets. The reviewer borrows the author's tree on the
/// author's host (#569) only when that tree can hold the PR: same repository, or a different
/// repository whose initialized submodule checkout inside it the caller proved (#617), and no
/// host pin. A pin elsewhere, or a PR of another repository without such a checkout, instead
/// gives the reviewer its own fresh worktree on the pinned or author's host (#616). Claude Code
/// asks "Is this a project you trust?" in a checkout it was never told to trust, and the fleet
/// never answers (#487): a claude reviewer goes only where the target host's last `host.health`
/// does not list `repo` in `claude_untrusted`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn reviewer_place(
    s: &State,
    (kind, pin): (&str, Option<&str>),
    worker_host: &str,
    worker_repo: &str,
    pr_repo: &str,
    checkout_repo: &str,
    borrowable_tree: bool,
    worker: &str,
) -> Result<Placement, String> {
    let pinned = pin.filter(|p| *p != worker_host);
    let host = pinned.unwrap_or(worker_host).to_string();
    let fresh =
        pinned.is_some() || (!pr_repo.eq_ignore_ascii_case(worker_repo) && !borrowable_tree);
    if !fresh && !borrowable_tree {
        return Err(format!("{worker} has no worktree of its own to review in"));
    }
    // A pinned spawn runs nowhere but its pin. Before writing it, the pin must be known here
    // and must connect the checkout the request will name; otherwise that host can only fail it.
    if pinned.is_some() {
        let Some(report) = s.hosts.get(&host) else {
            return Err(format!(
                "the review profile is pinned to {host}, and {host} has not reported its repositories"
            ));
        };
        if !report.repos.iter().any(|r| r == checkout_repo) {
            return Err(format!(
                "the review profile is pinned to {host}, and {host} does not connect {checkout_repo}"
            ));
        }
    }
    // Slugs compare exactly: the target host finds its checkout by the request's spelling.
    let asks = kind == "claude"
        && s.hosts
            .get(&host)
            .and_then(|x| x.claude_untrusted.as_ref())
            .is_some_and(|u| u.iter().any(|r| r == checkout_repo));
    if asks {
        return Err(format!(
            "Claude Code would ask to trust {checkout_repo} on {host}, and the fleet never answers: the operator trusts it once there (start claude in a worktree of it and accept 'Yes, I trust this folder and its repository')"
        ));
    }
    Ok(Placement { host, fresh })
}

/// The checkout inside `tree` of the submodule whose repository is `slug`, when `tree` is a
/// checkout of `parent`. Only an initialized gitlink checkout whose top level is that path and
/// whose HEAD is `sha` counts: a nested repository the parent's index does not register as this
/// submodule's gitlink would otherwise pass as the checkout, and a checkout at another commit
/// would only block the review. Paths escaping the worker's tree are never borrowed; the
/// canonical path is the one borrowed.
pub(crate) fn submodule_checkout(
    tree: &str,
    parent: &str,
    slug: &str,
    sha: &str,
) -> Option<String> {
    let out = std::process::Command::new("git")
        .args([
            "-C",
            tree,
            "config",
            "--file",
            ".gitmodules",
            "--get-regexp",
            r"submodule\..*\.(path|url)",
        ])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let mut paths = BTreeMap::new();
    let mut urls = BTreeMap::new();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let Some((key, value)) = line.split_once(' ') else {
            continue;
        };
        let Some(name) = key.strip_prefix("submodule.") else {
            continue;
        };
        if let Some(name) = name.strip_suffix(".path") {
            paths.insert(name.to_string(), value.to_string());
        } else if let Some(name) = name.strip_suffix(".url") {
            urls.insert(name.to_string(), value.to_string());
        }
    }
    let root = Path::new(tree);
    let real_root = std::fs::canonicalize(root).ok()?;
    for (name, rel) in paths {
        let Some(url) = urls.get(&name) else {
            continue;
        };
        if !crate::merge::github_slug(url, parent).is_some_and(|s| s.eq_ignore_ascii_case(slug)) {
            continue;
        }
        // `git submodule init` copies this key into the tree's config. A directory at the path
        // without it was never initialized as this submodule, however it got there.
        let initialized = std::process::Command::new("git")
            .args([
                "-C",
                tree,
                "config",
                "--local",
                "--get",
                &format!("submodule.{name}.url"),
            ])
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output()
            .is_ok_and(|out| out.status.success());
        if !initialized {
            continue;
        }
        let rel_path = Path::new(&rel);
        if rel_path.is_absolute()
            || rel_path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            continue;
        }
        let candidate = root.join(rel_path);
        let Ok(real) = std::fs::canonicalize(&candidate) else {
            continue;
        };
        if real == real_root || !real.starts_with(&real_root) {
            continue;
        }
        // The parent's index must register the path as a gitlink too: `.gitmodules` and a
        // nested repository alone can be written around any submodule, so they prove nothing.
        let gitlink = std::process::Command::new("git")
            .args([
                "-C",
                tree,
                "ls-files",
                "-s",
                "-z",
                "--",
                &format!(":(top,literal){rel}"),
            ])
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output()
            .is_ok_and(|out| {
                out.status.success()
                    && String::from_utf8_lossy(&out.stdout)
                        .split_terminator('\0')
                        .any(|l| {
                            l.starts_with("160000 ")
                                && l.split_once('\t').is_some_and(|(_, path)| path == rel)
                        })
            });
        if !gitlink {
            continue;
        }
        let real_at = real.to_string_lossy().into_owned();
        let top = std::process::Command::new("git")
            .args(["-C", &real_at, "rev-parse", "--show-toplevel"])
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output();
        if top.is_ok_and(|top| {
            top.status.success()
                && std::fs::canonicalize(String::from_utf8_lossy(&top.stdout).trim())
                    .is_ok_and(|top| top == real)
        }) {
            let head = std::process::Command::new("git")
                .args(["-C", &real_at, "rev-parse", "HEAD"])
                .env("GIT_OPTIONAL_LOCKS", "0")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .env_remove("GIT_INDEX_FILE")
                .output();
            if head.is_ok_and(|head| {
                head.status.success()
                    && String::from_utf8_lossy(&head.stdout)
                        .trim()
                        .eq_ignore_ascii_case(sha)
            }) {
                return Some(real.to_string_lossy().into_owned());
            }
        }
    }
    None
}

/// The worktree paragraph of a reviewer's brief.
fn tree_brief(fresh: bool, worker: &str, remote: &str, pr: u64, sha: &str, branch: &str) -> String {
    if fresh {
        format!(
            "You work in your own fresh worktree, not {worker}'s.\n\nBefore reviewing, run `git fetch {remote} pull/{pr}/head && git checkout --detach {sha}`. Before closing your task, restore the worktree with `git checkout {branch} && git submodule update --init --recursive`; `git status --short` must print nothing. If instructions below describe the author's tree or forbid every checkout, they were written for a borrowed tree; this paragraph wins for those two commands."
        )
    } else {
        format!(
            "You work in {worker}'s own worktree (or the submodule checkout inside it when the PR is in a submodule's repository), which is theirs: they may still be working in it.

Never check out, switch, commit, stash, reset or edit anything in this tree; leave `git status` as you found it."
        )
    }
}

/// Who hears about `worker`'s review: its current lead, else the READY's, else the coordinator.
fn lead_of(s: &State, worker: &str, ready_lead: Option<String>) -> String {
    s.roles
        .get(worker)
        .and_then(|r| r.lead.clone())
        .or(ready_lead)
        .unwrap_or_else(|| crate::event::COORDINATOR.into())
}

fn want(
    s: &State,
    w: &WorkerFacts,
    repos: &BTreeMap<String, Repo>,
    rv: &str,
    (slug, pr, sha): (&str, u64, &str),
) -> Result<Want, Skip> {
    let worker = w.id.as_str();
    let repo = &repos[&w.repo];
    // A different-repository PR can still borrow the worker's tree when the PR repository is an
    // initialized submodule checkout inside it (#617). A host pin elsewhere cannot use that tree,
    // so only an unpinned review looks for one.
    let unpinned = repo
        .cfg
        .profiles
        .get(rv)
        .is_some_and(|p| p.host.as_deref().filter(|p| *p != w.host).is_none());
    let borrowed = if unpinned
        && !slug.eq_ignore_ascii_case(&w.repo)
        && let Some((tree, _)) = &w.tree
    {
        submodule_checkout(tree, &w.repo, slug, sha)
    } else {
        None
    };
    // A fresh reviewer's worktree is in the PR's repository when this host has it with the
    // review profile (the spawn reads the profile, and `auto_retire` its `[idle]`, from there),
    // else in the worker's, fetching the PR from its repository. Slugs compare as GitHub's do.
    // A borrowed submodule checkout needs no fresh tree: the worker repository's config spawns it.
    let at = if borrowed.is_some() {
        None
    } else {
        repos
            .iter()
            .find(|(k, r)| k.eq_ignore_ascii_case(slug) && r.cfg.profiles.contains_key(rv))
    };
    let (mut spawn_repo, mut cfg) = match at {
        Some((k, r)) => (k.clone(), &r.cfg),
        None => (w.repo.clone(), &repo.cfg),
    };
    let mut prof = cfg.profiles[rv].clone();
    // The preference above is for the writing host's checkout. A pinned reviewer runs on its
    // pin instead; when that host connects the worker's repository but not the PR's, the fresh
    // worktree belongs in the repository it can actually open and fetches the pull ref there.
    if let Some(pin) = prof.host.as_deref().filter(|p| *p != w.host)
        && spawn_repo != w.repo
        && let Some(report) = s.hosts.get(pin)
        && !report.repos.iter().any(|r| r == &spawn_repo)
        && report.repos.iter().any(|r| r == &w.repo)
    {
        spawn_repo = w.repo.clone();
        cfg = &repo.cfg;
        prof = cfg.profiles[rv].clone();
    }
    let sha8 = &sha[..sha.len().min(8)];
    let name = reviewer_name(s, &prof.prefix, worker, slug, pr, sha);
    if let Some(why) = name_problem(&name) {
        return Err(format!("reviewer for {slug}#{pr}: {why}").into());
    }
    let lead = lead_of(s, worker, w.lead.clone());
    let skip = |why: String| Skip {
        why: format!("reviewer for {slug}#{pr} at {sha8} not started: {why}"),
        tell: Some(lead.clone()),
        pr: None,
    };
    let borrowable_tree = if slug.eq_ignore_ascii_case(&w.repo) {
        w.tree.is_some()
    } else {
        borrowed.is_some()
    };
    let opened_repo = if borrowed.is_some() {
        slug
    } else {
        spawn_repo.as_str()
    };
    let place = reviewer_place(
        s,
        (&prof.kind, prof.host.as_deref()),
        &w.host,
        &w.repo,
        slug,
        opened_repo,
        borrowable_tree,
        worker,
    )
    .map_err(skip)?;
    let (tree, branch) = if place.fresh {
        (None, name.clone())
    } else {
        let (tree, branch) = w
            .tree
            .clone()
            .ok_or_else(|| skip(format!("{worker} has no worktree of its own to review in")))?;
        (Some(borrowed.unwrap_or(tree)), branch)
    };
    let host = place.host;
    let remote = if !place.fresh || slug.eq_ignore_ascii_case(&spawn_repo) {
        "origin".to_string()
    } else {
        format!("https://github.com/{slug}.git")
    };
    let tree_brief = tree_brief(place.fresh, worker, &remote, pr, sha, &branch);
    let agent = format!("agent:{host}/{}/{name}", w.session);
    let task = format!("task:{}/{name}", task_project(&spawn_repo));
    let mut vals = repo.cfg.vars.clone();
    for (k, v) in [
        ("NAME", name.as_str()),
        ("SLUG", slug),
        ("REMOTE", &remote),
        ("PR", &pr.to_string()),
        ("SHA", sha),
        ("SHA8", sha8),
        ("WORKER", worker),
        ("LEAD", &lead),
        ("TASK", &task),
        ("TREE", tree_brief.as_str()),
    ] {
        vals.insert(k.into(), v.into());
    }
    let template = repo.brief.as_deref().unwrap_or(GENERIC);
    let brief = render(template, &vals)
        .map_err(|e| Skip::from(format!("reviewer brief for {slug}#{pr}: {e:#}")))?;
    // A custom brief written before @@TREE@@ existed still describes the borrowed-tree case; in a
    // fresh tree it must first learn how to reach the PR's commit.
    let brief = if place.fresh && !template.contains("@@TREE@@") {
        format!(
            "{tree_brief}

{brief}"
        )
    } else {
        brief
    };
    // The evidence command is protocol, not house style: even a repository's custom
    // review_brief must write it before closing the task.
    let brief = format!(
        "{brief}

After posting the review comment and before closing the task, record its evidence: `agent-fleet review-posted {slug}#{pr} {sha} <findings>` — the same findings count the comment's REVIEW line carries. If it refuses, fix that before `task done`.
"
    );
    Ok(Want {
        title: format!("review {slug}#{pr} at {sha8}"),
        task,
        repo: slug.to_string(),
        pr,
        request: SpawnRequested {
            branch,
            name,
            agent,
            host,
            session: w.session.clone(),
            repo: spawn_repo,
            issue: None,
            profile: rv.into(),
            brief,
            level: Some(Level::Implementer),
            lead: Some(lead),
            worktree: tree,
            in_place: false,
            replaces: None,
            handoff: None,
            expect: None,
            why: format!(
                "{worker} READY {slug}#{pr} at {sha}; profile {}{MADE}{rv:?}",
                w.profile
            ),
        },
    })
}

/// A connected checkout's fleet.toml and review brief as on its base branch (`origin/HEAD`,
/// else `origin/main`, as of the host's last fetch): the operator's checkout is often behind
/// it, and `merge` reads its gate from there too. When the base branch has none, the working
/// tree's (or the machine's); the note says so when the checkout has a fleet.toml of its own.
/// The spawn reads the reviewer profile from the working tree, so a base-branch `review` whose
/// profile the working tree lacks is dropped, and the note says so.
fn load(dir: &Path, machine: Option<&Path>) -> Result<(Repo, Option<String>)> {
    let git = |args: &[&str]| crate::worktree::git(dir, args);
    let base =
        git(&["rev-parse", "--abbrev-ref", "origin/HEAD"]).unwrap_or_else(|| "origin/main".into());
    let show = |f: &str| git(&["show", &format!("{base}:.agent-fleet/{f}")]);
    // `cfg_dir`: where the brief is read when the base branch has no fleet.toml.
    let (mut cfg, cfg_dir, mut note) = match show("fleet.toml") {
        Some(src) => (
            FleetConfig::parse(&src).with_context(|| format!("{base}:.agent-fleet/fleet.toml"))?,
            None,
            None,
        ),
        None => {
            let (cfg, cfg_dir) = load_in(dir, machine)?;
            let note = dir.join(".agent-fleet/fleet.toml").exists().then(|| {
                format!(
                    "{base}:.agent-fleet/fleet.toml unreadable in {}, using the working tree's",
                    dir.display()
                )
            });
            (cfg, Some(cfg_dir), note)
        }
    };
    if cfg_dir.is_none() {
        let here = load_in(dir, machine).map(|(c, _)| c).ok();
        for (name, p) in cfg.profiles.iter_mut() {
            let Some(rv) = p.review.clone() else {
                continue;
            };
            if here.as_ref().is_some_and(|h| h.profiles.contains_key(&rv)) {
                continue;
            }
            p.review = None;
            note = Some(format!(
                "review profile {rv:?} of {name:?} is on {base} but not in the working tree of {}: no reviewer until it is pulled",
                dir.display()
            ));
        }
    }
    let brief = match (&cfg.review_brief, &cfg_dir) {
        _ if cfg.profiles.values().all(|p| p.review.is_none()) => None,
        (None, _) => None,
        (Some(f), None) => {
            Some(show(f).ok_or_else(|| anyhow!("review_brief: git show {base}:.agent-fleet/{f}"))?)
        }
        (Some(f), Some(d)) => Some(
            std::fs::read_to_string(d.join(f))
                .with_context(|| format!("read review_brief {f:?}"))?,
        ),
    };
    Ok((Repo { cfg, brief }, note))
}

/// A reviewer task whose spawn and lifecycle exist but whose task write did not land. The
/// spawn itself must not be retried — it may already be starting — so only the deterministic
/// task and its assignment are written again.
fn missing_tasks(
    s: &State,
    host: &str,
    session: &str,
) -> Vec<(String, String, TaskAssigned, String)> {
    use crate::pr_lifecycle::{PrLifecycle, ReviewState};
    let mut out = Vec::new();
    for (key, lifecycle) in &s.prs {
        let PrLifecycle::Open(open) = lifecycle else {
            continue;
        };
        let (sha, task, reviewer) = match &open.review {
            ReviewState::Requested {
                sha,
                task,
                reviewer,
                ..
            }
            | ReviewState::Running {
                sha,
                task,
                reviewer,
                ..
            } => (sha, task, reviewer),
            _ => continue,
        };
        if s.tasks.contains_key(task) {
            continue;
        }
        let Some(spawn) = s
            .spawns
            .values()
            .find(|sp| made(sp) && task_of(sp) == *task && written_here(sp, host, session))
        else {
            continue;
        };
        let Some((slug, pr)) = pr_of(key, "") else {
            continue;
        };
        let title = format!("review {slug}#{pr} at {}", &sha[..sha.len().min(8)]);
        let assigned = TaskAssigned {
            expect: None,
            agent: reviewer.clone(),
            lead: spawn.request.lead.clone(),
        };
        out.push((
            task.clone(),
            title,
            assigned,
            task_project(&spawn.request.repo).to_string(),
        ));
    }
    out
}

/// Whether GitHub still has `<owner/repo>#<pr>` open. `AGENT_FLEET_GH` names the binary, as in
/// the rest of the fleet; an unreadable PR is no proof either way and is retried next tick.
async fn pr_open(repo: &str, pr: u64) -> Result<bool> {
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    pr_open_with(&gh, repo, pr).await
}

async fn pr_open_with(gh: &str, repo: &str, pr: u64) -> Result<bool> {
    let n = pr.to_string();
    let out = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::process::Command::new(gh)
            .args(["pr", "view", &n, "-R", repo, "--json", "state"])
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .with_context(|| format!("gh pr view {n} -R {repo}: timed out"))?
    .with_context(|| format!("run gh pr view {n} -R {repo}"))?;
    if !out.status.success() {
        anyhow::bail!(
            "gh pr view {n} -R {repo}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let v: serde_json::Value =
        serde_json::from_slice(&out.stdout).context("gh pr view: bad JSON")?;
    Ok(v["state"].as_str() == Some("OPEN"))
}

/// The host's tick: reads each connected repository's fleet.toml, then writes each due
/// reviewer's spawn, then its task and the task's assignment. A spawn the hub did not take is
/// asked again next tick; one it took is in the replica, so `due` skips it. `warned` keeps each
/// problem to one log line.
/// Whether GitHub calls `<repo>#<pr>` open now, through `check`; one answer is kept (open
/// 1 min, not open 1 h) in `open_checks`. Not open or not known: false, logged once (#610).
// ponytail: one gh call an hour per stale lifecycle PR per host; end such lifecycles if it adds up.
async fn still_open<F, Fut>(
    (repo, pr): &(String, u64),
    open_checks: &mut BTreeMap<(String, u64), (bool, DateTime<Utc>)>,
    warned: &mut HashSet<String>,
    now: DateTime<Utc>,
    check: F,
) -> bool
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let key = (repo.clone(), *pr);
    let cached = open_checks.get(&key).and_then(|(open, at)| {
        let keep = if *open {
            Duration::minutes(1)
        } else {
            Duration::hours(1)
        };
        (now - *at < keep).then_some(*open)
    });
    let open = match cached {
        Some(open) => open,
        None => match check().await {
            Ok(open) => {
                open_checks.insert(key, (open, now));
                open
            }
            Err(e) => {
                warn_once(
                    warned,
                    format!("{repo}#{pr} could not be checked open ({e:#}): no reviewer this tick"),
                );
                return false;
            }
        },
    };
    if !open {
        warn_once(
            warned,
            format!("{repo}#{pr} is no longer open: no reviewer is owed for its durable READY"),
        );
    }
    open
}

/// Logs `msg` once per host process; true the first time.
fn warn_once(warned: &mut HashSet<String>, msg: String) -> bool {
    let new = warned.insert(msg.clone());
    if new {
        eprintln!("agent-fleet host: review: {msg}");
    }
    new
}

pub async fn serve(
    host: &Host,
    state: &State,
    warned: &mut HashSet<String>,
    open_checks: &mut BTreeMap<(String, u64), (bool, DateTime<Utc>)>,
) {
    let checkouts = match host.cfg.checkouts_now() {
        Ok(c) => c,
        Err(e) => {
            warn_once(warned, format!("connected repositories unreadable: {e:#}"));
            return;
        }
    };
    let mut repos = BTreeMap::new();
    for (slug, dir) in checkouts {
        match load(&dir, host.cfg.config_dir.as_deref()) {
            Ok((repo, note)) => {
                if let Some(n) = note {
                    warn_once(warned, format!("{slug}: {n}"));
                }
                repos.insert(slug, repo);
            }
            Err(e) => {
                warn_once(warned, format!("{slug}: fleet.toml: {e:#}"));
            }
        }
    }
    let now = Utc::now();
    for w in due(state, &host.cfg.host, &host.cfg.session, &repos) {
        // A skip already said once says nothing new: no GitHub call for it.
        if let Err(e) = &w
            && warned.contains(&e.why)
        {
            continue;
        }
        // A READY on a merged or closed PR owes nothing: no spawn, no tell (#610).
        let key = match &w {
            Ok(w) => Some((w.repo.clone(), w.pr)),
            Err(e) => e.pr.clone(),
        };
        if let Some(key) = key
            && !still_open(&key, open_checks, warned, now, || pr_open(&key.0, key.1)).await
        {
            continue;
        }
        let mut w = match w {
            Ok(w) => w,
            Err(e) => {
                // Told once, like the log line: no spawn is written, so nothing else shows it.
                if warn_once(warned, e.why.clone())
                    && let Some(lead) = e.tell
                {
                    let why = e.why.clone();
                    let m = Known::MsgSent(crate::event::MsgSent {
                        to: lead,
                        kind: "BLOCKED".into(),
                        reference: "review".into(),
                        text: e.why,
                        closes: Vec::new(),
                        group: None,
                    });
                    if !host.publish(host.presence(m)).await {
                        eprintln!(
                            "agent-fleet host: review: the lead was not told; asked again next tick"
                        );
                        warned.remove(&why);
                    }
                }
                continue;
            }
        };
        crate::spawn::canonicalize_worktree_at_writer(&mut w.request, &host.cfg.host);
        let project = task_project(&w.request.repo).to_string();
        let ev = |body| crate::event::Envelope::new(host.actor(), project.clone(), body);
        let (agent, lead, why) = (
            w.request.agent.clone(),
            w.request.lead.clone(),
            w.request.why.clone(),
        );
        if !host
            .publish(ev(Known::SpawnRequested(Box::new(w.request))))
            .await
        {
            continue;
        }
        eprintln!("agent-fleet host: review: {why}");
        let task_ok = host
            .publish(
                ev(Known::TaskCreated(TaskCreated {
                    title: w.title.clone(),
                    url: None,
                }))
                .task(&w.task),
            )
            .await
            && host
                .publish(
                    ev(Known::TaskAssigned(TaskAssigned {
                        expect: None,
                        agent: agent.clone(),
                        lead,
                    }))
                    .task(&w.task),
                )
                .await;
        if !task_ok {
            eprintln!(
                "agent-fleet host: review: {agent}: task {} not written; asked again next tick",
                w.task
            );
        }
    }
    for (task, title, assigned, project) in missing_tasks(state, &host.cfg.host, &host.cfg.session)
    {
        let ev = |body| crate::event::Envelope::new(host.actor(), project.clone(), body);
        let ok = host
            .publish(ev(Known::TaskCreated(TaskCreated { title, url: None })).task(&task))
            .await
            && host
                .publish(ev(Known::TaskAssigned(assigned)).task(&task))
                .await;
        if ok {
            eprintln!("agent-fleet host: review: {task} written on retry");
        } else {
            eprintln!("agent-fleet host: review: {task} still not written; asked again next tick");
        }
    }
    for (task, a) in unassigned(state, &host.cfg.host, &host.cfg.session) {
        let project = task
            .trim_start_matches("task:")
            .split('/')
            .next()
            .unwrap_or_default();
        let agent = a.agent.clone();
        let e = crate::event::Envelope::new(host.actor(), project, Known::TaskAssigned(a));
        if host.publish(e.task(&task)).await {
            eprintln!("agent-fleet host: review: {task} assigned to {agent} on retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{Actor, ActorKind, AgentState, AgentUp, Envelope, MsgSent};

    const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

    #[tokio::test]
    async fn a_durable_readys_pr_is_spawned_for_only_while_github_says_it_is_open() {
        let dir = tempfile::tempdir().unwrap();
        for (state, open) in [("OPEN", true), ("MERGED", false), ("CLOSED", false)] {
            let gh = dir.path().join(format!("gh-{state}"));
            std::fs::write(
                &gh,
                format!("#!/bin/sh\nprintf '{{\"state\":\"{state}\"}}\\n'\n"),
            )
            .unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            assert_eq!(
                pr_open_with(gh.to_str().unwrap(), "o/r", 7).await.unwrap(),
                open,
                "{state}"
            );
        }
    }
    const TOML: &str = "session = \"s\"\nbrief = \"b.md\"\n[profiles.devin]\nkind = \"devin\"\nprefix = \"dv-\"\nreview = \"sonnet\"\n[profiles.sonnet]\nkind = \"claude\"\nprefix = \"s-\"\n[[rules]]\nprofile = \"devin\"\n";

    fn repos(toml: &str, brief: Option<&str>) -> BTreeMap<String, Repo> {
        BTreeMap::from([(
            "o/r".to_string(),
            Repo {
                cfg: FleetConfig::parse(toml).unwrap(),
                brief: brief.map(Into::into),
            },
        )])
    }

    /// A parent checkout with `src/platform` initialized as an `o/sub` gitlink submodule, and
    /// the submodule HEAD's sha.
    fn submodule_tree() -> (
        tempfile::TempDir,
        std::path::PathBuf,
        std::path::PathBuf,
        String,
    ) {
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

    fn apply(s: &mut State, kind: ActorKind, id: &str, body: Known) {
        let e = Envelope::new(
            Actor {
                kind,
                id: id.into(),
            },
            "r",
            body,
        );
        s.apply(&e.into_event());
    }

    /// `dv-7`, a devin worker on host h whose lead is `lead`, up.
    fn worker(profile: &str) -> State {
        let mut s = State::default();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "dv-7", "agent": "agent:h/s/dv-7", "host": "h", "session": "s",
            "repo": "o/r", "issue": 7, "branch": "dv-7", "profile": profile, "brief": "",
            "lead": "agent:h/s/lead", "why": "t"
        }))
        .unwrap();
        apply(
            &mut s,
            ActorKind::Agent,
            "agent:h/s/lead",
            Known::SpawnRequested(Box::new(req)),
        );
        for sp in s.spawns.values_mut() {
            sp.set_result_for_test(Some(crate::event::SpawnResult {
                agent: "agent:h/s/dv-7".into(),
                ok: true,
                pane: None,
                worktree: Some("/w/dv-7".into()),
                error: None,
            }));
        }
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/dv-7".into(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: AgentState::Working,
            }),
        );
        s
    }

    fn tell(s: &mut State, kind: &str, reference: &str, text: &str) {
        apply(
            s,
            ActorKind::Agent,
            "agent:h/s/dv-7",
            Known::MsgSent(MsgSent {
                to: "agent:h/s/lead".into(),
                kind: kind.into(),
                reference: reference.into(),
                text: text.into(),
                closes: Vec::new(),
                group: None,
            }),
        );
    }

    fn oks(s: &State, r: &BTreeMap<String, Repo>) -> Vec<Want> {
        due(s, "h", "s", r)
            .into_iter()
            .map(|w| w.unwrap())
            .collect()
    }

    #[test]
    fn a_ready_from_a_profile_with_review_asks_one_reviewer_for_that_pr_and_sha() {
        let mut s = worker("devin");
        let r = repos(TOML, None);
        tell(&mut s, "READY", "o/r#12", &format!("gates green at {SHA}"));
        let got = oks(&s, &r);
        assert_eq!(got.len(), 1, "{got:?}");
        let w = &got[0];
        assert_eq!(w.request.name, "s-rv12-01234567");
        assert_eq!(w.request.agent, "agent:h/s/s-rv12-01234567");
        assert_eq!(w.request.profile, "sonnet");
        assert_eq!(w.request.lead.as_deref(), Some("agent:h/s/lead"));
        assert_eq!(w.request.issue, None, "never the worker's issue task");
        assert_eq!(w.task, "task:r/s-rv12-01234567");
        assert_eq!(w.title, "review o/r#12 at 01234567");
        assert!(w.request.brief.contains(SHA), "{}", w.request.brief);
        assert!(
            w.request.why.contains(SHA),
            "the lifecycle evidence must name the full sha, not only the collision-prone name prefix: {}",
            w.request.why
        );
    }

    /// #569: no new worktree for review. The reviewer opens in the tree its author's spawn
    /// was answered with, on the author's host, on the author's branch.
    #[test]
    fn the_reviewer_works_in_the_author_s_tree_on_the_author_s_host() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let w = oks(&s, &repos(TOML, None)).remove(0);
        assert_eq!(w.request.worktree.as_deref(), Some("/w/dv-7"));
        assert_eq!(w.request.host, "h");
        assert_eq!(w.request.repo, "o/r");
        assert_eq!(w.request.branch, "dv-7", "the author's branch, no new one");
        assert!(!w.request.in_place);
        assert!(
            w.request.brief.contains("agent:h/s/dv-7's own worktree"),
            "names whose tree: {}",
            w.request.brief
        );
    }

    /// #610: a skip of a due review names its PR, so `serve` asks GitHub whether it is still
    /// open before it tells the lead: a READY on a merged or closed PR owes nothing.
    #[test]
    fn a_skip_of_a_due_review_names_its_pr() {
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.set_result_for_test(None);
        }
        tell(&mut s, "READY", "o/r#12", SHA);
        let e = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap_err();
        assert_eq!(e.pr, Some(("o/r".to_string(), 12)), "{e:?}");
    }

    /// #610: the open check gates every due result. Not open, or not known: nothing is told
    /// and nothing spawns. One answer is cached (open 1 min, not open 1 h), so a stale PR costs
    /// one GitHub call an hour.
    #[tokio::test]
    async fn only_a_pr_github_calls_open_passes_the_open_check() {
        let now = Utc::now();
        let key = ("o/r".to_string(), 12);
        let mut checks = BTreeMap::new();
        let mut warned = HashSet::new();
        let calls = std::cell::Cell::new(0);
        let ask = |answer: Result<bool>| {
            calls.set(calls.get() + 1);
            async move { answer }
        };
        assert!(
            !still_open(&key, &mut checks, &mut warned, now, || ask(Ok(false))).await,
            "merged or closed"
        );
        assert!(
            !still_open(&key, &mut checks, &mut warned, now, || ask(Ok(true))).await,
            "the closed answer is kept for the hour"
        );
        assert_eq!(calls.get(), 1);
        let later = now + Duration::hours(2);
        assert!(still_open(&key, &mut checks, &mut warned, later, || ask(Ok(true))).await);
        let other = ("o/r".to_string(), 13);
        assert!(
            !still_open(&other, &mut checks, &mut warned, now, || ask(Err(
                anyhow::anyhow!("gh down")
            )))
            .await,
            "an unknown answer tells nobody this tick"
        );
        assert!(!checks.contains_key(&other), "a failed check is not cached");
    }

    /// #569: no recorded tree to borrow (unanswered, failed, or in place in the host's own
    /// checkout): no reviewer, and the lead hears why, since no spawn shows it.
    #[test]
    fn an_author_without_a_tree_of_its_own_gets_no_reviewer_and_its_lead_hears_why() {
        let ready = |s: &mut State| tell(s, "READY", "o/r#12", SHA);
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.set_result_for_test(None);
        }
        ready(&mut s);
        let e = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap_err();
        assert!(e.why.contains("no worktree of its own"), "{e:?}");
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.request.in_place = true;
        }
        ready(&mut s);
        assert!(due(&s, "h", "s", &repos(TOML, None)).remove(0).is_err());
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.result_mut_for_test().unwrap().ok = false;
        }
        ready(&mut s);
        assert!(due(&s, "h", "s", &repos(TOML, None)).remove(0).is_err());
    }

    /// `host` reports serving `repos`, Claude Code asking to trust `untrusted` of them.
    fn health(s: &mut State, host: &str, repos: &[&str], untrusted: &[&str]) {
        let d = serde_json::from_value(serde_json::json!({
            "host": host, "disk_free": 1, "disk_total": 1, "agents": 0,
            "repos": repos, "claude_untrusted": untrusted,
        }))
        .unwrap();
        let actor = format!("host:{host}");
        apply(s, ActorKind::Host, &actor, Known::HostHealth(Box::new(d)));
    }

    /// #487, #569: the tree is on the author's host, so the reviewer goes nowhere else. A claude
    /// reviewer where Claude Code would ask to trust the checkout, or a profile pinned to another
    /// host, starts none and the lead hears why.
    #[test]
    fn the_reviewer_goes_only_to_the_author_s_host_and_only_where_claude_trusts_it() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        health(&mut s, "h", &["o/r"], &["o/r"]);
        health(&mut s, "h2", &["o/r"], &[]);
        let got = |s: &State, toml: &str| due(s, "h", "s", &repos(toml, None));
        let e = got(&s, TOML).remove(0).unwrap_err();
        assert!(e.why.contains("trust o/r on h"), "{e:?}");
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));
        // Another program never sees the dialog.
        let codex = TOML.replace("kind = \"claude\"", "kind = \"codex\"");
        assert_eq!(got(&s, &codex).remove(0).unwrap().request.host, "h");
        health(&mut s, "h", &["o/r"], &[]);
        assert_eq!(got(&s, TOML).remove(0).unwrap().request.host, "h");
        // Pinned to another host: the reviewer gets its own fresh tree there (#616).
        let pinned = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"h2\"");
        let w = got(&s, &pinned).remove(0).unwrap();
        assert_eq!(w.request.host, "h2");
        assert_eq!(w.request.agent, "agent:h2/s/s-rv12-01234567");
        assert_eq!(w.request.worktree, None, "a fresh tree, not the author's");
        assert_eq!(w.request.branch, w.request.name, "its own branch");
        assert!(
            w.request
                .brief
                .contains("git fetch origin pull/12/head && git checkout --detach"),
            "{}",
            w.request.brief
        );
        // Pinned to the author's host: fine, and still borrowed. That needs no health
        // record: this process itself is the proof the checkout is connected here.
        let here = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"h\"");
        assert_eq!(got(&s, &here).remove(0).unwrap().request.host, "h");
        s.hosts.remove("h");
        assert_eq!(got(&s, &here).remove(0).unwrap().request.host, "h");
    }

    /// A pinned host must be known to connect the checkout the spawn will ask it for; otherwise
    /// the request can only fail there, so the lead hears why instead (#616).
    #[test]
    fn a_pinned_reviewer_needs_a_host_that_connects_the_checkout() {
        let pinned = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"h2\"");
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        health(&mut s, "h2", &[], &[]);
        let e = due(&s, "h", "s", &repos(&pinned, None))
            .remove(0)
            .unwrap_err();
        assert!(e.why.contains("h2 does not connect o/r"), "{e:?}");
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));

        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let e = due(&s, "h", "s", &repos(&pinned, None))
            .remove(0)
            .unwrap_err();
        assert!(e.why.contains("h2 has not reported"), "{e:?}");
    }

    /// A READY naming another repository's PR (a submodule's, say) cannot borrow the author's
    /// superproject tree, so the reviewer gets a fresh tree and fetches that PR's head there (#616).
    #[test]
    fn a_ready_naming_another_repository_s_pr_gets_a_fresh_review_tree() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "other/repo#7", SHA);
        let w = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap();
        assert_eq!(w.request.host, "h", "unpinned: the worker's host");
        assert_eq!(
            w.request.repo, "o/r",
            "the worker repo carries the review profile"
        );
        assert_eq!(w.request.worktree, None, "a fresh tree, not the author's");
        assert_eq!(w.request.branch, w.request.name, "its own branch");
        assert!(
            w.request.brief.contains(
                "git fetch https://github.com/other/repo.git pull/7/head && git checkout --detach"
            ),
            "{}",
            w.request.brief
        );
        // A fresh review does not need the author's tree at all: even a worker spawn record
        // without one (pruned, failed or in place) does not block a cross-repository review.
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.set_result_for_test(None);
        }
        tell(&mut s, "READY", "other/repo#7", SHA);
        let w = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap();
        assert_eq!(w.request.worktree, None);

        // The same repository spelled otherwise is the author's, so the author's tree is borrowed.
        let mut s = worker("devin");
        tell(&mut s, "READY", "O/R#7", SHA);
        let w = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap();
        assert_eq!(w.request.worktree.as_deref(), Some("/w/dv-7"));
    }

    /// #617: when the different-repository PR is already an initialized submodule checkout in
    /// the worker's tree, the reviewer borrows that checkout instead of making a fresh tree. The
    /// worker repository still spawns it, even when the submodule's repository is connected too.
    #[test]
    fn a_ready_for_a_pr_in_a_worktree_submodule_uses_that_checkout() {
        let (_d, tree, sub, sha) = submodule_tree();
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.request.repo = "o/super".into();
            sp.result_mut_for_test().unwrap().worktree = Some(tree.to_string_lossy().into_owned());
        }
        tell(&mut s, "READY", "O/Sub#12", &sha);
        let mut rr = repos(TOML, None);
        let repo = rr.remove("o/r").unwrap();
        rr.insert("o/super".into(), repo);
        rr.insert(
            "o/sub".into(),
            Repo {
                cfg: FleetConfig::parse(TOML).unwrap(),
                brief: None,
            },
        );

        let w = due(&s, "h", "s", &rr).remove(0).unwrap();
        assert_eq!(w.request.repo, "o/super", "the worker repository's config");
        assert_eq!(w.request.host, "h");
        assert_eq!(
            w.request.worktree.as_deref(),
            Some(
                std::fs::canonicalize(&sub)
                    .unwrap()
                    .to_string_lossy()
                    .as_ref()
            ),
            "the submodule checkout holding the PR commit"
        );
        assert_eq!(
            w.request.branch, "dv-7",
            "the author's branch, no fresh one"
        );
        assert!(
            w.request.brief.contains("own worktree")
                && !w.request.brief.contains("your own fresh worktree"),
            "{}",
            w.request.brief
        );

        // The trust check is for the submodule repository the reviewer opens, not the parent
        // repository whose fleet.toml spawns it.
        health(&mut s, "h", &["o/super", "o/sub"], &["o/sub"]);
        let e = due(&s, "h", "s", &rr).remove(0).unwrap_err();
        assert!(e.why.contains("trust o/sub on h"), "{e:?}");
    }

    /// A usable borrowed checkout is at the PR commit. At any other HEAD the reviewer falls
    /// back to #616's fresh tree rather than blocking terminally in the stale submodule.
    #[test]
    fn a_ready_whose_submodule_checkout_is_not_at_the_pr_sha_gets_a_fresh_reviewer() {
        let (_d, tree, _sub, _sha) = submodule_tree();
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.request.repo = "o/super".into();
            sp.result_mut_for_test().unwrap().worktree = Some(tree.to_string_lossy().into_owned());
        }
        tell(&mut s, "READY", "o/sub#12", SHA);
        let mut rr = repos(TOML, None);
        let repo = rr.remove("o/r").unwrap();
        rr.insert("o/super".into(), repo);

        let w = due(&s, "h", "s", &rr).remove(0).unwrap();
        assert_eq!(
            w.request.worktree, None,
            "a fresh tree, not the stale submodule"
        );
        assert_ne!(w.request.branch, "dv-7");
        assert!(
            w.request.brief.contains("your own fresh worktree"),
            "{}",
            w.request.brief
        );
    }

    /// A review profile pinned away cannot use the worker's local submodule checkout: the same
    /// READY gets the pinned fresh form instead.
    #[test]
    fn a_pinned_review_does_not_borrow_a_worktree_submodule() {
        let pinned = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"h2\"");
        let (_d, tree, _sub, sha) = submodule_tree();
        let mut s = worker("devin");
        for sp in s.spawns.values_mut() {
            sp.request.repo = "o/super".into();
            sp.result_mut_for_test().unwrap().worktree = Some(tree.to_string_lossy().into_owned());
        }
        tell(&mut s, "READY", "o/sub#12", &sha);
        health(&mut s, "h2", &["o/super"], &[]);
        let mut rr = repos(&pinned, None);
        let repo = rr.remove("o/r").unwrap();
        rr.insert("o/super".into(), repo);

        let w = due(&s, "h", "s", &rr).remove(0).unwrap();
        assert_eq!(w.request.host, "h2");
        assert_eq!(w.request.worktree, None);
        assert_eq!(w.request.branch, w.request.name);
    }

    /// The resolver never follows a submodule path out of the worker's tree, and even a nested
    /// repository inside the parent is no checkout until the parent's index registers its gitlink.
    #[test]
    fn a_submodule_checkout_stays_inside_the_tree_and_is_its_own_repository() {
        let d = tempfile::tempdir().unwrap();
        let tree = d.path().join("tree");
        let outside = d.path().join("outside");
        for x in [&tree, &outside] {
            std::fs::create_dir_all(x).unwrap();
            sh(x, &["init", "-q", "-b", "main"]);
        }
        std::fs::create_dir_all(tree.join("src/plain")).unwrap();
        sh(&tree.join("src/plain"), &["init", "-q", "-b", "main"]);
        std::fs::write(
            tree.join(".gitmodules"),
            "[submodule \"root\"]\n\tpath = .\n\turl = https://github.com/o/sub.git\n[submodule \"out\"]\n\tpath = ../outside\n\turl = https://github.com/o/sub.git\n[submodule \"plain\"]\n\tpath = src/plain\n\turl = https://github.com/o/sub.git\n",
        )
        .unwrap();
        for name in ["root", "out", "plain"] {
            sh(
                &tree,
                &[
                    "config",
                    &format!("submodule.{name}.url"),
                    "https://github.com/o/sub.git",
                ],
            );
        }
        // A gitlink below the path is not a gitlink at the path: without an exact index match
        // this ordinary nested repository would masquerade as the submodule.
        sh(
            &tree,
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                "160000,0123456789012345678901234567890123456789,src/plain/nested",
            ],
        );
        assert_eq!(
            submodule_checkout(tree.to_str().unwrap(), "o/super", "o/sub", SHA),
            None
        );

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, tree.join("link")).unwrap();
            std::fs::write(
                tree.join(".gitmodules"),
                "[submodule \"link\"]\n\tpath = link\n\turl = https://github.com/o/sub.git\n",
            )
            .unwrap();
            sh(
                &tree,
                &[
                    "config",
                    "submodule.link.url",
                    "https://github.com/o/sub.git",
                ],
            );
            sh(
                &tree,
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    "160000,0123456789012345678901234567890123456789,link",
                ],
            );
            assert_eq!(
                submodule_checkout(tree.to_str().unwrap(), "o/super", "o/sub", SHA),
                None,
                "a symlink out of the worker's tree is not borrowed"
            );
        }
    }

    /// `.gitmodules` and a gitlink alone do not initialize the checkout: without the tree's own
    /// `submodule.<name>.url` (`git submodule init` ran), the nested repository is not borrowed.
    #[test]
    fn a_submodule_checkout_never_initialized_is_not_borrowed() {
        let d = tempfile::tempdir().unwrap();
        let tree = d.path().join("tree");
        let sub = tree.join("src/platform");
        std::fs::create_dir_all(&sub).unwrap();
        sh(&tree, &["init", "-q", "-b", "main"]);
        sh(&sub, &["init", "-q", "-b", "main"]);
        std::fs::write(
            tree.join(".gitmodules"),
            "[submodule \"src/platform\"]\n\tpath = src/platform\n\turl = https://github.com/o/sub.git\n",
        )
        .unwrap();
        sh(
            &tree,
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                "160000,0123456789012345678901234567890123456789,src/platform",
            ],
        );
        assert_eq!(
            submodule_checkout(tree.to_str().unwrap(), "o/super", "o/sub", SHA),
            None
        );
    }

    /// A pinned cross-repository review falls back to the worker's repository when the pinned
    /// host connects that but not the PR's: the worktree only needs somewhere to fetch the ref.
    #[test]
    fn a_pinned_cross_repository_review_uses_a_repository_its_host_connects() {
        let pinned = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"h2\"");
        let mut s = worker("devin");
        tell(&mut s, "READY", "other/repo#7", SHA);
        health(&mut s, "h2", &["o/r"], &[]);
        let mut r = repos(&pinned, None);
        r.insert(
            "other/repo".into(),
            Repo {
                cfg: FleetConfig::parse(&pinned).unwrap(),
                brief: None,
            },
        );
        let w = due(&s, "h", "s", &r).remove(0).unwrap();
        assert_eq!(w.request.host, "h2");
        assert_eq!(w.request.repo, "o/r");
        assert!(
            w.request
                .brief
                .contains("git fetch https://github.com/other/repo.git pull/7/head"),
            "{}",
            w.request.brief
        );
    }

    /// When this host connects the PR's own repository and that fleet.toml knows the reviewer,
    /// the fresh worktree is of that repository and the pull ref comes from its `origin`.
    #[test]
    fn a_ready_naming_a_connected_repositorys_pr_reviews_in_that_repository() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "other/repo#7", SHA);
        let mut r = repos(TOML, None);
        r.insert(
            "other/repo".into(),
            Repo {
                cfg: FleetConfig::parse(TOML).unwrap(),
                brief: None,
            },
        );
        let w = due(&s, "h", "s", &r).remove(0).unwrap();
        assert_eq!(w.request.repo, "other/repo");
        assert_eq!(w.task, "task:repo/s-rv7-01234567");
        assert!(
            w.request
                .brief
                .contains("git fetch origin pull/7/head && git checkout --detach"),
            "{}",
            w.request.brief
        );
    }

    #[test]
    fn the_reviewer_reports_to_the_worker_s_current_lead() {
        let mut s = worker("devin");
        apply(
            &mut s,
            ActorKind::Agent,
            "agent:h/s/lead2",
            Known::AgentRole(crate::event::AgentRole {
                agent: "agent:h/s/dv-7".into(),
                level: Some(Level::Implementer),
                lead: Some("agent:h/s/lead2".into()),
                domain: None,
            }),
        );
        tell(&mut s, "READY", "o/r#12", SHA);
        let w = oks(&s, &repos(TOML, None)).remove(0);
        assert_eq!(w.request.lead.as_deref(), Some("agent:h/s/lead2"));
        assert!(w.request.brief.contains("tell agent:h/s/lead2 DONE"));
    }

    #[test]
    fn a_second_ready_at_the_same_sha_asks_none_and_a_new_sha_asks_a_new_one() {
        let mut s = worker("devin");
        let r = repos(TOML, None);
        tell(&mut s, "READY", "o/r#12", SHA);
        let first = oks(&s, &r).remove(0);
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::SpawnRequested(Box::new(first.request)),
        );
        tell(&mut s, "READY", "o/r#12", &format!("again {SHA}"));
        assert!(oks(&s, &r).is_empty(), "same (PR, sha)");
        tell(
            &mut s,
            "READY",
            "o/r#12",
            "fixed at abcdef1234567890abcdef1234567890abcdef12, 1534 tests, build 20261204, abc1234",
        );
        let got = oks(&s, &r);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].request.name, "s-rv12-abcdef12");
    }

    #[test]
    fn a_review_retry_counts_the_prs_prior_attempt_even_after_a_handoff() {
        let mut s = State::default();
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "s-rv12-01234567", "agent": "agent:h/s/s-rv12-01234567",
            "host": "h", "session": "s", "repo": "o/r", "branch": "s-rv12-01234567",
            "profile": "sonnet", "brief": "",
            "why": format!(
                "agent:h/s/dv-7 READY o/r#12 at {SHA}; profile devin has review = \"sonnet\""
            )
        }))
        .unwrap();
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::SpawnRequested(Box::new(req)),
        );
        assert_eq!(
            reviewer_name(&s, "s-", "agent:h/s/dv-7-2", "o/r", 12, SHA),
            "s-rv12-01234567-r2",
            "the PR and sha have one review attempt chain; a handoff must not reuse the first name"
        );
    }

    #[test]
    fn a_ready_after_the_first_review_is_gone_asks_a_second_attempt_with_a_new_name() {
        let mut s = worker("devin");
        let r = repos(TOML, None);
        tell(&mut s, "READY", "o/r#12", &format!("gates green at {SHA}"));
        let first = oks(&s, &r).remove(0);
        let first_task = first.task.clone();
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::SpawnRequested(Box::new(first.request)),
        );
        // The first attempt closes without evidence. A worker READY again is a new ask, not a
        // duplicate of the finished one — so its agent and task cannot reuse the first names.
        let reviewer = format!("agent:h/s/s-rv12-{}", &SHA[..8]);
        let close = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: reviewer,
            },
            "r",
            Known::TaskState(crate::event::TaskStateChanged {
                state: crate::event::TaskState::Completed,
            }),
        )
        .task(&first_task)
        .into_event();
        s.apply(&close);
        tell(
            &mut s,
            "READY",
            "o/r#12",
            &format!("please review again at {SHA}"),
        );
        let got = oks(&s, &r);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].request.name, "s-rv12-01234567-r2");
        assert_eq!(got[0].task, "task:r/s-rv12-01234567-r2");
    }

    #[test]
    fn the_spawning_host_retries_a_missing_task_even_when_the_reviewer_runs_elsewhere() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let mut w = oks(&s, &repos(TOML, None)).remove(0);
        // `due` puts a reviewer on the author's host (#569); a spawn written before that rule,
        // or by an older host, may still name another.
        w.request.host = "h2".into();
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::SpawnRequested(Box::new(w.request)),
        );
        assert_eq!(
            missing_tasks(&s, "h", "s").len(),
            1,
            "the host that wrote the spawn owes its task writes"
        );
        assert!(
            missing_tasks(&s, "h2", "s").is_empty(),
            "the reviewer's host did not write the spawn"
        );
    }

    #[test]
    fn a_reviewer_task_left_without_an_owner_is_assigned_again_until_it_has_one() {
        let mut s = worker("devin");
        let r = repos(TOML, None);
        tell(&mut s, "READY", "o/r#12", SHA);
        let w = oks(&s, &r).remove(0);
        let (agent, lead) = (w.request.agent.clone(), w.request.lead.clone());
        apply(
            &mut s,
            ActorKind::Host,
            "host:h",
            Known::SpawnRequested(Box::new(w.request)),
        );
        assert!(
            unassigned(&s, "h", "s").is_empty(),
            "no task yet: nothing can assign one that does not exist"
        );
        assert_eq!(
            missing_tasks(&s, "h", "s").len(),
            1,
            "the lifecycle remembers the spawn whose task write did not land"
        );
        let host_ev = |body| {
            let e = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "r",
                body,
            );
            e.task(&w.task).into_event()
        };
        s.apply(&host_ev(Known::TaskCreated(TaskCreated {
            title: w.title.clone(),
            url: None,
        })));
        assert!(
            missing_tasks(&s, "h", "s").is_empty(),
            "the task is there now"
        );
        let got = unassigned(&s, "h", "s");
        assert_eq!(got.len(), 1);
        assert_eq!(
            (got[0].0.as_str(), &got[0].1.agent),
            (w.task.as_str(), &agent)
        );
        assert_eq!(got[0].1.lead, lead);
        assert!(
            unassigned(&s, "other", "s").is_empty(),
            "another host's reviewer"
        );
        s.apply(&host_ev(Known::TaskAssigned(got[0].1.clone())));
        assert!(unassigned(&s, "h", "s").is_empty(), "assigned");
        // Its pane closes: the down releases the task, and a reviewer that is down is never
        // handed it again (it was, every tick, to a dead agent).
        s.apply(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "r",
                Known::AgentUp(crate::event::AgentUp {
                    agent: agent.clone(),
                    host: "h".into(),
                    kind: None,
                    state: crate::event::AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        s.apply(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "r",
                Known::AgentDown(crate::event::AgentDown {
                    agent: agent.clone(),
                    reason: Some("pane closed".into()),
                    session: None,
                }),
            )
            .into_event(),
        );
        assert!(s.tasks[&w.task].owner().is_none(), "released on down");
        assert!(
            unassigned(&s, "h", "s").is_empty(),
            "down: not handed again"
        );
        // A new spawn under the id: that down was the previous life's (#534).
        let mut again = s.clone();
        for sp in again.spawns.values_mut() {
            sp.set_answer_for_test(None, None);
            sp.since = Utc::now();
        }
        assert_eq!(unassigned(&again, "h", "s").len(), 1, "respawn asked for");
        // Back up under the same id: handed again.
        s.apply(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "r",
                Known::AgentUp(crate::event::AgentUp {
                    agent: agent.clone(),
                    host: "h".into(),
                    kind: None,
                    state: crate::event::AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(unassigned(&s, "h", "s").len(), 1, "up again: handed again");
    }

    #[test]
    fn the_reviewer_task_alone_holds_off_a_second_reviewer() {
        let mut s = worker("devin");
        let r = repos(TOML, None);
        tell(&mut s, "READY", "o/r#12", SHA);
        let e = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "r",
            Known::TaskCreated(TaskCreated {
                title: "x".into(),
                url: None,
            }),
        )
        .task("task:r/s-rv12-01234567");
        s.apply(&e.into_event());
        assert!(oks(&s, &r).is_empty());
    }

    #[test]
    fn no_review_key_no_other_kind_or_other_host_asks_none_and_a_ready_does_not_age_out() {
        let mut s = worker("sonnet");
        tell(&mut s, "READY", "o/r#12", SHA);
        assert!(
            oks(&s, &repos(TOML, None)).is_empty(),
            "profile has no review"
        );
        let mut s = worker("devin");
        tell(&mut s, "OPEN", "o/r#12", SHA);
        assert!(oks(&s, &repos(TOML, None)).is_empty(), "not a READY");
        tell(&mut s, "READY", "o/r#12", SHA);
        assert!(due(&s, "other", "s", &repos(TOML, None)).is_empty());
        assert!(
            due(&s, "h", "s2", &repos(TOML, None)).is_empty(),
            "another session's host process"
        );
        assert_eq!(
            due(&s, "h", "s", &repos(TOML, None)).len(),
            1,
            "the durable READY does not age out (`due` reads no clock) while no reviewer spawn exists"
        );
    }

    /// A due READY whose repository this host does not have connected starts no reviewer, and
    /// merge would wait for it: the lead hears why instead of a silent skip.
    #[test]
    fn a_due_ready_of_a_repository_not_connected_here_tells_the_lead() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let got = due(&s, "h", "s", &BTreeMap::new());
        let [Err(e)] = got.as_slice() else {
            panic!("{got:?}");
        };
        assert!(e.why.contains("o/r is not connected on h"), "{e:?}");
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));
    }

    #[test]
    fn a_durable_ready_outlives_the_workers_pruned_spawn_record() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        s.spawns.clear();
        // The READY is still owed a reviewer, but with the spawn gone there is no recorded tree
        // to review in (#569): the lead hears why instead of the READY vanishing.
        let got = due(&s, "h", "s", &repos(TOML, None));
        let [Err(e)] = got.as_slice() else {
            panic!("{got:?}");
        };
        assert!(e.why.contains("no worktree of its own"), "{e:?}");
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));
    }

    /// The READY keeps the repository it was told in, but the tree is the spawn's: `due` judges
    /// the spawn's, as merge's `reviewer_candidate` does, so the two never disagree.
    #[test]
    fn the_worker_spawns_repository_wins_over_the_readys_copy() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        for sp in s.spawns.values_mut() {
            sp.request.repo = "o/super".into();
        }
        let mut r = repos(TOML, None);
        let repo = r.remove("o/r").unwrap();
        r.insert("o/super".into(), repo);
        let got = due(&s, "h", "s", &r);
        let [Ok(w)] = got.as_slice() else {
            panic!("{got:?}");
        };
        assert_eq!(w.request.repo, "o/super");
        assert_eq!(
            w.request.worktree, None,
            "a fresh tree of the spawn repository"
        );
    }

    #[test]
    fn a_ready_without_pr_or_sha_is_an_error_not_a_spawn() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "dv-7", "all green");
        let got = due(&s, "h", "s", &repos(TOML, None));
        assert!(matches!(got.as_slice(), [Err(_)]), "{got:?}");
    }

    #[test]
    fn the_pr_may_be_in_the_text_and_the_repo_brief_wins() {
        let mut s = worker("devin");
        tell(
            &mut s,
            "READY",
            "task:r/7",
            &format!("o/r#12, head `{SHA}`."),
        );
        let got = oks(&s, &repos(TOML, Some("check @@SLUG@@#@@PR@@ @@SHA8@@")));
        assert!(got[0].request.brief.starts_with("check o/r#12 01234567"));
        assert!(
            got[0]
                .request
                .brief
                .contains("agent-fleet review-posted o/r#12"),
            "the protocol evidence command is appended even to a custom brief"
        );
    }

    /// A custom brief written for the borrowed-tree form is kept unchanged there; in a fresh
    /// tree the worktree paragraph must come first, or it would never name the fetch and checkout.
    #[test]
    fn a_custom_brief_without_tree_token_is_prefixed_only_in_a_fresh_tree() {
        let custom = "check @@SLUG@@#@@PR@@ at @@SHA8@@; never check out";
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let w = due(&s, "h", "s", &repos(TOML, Some(custom)))
            .remove(0)
            .unwrap();
        assert!(
            w.request.brief.starts_with("check o/r#12 at 01234567"),
            "{}",
            w.request.brief
        );

        let mut s = worker("devin");
        tell(&mut s, "READY", "other/repo#7", SHA);
        let w = due(&s, "h", "s", &repos(TOML, Some(custom)))
            .remove(0)
            .unwrap();
        assert!(
            w.request
                .brief
                .starts_with("You work in your own fresh worktree"),
            "{}",
            w.request.brief
        );
        assert!(
            w.request.brief.contains("check other/repo#7 at 01234567"),
            "{}",
            w.request.brief
        );
    }

    #[test]
    fn the_generic_brief_names_the_sha_and_forbids_verdict_push_and_merge() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let b = oks(&s, &repos(TOML, None)).remove(0).request.brief;
        assert!(b.contains(&format!("REVIEW: {SHA} <n findings>")), "{b}");
        assert!(b.contains("git rev-parse HEAD"), "{b}");
        assert!(
            !b.contains("git checkout"),
            "no checkout in the author's tree: {b}"
        );
        assert!(!b.contains("git fetch"), "{b}");
        assert!(b.contains("Never write a `VERDICT`, never push, never merge"));
        assert!(b.contains("agent-fleet review-posted o/r#12"));
        let mismatch = &b[..b.find("2. ").unwrap()];
        assert!(mismatch.contains("task left open"), "{b}");
        assert!(
            !mismatch.contains("task done"),
            "a closed task would let merge pass: {b}"
        );
        assert!(b.contains("agent-fleet task done task:r/s-rv12-01234567"));
        assert!(b.contains("agent-fleet tell agent:h/s/lead DONE o/r#12"));
        assert!(!b.contains("@@"), "{b}");
    }

    #[test]
    fn only_a_spawn_serve_writes_is_a_reviewers() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let w = oks(&s, &repos(TOML, None)).remove(0);
        let agent = w.request.agent.clone();
        let mut by = |kind, id: &str, mut req: SpawnRequested, name: &str| {
            req.agent = format!("agent:h/s/{name}");
            apply(&mut s, kind, id, Known::SpawnRequested(Box::new(req)));
            made(crate::spawn::find_spawn(&s, &format!("agent:h/s/{name}")).unwrap())
        };
        assert!(
            by(ActorKind::Host, "host:h", w.request.clone(), "a"),
            "{agent}"
        );
        assert!(
            !by(ActorKind::Agent, "agent:h/s/lead", w.request.clone(), "b"),
            "an agent's spawn, whatever its why says"
        );
        let mut plain = w.request.clone();
        plain.why = "a lead asked".into();
        assert!(
            !by(ActorKind::Host, "host:h", plain, "c"),
            "a host's other spawn"
        );
    }

    #[test]
    fn a_review_profile_fleet_toml_does_not_know_is_refused() {
        let bad = TOML.replace("review = \"sonnet\"", "review = \"nope\"");
        let e = FleetConfig::parse(&bad).unwrap_err();
        assert!(format!("{e:#}").contains("unknown review profile"), "{e:#}");
    }

    #[test]
    fn the_first_pr_wins_ref_before_text() {
        let mut s = worker("devin");
        tell(
            &mut s,
            "READY",
            "task:r/7",
            &format!("sub/mod#3 (o/r#12) {SHA}"),
        );
        let w = due(&s, "h", "s", &repos(TOML, None)).remove(0).unwrap();
        assert_eq!(
            (w.repo.as_str(), w.pr),
            ("sub/mod", 3),
            "the ref's PR, not the text's"
        );
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", &format!("sub/mod#3 {SHA}"));
        assert_eq!(
            oks(&s, &repos(TOML, None))[0].title,
            "review o/r#12 at 01234567"
        );
    }

    /// A git call in `dir` with a throwaway identity; returns stdout, panics on failure.
    fn sh(dir: &std::path::Path, args: &[&str]) -> String {
        let o = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8(o.stdout).unwrap().trim().to_string()
    }

    #[test]
    fn the_config_comes_from_the_base_branch_not_a_stale_working_tree() {
        let d = tempfile::tempdir().unwrap();
        let co = d.path().join("co");
        sh(d.path(), &["init", "-q", "--bare", "origin"]);
        std::fs::create_dir_all(co.join(".agent-fleet")).unwrap();
        sh(&co, &["init", "-q", "-b", "main"]);
        sh(&co, &["remote", "add", "origin", "../origin"]);
        let toml = format!("review_brief = \"rv.md\"\n{TOML}");
        std::fs::write(co.join(".agent-fleet/fleet.toml"), &toml).unwrap();
        std::fs::write(co.join(".agent-fleet/rv.md"), "base @@SLUG@@").unwrap();
        sh(&co, &["add", "."]);
        sh(&co, &["commit", "-q", "-m", "review"]);
        sh(&co, &["push", "-q", "origin", "main"]);
        sh(&co, &["fetch", "-q", "origin"]);
        // The working tree is behind: no `review` key, an old brief.
        let stale = toml.replace("review = \"sonnet\"\n", "");
        std::fs::write(co.join(".agent-fleet/fleet.toml"), stale).unwrap();
        std::fs::write(co.join(".agent-fleet/rv.md"), "old").unwrap();
        let (repo, note) = load(&co, None).unwrap();
        assert_eq!(note, None);
        assert!(
            repo.cfg.profiles["devin"].review.is_some(),
            "the base branch's"
        );
        assert_eq!(repo.brief.as_deref(), Some("base @@SLUG@@"));
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let r = BTreeMap::from([("o/r".to_string(), repo)]);
        assert_eq!(oks(&s, &r).len(), 1, "still asks");

        // No base branch to read: the working tree, said once.
        sh(&co, &["remote", "remove", "origin"]);
        let (repo, note) = load(&co, None).unwrap();
        assert!(
            repo.cfg.profiles["devin"].review.is_none(),
            "the working tree's"
        );
        assert!(note.is_some_and(|n| n.contains("working tree")));
    }

    #[test]
    fn a_base_branch_review_profile_the_working_tree_lacks_is_dropped_and_said() {
        let d = tempfile::tempdir().unwrap();
        let co = d.path().join("co");
        sh(d.path(), &["init", "-q", "--bare", "origin"]);
        std::fs::create_dir_all(co.join(".agent-fleet")).unwrap();
        sh(&co, &["init", "-q", "-b", "main"]);
        sh(&co, &["remote", "add", "origin", "../origin"]);
        let toml = TOML.replace("review = \"sonnet\"", "review = \"opus\"")
            + "[profiles.opus]\nkind = \"claude\"\nprefix = \"o-\"\n";
        std::fs::write(co.join(".agent-fleet/fleet.toml"), &toml).unwrap();
        sh(&co, &["add", "."]);
        sh(&co, &["commit", "-q", "-m", "opus"]);
        sh(&co, &["push", "-q", "origin", "main"]);
        // The working tree predates the opus profile: the host's spawn could not start it.
        std::fs::write(co.join(".agent-fleet/fleet.toml"), TOML).unwrap();
        let (repo, note) = load(&co, None).unwrap();
        assert!(repo.cfg.profiles["devin"].review.is_none());
        let n = note.unwrap();
        assert!(n.contains("\"opus\"") && n.contains("pull"), "{n}");
    }
}
