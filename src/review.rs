//! An independent reviewer at READY (#369), for a worker that cannot run review subagents: a
//! profile's `review = "<profile>"` makes its agent's `READY <owner/repo>#<pr> ... <sha>` spawn one
//! reviewer of that profile for the PR at that sha. The reviewer posts one PR comment ending
//! `REVIEW: <sha> <n findings>` (never a `VERDICT`), marks its task done and tells the worker's
//! lead `DONE`; the lead still decides and merges, and `auto_retire` retires it.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Duration, Utc};

use crate::event::{Known, Level, SpawnRequested, TaskAssigned, TaskCreated};
use crate::host::Host;
use crate::spawn::{FleetConfig, find_spawn, load_in, name_problem, render, task_project};
use crate::state::State;

/// A READY older than this starts no reviewer: a host that was down past it does not review
/// stale heads, and the spawn record (kept 24 h) and the reviewer's task outlive it, so one
/// READY never spawns twice.
pub const FRESH: Duration = Duration::hours(1);

/// The reviewer brief when the repository's fleet.toml names no `review_brief`.
pub const GENERIC: &str = "\
You are @@NAME@@, an independent reviewer: you review pull request @@SLUG@@#@@PR@@ at commit @@SHA@@, opened by @@WORKER@@, and change nothing. Your lead is @@LEAD@@.

1. `git fetch @@REMOTE@@ pull/@@PR@@/head && git checkout --detach @@SHA@@`. Read the PR (`gh pr view @@PR@@ -R @@SLUG@@`), the issue it closes, and the repository's rules (AGENTS.md, CLAUDE.md, CONTRIBUTING.md, whichever exist).
2. Review the diff at @@SHA@@ against its merge base: correctness, tests, what the issue asks, the repository's rules.
3. Post ONE comment on the PR: the findings ranked, most severe first, each with file:line, what is wrong and why. Its last line is exactly `REVIEW: @@SHA@@ <n findings>`.
4. Never write a `VERDICT`, never push, never merge, never edit the repository: the lead decides.
5. Restore the tree: `git checkout @@NAME@@ && git submodule update --init --recursive`. `git status --short` must print nothing.
6. `agent-fleet task done @@TASK@@`, then `agent-fleet tell @@LEAD@@ DONE @@SLUG@@#@@PR@@ \"review at @@SHA8@@: <n> findings\"`, and stop.
";

/// What a reviewer spawn's `why` says before the review profile; `made` reads it back.
const MADE: &str = " has review = ";

/// Whether `sp` is a reviewer's spawn, as `serve` writes it (a host asks, `why` names the
/// review profile): its tree holds no work, which `retire` reads (#383).
pub fn made(sp: &crate::state::Spawn) -> bool {
    sp.by.starts_with("host:") && sp.request.why.contains(MADE)
}

/// The deterministic task id `serve` gives the reviewer spawn.
pub fn task_of(sp: &crate::state::Spawn) -> String {
    format!(
        "task:{}/{}",
        task_project(&sp.request.repo),
        sp.request.name
    )
}

/// This host's reviewers whose task is open and has no owner, as `TaskAssigned` to write: an
/// assignment that failed after its spawn and task were written (hub down, spool not empty) is
/// asked again each tick until the hub takes it.
pub fn unassigned(s: &State, host: &str, session: &str) -> Vec<(String, TaskAssigned)> {
    s.spawns
        .values()
        .filter(|sp| made(sp) && sp.request.host == host && sp.request.session == session)
        .filter_map(|sp| {
            let task = task_of(sp);
            let t = s.tasks.get(&task)?;
            // A reviewer that came up and went down is not handed its task again.
            let down =
                s.agents.away_since(&sp.request.agent).is_some() && !s.agents.contains_key(&sp.request.agent);
            (t.owner.is_none() && !t.state.is_terminal() && !down).then(|| {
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
}

impl From<String> for Skip {
    fn from(why: String) -> Self {
        Skip { why, tell: None }
    }
}

/// What `due` asks for: the reviewer's task, and the spawn that starts it.
#[derive(Debug, Clone, PartialEq)]
pub struct Want {
    pub task: String,
    pub title: String,
    pub request: SpawnRequested,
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
/// session, so only one of them asks): one per fresh `READY` from an
/// agent whose profile names a `review` profile, unless that reviewer's task, agent or spawn
/// already exists. `Err` says why a READY that should start one cannot. `repos`: every repository
/// connected on this host, by slug.
pub fn due(
    s: &State,
    host: &str,
    session: &str,
    now: DateTime<Utc>,
    repos: &BTreeMap<String, Repo>,
) -> Vec<Result<Want, Skip>> {
    let mut out = Vec::new();
    for (id, r) in &s.reports {
        if !r.kind.eq_ignore_ascii_case("READY") || now - r.since > FRESH {
            continue;
        }
        let Some(sp) =
            find_spawn(s, id).filter(|sp| sp.request.host == host && sp.request.session == session)
        else {
            continue;
        };
        let w = &sp.request;
        let Some(repo) = repos.get(&w.repo) else {
            continue;
        };
        let Some(rv) = repo
            .cfg
            .profiles
            .get(&w.profile)
            .and_then(|p| p.review.as_ref())
        else {
            continue;
        };
        let (Some((slug, pr)), Some(sha)) = (pr_of(&r.reference, &r.text), sha_of(&r.text)) else {
            out.push(Err(Skip::from(format!(
                "{id} READY names no <owner>/<repo>#<pr> and sha: {} {}",
                r.reference, r.text
            ))));
            continue;
        };
        out.push(want(s, id, sp, repos, rv, (&slug, pr, &sha), now));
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

/// The host a reviewer of `prof` for `repo` goes to: the profile's pinned host, else the
/// worker's. Claude Code asks "Is this a project you trust?" in a checkout it was never told to
/// trust, and the fleet never answers (#487): a claude reviewer goes only to a host whose last
/// `host.health` does not list `repo` in `claude_untrusted`. An unpinned one falls back to the
/// live host serving `repo` with the freshest report that sends the list and does not name it
/// (an older host sends none: unproven); a pinned one stays pinned.
pub(crate) fn reviewer_host(
    s: &State,
    (kind, pin): (&str, Option<&str>),
    worker_host: &str,
    repo: &str,
    now: DateTime<Utc>,
) -> Result<String, String> {
    // Slugs compare exactly: the target host finds its checkout by the request's spelling.
    let asks = |h: &str| {
        kind == "claude"
            && s.hosts
                .get(h)
                .and_then(|x| x.claude_untrusted.as_ref())
                .is_some_and(|u| u.iter().any(|r| r == repo))
    };
    let why = |h: &str| {
        format!(
            "Claude Code would ask to trust {repo} on {h}, and the fleet never answers: the operator trusts it once there (start claude in a worktree of it and accept 'Yes, I trust this folder and its repository')"
        )
    };
    if let Some(pin) = pin {
        return if asks(pin) {
            Err(why(pin))
        } else {
            Ok(pin.to_string())
        };
    }
    if !asks(worker_host) {
        return Ok(worker_host.to_string());
    }
    s.hosts
        .iter()
        .filter(|(h, x)| {
            *h != worker_host
                && now - x.ts <= crate::doctor::HOST_LIVE
                && x.repos.iter().any(|r| r == repo)
                && x.claude_untrusted.is_some()
                && !asks(h)
        })
        .max_by_key(|(_, x)| x.ts)
        .map(|(h, _)| h.clone())
        .ok_or_else(|| {
            format!(
                "{}, or pins the review profile's host; no other live host serving it trusts it",
                why(worker_host)
            )
        })
}

fn want(
    s: &State,
    worker: &str,
    sp: &crate::state::Spawn,
    repos: &BTreeMap<String, Repo>,
    rv: &str,
    (slug, pr, sha): (&str, u64, &str),
    now: DateTime<Utc>,
) -> Result<Want, Skip> {
    let w = &sp.request;
    let repo = &repos[&w.repo];
    // The reviewer's worktree is in the PR's repository when this host has it with the review
    // profile (the spawn reads the profile, and `auto_retire` its `[idle]`, from there), else
    // in the worker's, fetching the PR from its repository. Slugs compare as GitHub's do.
    // ponytail: "this host" even when the review profile pins another host.
    let at = repos
        .iter()
        .find(|(k, r)| k.eq_ignore_ascii_case(slug) && r.cfg.profiles.contains_key(rv));
    let (spawn_repo, remote, cfg) = match at {
        Some((k, r)) => (k.clone(), "origin".to_string(), &r.cfg),
        None => (
            w.repo.clone(),
            format!("https://github.com/{slug}.git"),
            &repo.cfg,
        ),
    };
    let prof = &cfg.profiles[rv];
    let sha8 = &sha[..sha.len().min(8)];
    let name = format!("{}rv{pr}-{sha8}", prof.prefix);
    if let Some(why) = name_problem(&name) {
        return Err(format!("reviewer for {slug}#{pr}: {why}").into());
    }
    let lead = s
        .roles
        .get(worker)
        .and_then(|r| r.lead.clone())
        .or_else(|| w.lead.clone())
        .unwrap_or_else(|| sp.by.clone());
    let host = reviewer_host(
        s,
        (&prof.kind, prof.host.as_deref()),
        &w.host,
        &spawn_repo,
        now,
    )
    .map_err(|why| Skip {
        why: format!("reviewer for {slug}#{pr} at {sha8} not started: {why}"),
        tell: Some(lead.clone()),
    })?;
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
    ] {
        vals.insert(k.into(), v.into());
    }
    let brief = render(repo.brief.as_deref().unwrap_or(GENERIC), &vals)
        .map_err(|e| Skip::from(format!("reviewer brief for {slug}#{pr}: {e:#}")))?;
    Ok(Want {
        title: format!("review {slug}#{pr} at {sha8}"),
        task,
        request: SpawnRequested {
            branch: name.clone(),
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
            worktree: None,
            in_place: false,
            replaces: None,
            expect: None,
            why: format!(
                "{worker} READY {slug}#{pr} at {sha8}; profile {}{MADE}{rv:?}",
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

/// The host's tick: reads each connected repository's fleet.toml, then writes each due
/// reviewer's spawn, then its task and the task's assignment. A spawn the hub did not take is
/// asked again next tick; one it took is in the replica, so `due` skips it. `warned` keeps each
/// problem to one log line.
pub async fn serve(host: &Host, state: &State, warned: &mut HashSet<String>) {
    let mut warn = |msg: String| {
        let new = warned.insert(msg.clone());
        if new {
            eprintln!("agent-fleet host: review: {msg}");
        }
        new
    };
    let checkouts = match host.cfg.checkouts_now() {
        Ok(c) => c,
        Err(e) => {
            warn(format!("connected repositories unreadable: {e:#}"));
            return;
        }
    };
    let mut repos = BTreeMap::new();
    for (slug, dir) in checkouts {
        match load(&dir, host.cfg.config_dir.as_deref()) {
            Ok((repo, note)) => {
                if let Some(n) = note {
                    warn(format!("{slug}: {n}"));
                }
                repos.insert(slug, repo);
            }
            Err(e) => {
                warn(format!("{slug}: fleet.toml: {e:#}"));
            }
        }
    }
    let now = Utc::now();
    for w in due(state, &host.cfg.host, &host.cfg.session, now, &repos) {
        let w = match w {
            Ok(w) => w,
            Err(e) => {
                // Told once, like the log line: no spawn is written, so nothing else shows it.
                if warn(e.why.clone())
                    && let Some(lead) = e.tell
                {
                    let m = Known::MsgSent(crate::event::MsgSent {
                        to: lead,
                        kind: "BLOCKED".into(),
                        reference: "review".into(),
                        text: e.why,
                        closes: Vec::new(),
                        group: None,
                    });
                    if !host.publish(host.presence(m)).await {
                        eprintln!("agent-fleet host: review: the lead was not told");
                    }
                }
                continue;
            }
        };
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
        due(s, "h", "s", Utc::now(), r)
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

    /// #487: a claude reviewer never goes to a host where Claude Code would ask to trust the
    /// checkout; it falls back to the live host serving the repo with the freshest report.
    #[test]
    fn a_claude_reviewer_goes_only_where_claude_trusts_the_checkout() {
        let ready = |s: &mut State| tell(s, "READY", "o/r#12", SHA);
        let mut s = worker("devin");
        ready(&mut s);
        health(&mut s, "h", &["o/r"], &["o/r"]);
        let got = |s: &State, toml: &str| due(s, "h", "s", Utc::now(), &repos(toml, None));
        // Nowhere to go: said, not spawned on the host that would stall.
        let e = got(&s, TOML).remove(0).unwrap_err();
        assert!(e.why.contains("trust o/r on h"), "{e:?}");
        // No spawn is written, so the worker's lead is told: nothing else would show it.
        assert_eq!(e.tell.as_deref(), Some("agent:h/s/lead"));
        health(&mut s, "old", &["o/r"], &[]);
        s.hosts.get_mut("old").unwrap().ts -= chrono::Duration::minutes(11);
        health(&mut s, "asks", &["o/r"], &["o/r"]);
        health(&mut s, "elsewhere", &["o/other"], &[]);
        // Its checkout is keyed `O/R`: a request for `o/r` would find none there.
        health(&mut s, "spelled", &["O/R"], &[]);
        // An older binary sends no list: unproven, and it would type the brief into the dialog.
        let d = serde_json::from_value(serde_json::json!({
            "host": "older", "disk_free": 1, "disk_total": 1, "agents": 0, "repos": ["o/r"],
        }))
        .unwrap();
        apply(
            &mut s,
            ActorKind::Host,
            "host:older",
            Known::HostHealth(Box::new(d)),
        );
        assert!(
            got(&s, TOML).remove(0).is_err(),
            "stale, asking, not serving o/r, spelled otherwise, or older"
        );
        health(&mut s, "h2", &["o/r"], &[]);
        let w = got(&s, TOML).remove(0).unwrap();
        assert_eq!(w.request.host, "h2");
        assert_eq!(w.request.agent, "agent:h2/s/s-rv12-01234567");
        // A pinned claude profile stays pinned: refused there, not moved.
        let pinned = TOML.replace("prefix = \"s-\"", "prefix = \"s-\"\nhost = \"asks\"");
        let e = got(&s, &pinned).remove(0).unwrap_err();
        assert!(e.why.contains("trust o/r on asks"), "{e:?}");
        // Another program never sees the dialog: the worker's host as before.
        let codex = TOML.replace("kind = \"claude\"", "kind = \"codex\"");
        assert_eq!(got(&s, &codex).remove(0).unwrap().request.host, "h");
        // Once the operator trusts it on h, the reviewer stays with its worker.
        health(&mut s, "h", &["o/r"], &[]);
        assert_eq!(got(&s, TOML).remove(0).unwrap().request.host, "h");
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
            "no task yet: due asks for it"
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
        assert!(s.tasks[&w.task].owner.is_none(), "released on down");
        assert!(
            unassigned(&s, "h", "s").is_empty(),
            "down: not handed again"
        );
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
    fn no_review_key_no_other_kind_no_other_host_and_a_stale_ready_ask_none() {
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
        assert!(due(&s, "other", "s", Utc::now(), &repos(TOML, None)).is_empty());
        assert!(
            due(&s, "h", "s2", Utc::now(), &repos(TOML, None)).is_empty(),
            "another session's host process"
        );
        let later = Utc::now() + FRESH + Duration::minutes(1);
        assert!(due(&s, "h", "s", later, &repos(TOML, None)).is_empty());
    }

    #[test]
    fn a_ready_without_pr_or_sha_is_an_error_not_a_spawn() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "dv-7", "all green");
        let got = due(&s, "h", "s", Utc::now(), &repos(TOML, None));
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
        assert_eq!(got[0].request.brief, "check o/r#12 01234567");
    }

    #[test]
    fn the_generic_brief_names_the_sha_and_forbids_verdict_push_and_merge() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let b = oks(&s, &repos(TOML, None)).remove(0).request.brief;
        assert!(b.contains(&format!("REVIEW: {SHA} <n findings>")), "{b}");
        assert!(b.contains("git checkout --detach 0123456789abcdef"), "{b}");
        assert!(b.contains("Never write a `VERDICT`, never push, never merge"));
        assert!(b.contains("agent-fleet task done task:r/s-rv12-01234567"));
        assert!(b.contains("agent-fleet tell agent:h/s/lead DONE o/r#12"));
        assert!(!b.contains("@@"), "{b}");
    }

    #[test]
    fn the_generic_brief_restores_the_tree_before_done() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", SHA);
        let b = oks(&s, &repos(TOML, None)).remove(0).request.brief;
        let restore = b.find("git checkout s-rv12-01234567").expect(&b);
        assert!(b[restore..].contains("git submodule update --init --recursive"));
        assert!(b[restore..].contains("`git status --short` must print nothing"));
        assert!(restore < b.find("agent-fleet task done").unwrap(), "{b}");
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
    fn a_ready_naming_another_repository_s_pr_reviews_that_pr() {
        let mut s = worker("devin");
        tell(&mut s, "READY", "other/repo#7", SHA);
        let r = repos(TOML, None);
        let got = oks(&s, &r);
        assert_eq!(got.len(), 1, "{got:?}");
        let w = &got[0];
        assert_eq!(w.title, "review other/repo#7 at 01234567");
        assert_eq!(
            w.request.repo, "o/r",
            "not connected: the worker's repository"
        );
        let b = &w.request.brief;
        assert!(b.contains("gh pr view 7 -R other/repo"), "{b}");
        assert!(
            b.contains("git fetch https://github.com/other/repo.git pull/7/head"),
            "{b}"
        );
        // Connected, with the reviewer profile: its own worktree, its own profile's prefix.
        let mut r = repos(TOML, None);
        let other = TOML.replace("prefix = \"s-\"", "prefix = \"x-\"");
        r.extend(
            repos(&other, None)
                .into_values()
                .map(|v| ("Other/Repo".to_string(), v)),
        );
        let w = due(&s, "h", "s", Utc::now(), &r).remove(0).unwrap();
        assert_eq!(w.request.repo, "Other/Repo", "connected: its own worktree");
        assert_eq!(w.request.name, "x-rv7-01234567");
        assert_eq!(w.task, "task:Repo/x-rv7-01234567");
        assert!(w.request.brief.contains("git fetch origin pull/7/head"));
        // Connected without the reviewer profile: the worker's repository, as if not connected.
        let mut r = repos(TOML, None);
        let none = "session = \"s\"\nbrief = \"b.md\"\n[profiles.codex]\nkind = \"codex\"\nprefix = \"c-\"\n[[rules]]\nprofile = \"codex\"\n";
        r.extend(
            repos(none, None)
                .into_values()
                .map(|v| ("other/repo".to_string(), v)),
        );
        let w = due(&s, "h", "s", Utc::now(), &r).remove(0).unwrap();
        assert_eq!(w.request.repo, "o/r");
        assert!(
            w.request
                .brief
                .contains("https://github.com/other/repo.git")
        );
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
        assert_eq!(
            oks(&s, &repos(TOML, None))[0].title,
            "review sub/mod#3 at 01234567"
        );
        let mut s = worker("devin");
        tell(&mut s, "READY", "o/r#12", &format!("sub/mod#3 {SHA}"));
        assert_eq!(
            oks(&s, &repos(TOML, None))[0].title,
            "review o/r#12 at 01234567"
        );
    }

    /// A git call in `dir` with a throwaway identity; panics on failure.
    fn sh(dir: &std::path::Path, args: &[&str]) {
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
