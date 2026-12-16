//! `agent-fleet project route <path> --task <text> [--role <role>]`: the root coordinator hands
//! work for a project to that project's one domain-lead, starting it when none is up.
//!
//! Contract: the caller is the live root-coordinator (`--as`). The project is the identity
//! `setup::connect` gives the path. The lead is named `pl-<hash of project and host>-<8 hex>`; a
//! lead is reused only when it is up on this host, carries that prefix, has an in-place spawn
//! record for this project, holds the domain-lead role and reports to the caller. Every step runs
//! the existing CLI as a subprocess (no shell, cwd = the project root, the caller's `--as`, hub,
//! token and instance kept). A spawn refused for load is retried a few times, never queued, so a
//! failed route leaves nothing that starts later. Each call makes a new task id, so a task started
//! earlier is never overwritten. One route per project and host runs at a time (a file lock).

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};

use crate::event::{COORDINATOR, Level};
use crate::state::State;
use crate::{Ctx, setup, spawn};

const PREFIX: &str = "pl-";
const START_POLLS: u32 = 40;
const START_POLL_DELAY: Duration = Duration::from_secs(3);
const SPAWN_TRIES: u32 = 3;
const SPAWN_RETRY_DELAY: Duration = Duration::from_secs(15);
const STEP_TRIES: u32 = 3;
const STEP_RETRY_DELAY: Duration = Duration::from_secs(2);
const TASK_MAX: usize = 16_000;
const TITLE_MAX: usize = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Forge {
    GitHub,
    Native,
    Local,
}

fn forge_of(slug: &str) -> Forge {
    if slug.starts_with("local/") {
        Forge::Local
    } else if slug.matches('/').count() == 1 {
        Forge::GitHub
    } else {
        Forge::Native
    }
}

fn fnv(input: &str) -> u64 {
    input.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The name prefix every lead of `slug` on `host` carries; another project or host differs.
fn lead_prefix(slug: &str, host: &str) -> String {
    format!(
        "{PREFIX}{:012x}",
        fnv(&format!("{slug}\0{host}")) & 0xffff_ffff_ffff
    )
}

fn unique_suffix() -> String {
    format!("{:08x}", ulid::Ulid::new().random() & 0xffff_ffff)
}

fn lead_name(prefix: &str) -> String {
    format!("{prefix}-{}", unique_suffix())
}

fn title_of(task: &str) -> String {
    let line = task.lines().next().unwrap_or("").trim();
    line.chars().take(TITLE_MAX).collect()
}

fn check_input(task: &str, role: Option<&str>) -> Result<()> {
    if task.is_empty() {
        bail!("--task is empty");
    }
    if task.len() > TASK_MAX {
        bail!("--task is longer than {TASK_MAX} bytes");
    }
    if task.contains('\0') {
        bail!("--task contains a NUL byte");
    }
    if let Some(r) = role
        && (r.trim().is_empty() || r.chars().any(char::is_control))
    {
        bail!("--role must be a non-empty single-line value");
    }
    Ok(())
}

/// What the state says about the project's lead.
#[derive(Debug, PartialEq, Eq)]
enum Lead {
    None,
    /// Requested, or up without its role yet: wait, never start a second one.
    Starting,
    Live {
        id: String,
        session: String,
        life: String,
    },
}

fn find_lead(state: &State, slug: &str, host: &str, prefix: &str, root: &str) -> Result<Lead> {
    let ours = |id: &str| {
        id.rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(&format!("{prefix}-")))
    };
    let proven = |id: &str| match state.spawns.values().find(|s| s.request.agent == id) {
        Some(s) => s.request.repo == slug && s.request.host == host && s.request.in_place,
        None => false,
    };
    let mut live: Vec<(&String, &crate::state::Agent)> = Vec::new();
    let mut starting = false;
    for (id, a) in state.agents.iter() {
        if a.host != host || !ours(id) || !proven(id) {
            continue;
        }
        match state.roles.get(id).map(|r| r.level) {
            Some(Level::DomainLead) => live.push((id, a)),
            None => starting = true,
            Some(_) => {}
        }
    }
    live.sort_by_key(|(id, a)| (a.since, (*id).clone()));
    if let Some((id, a)) = live.first() {
        let lead = state.roles[*id].lead.as_deref();
        if lead != Some(root) && lead != Some(COORDINATOR) {
            bail!(
                "{id} is this project's live lead but reports to {}, not to {root}; not reused",
                lead.unwrap_or("nobody")
            );
        }
        return Ok(Lead::Live {
            id: (*id).clone(),
            session: a.session.clone(),
            life: a.life.clone(),
        });
    }
    let now = chrono::Utc::now();
    let pending = state.spawns.values().any(|s| {
        s.result().is_none()
            && s.request.host == host
            && s.request.repo == slug
            && s.request.in_place
            && ours(&s.request.agent)
            && now - s.since <= spawn::REQUEST_MAX_AGE
    });
    Ok(if starting || pending {
        Lead::Starting
    } else {
        Lead::None
    })
}

fn brief(slug: &str, root: &str, task_id: &str, task: &str) -> String {
    let forge = match forge_of(slug) {
        Forge::GitHub => {
            "The repository is on GitHub: `gh` may be used for issues and pull requests."
        }
        Forge::Native => {
            "The repository is on a forge other than GitHub: do not use `gh`. Use only the forge tooling the project's own rules name."
        }
        Forge::Local => {
            "This is a local project directory, maybe not a Git repository: do not use `gh`, do not run `git init`, create no worktree or branch."
        }
    };
    let place = if forge_of(slug) == Forge::Local {
        " --in-place"
    } else {
        ""
    };
    format!(
        "You are the domain-lead of project `{slug}`, and you answer for it until you are retired. Your lead is the root coordinator `{root}`.\n\n\
Task `{task_id}` is yours:\n\n{task}\n\n\
How to work:\n\
1. {forge}\n\
2. You are the one lead of this project. Do not start another lead for it. Later work arrives as `TASK` tells with the task already assigned to you: handle it the same way and reuse a live implementer before starting a new one.\n\
3. Do not implement it yourself. Start an implementer: `agent-fleet spawn {slug} --title \"<subtask>\" --level implementer{place} --name <name up to 32 characters>`. Give it a clear, bounded subtask, then delegate, follow its reports and check its result.\n\
4. Report to the root: `agent-fleet tell coordinator REPORT <task id> \"<what is done, what is checked, what is left>\"`. Raise a blocker or an `ASK` instead of guessing.\n\
5. Finish a task with `agent-fleet task done <task id>` only after its result is checked.\n\
6. Never ask for, print, write down or pass on a password, token or the path to a credentials file. If one is needed, `ASK` the root.\n"
    )
}

/// The CLI as a subprocess: the caller's identity, instance, hub and token carried over.
struct Runner {
    exe: PathBuf,
    globals: Vec<String>,
    cwd: PathBuf,
    envs: Vec<(String, PathBuf)>,
}

struct Done {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Runner {
    fn new(ctx: &Ctx, me: &str, cwd: &Path, cfg_dir: &Path, slug: &str) -> Result<Self> {
        let mut globals = vec![
            "--instance".to_string(),
            ctx.cli.instance.clone(),
            "--as".to_string(),
            me.to_string(),
            "--project".to_string(),
            spawn::task_project(slug),
        ];
        if let Some(hub) = &ctx.cli.hub {
            globals.extend(["--hub".into(), hub.clone()]);
        }
        if let Some(token) = &ctx.cli.token_file {
            globals.extend(["--token-file".into(), token.display().to_string()]);
        }
        if let Some(host) = &ctx.cli.host_name {
            globals.extend(["--host-name".into(), host.clone()]);
        }
        Ok(Self {
            exe: std::env::current_exe().context("cannot find agent-fleet binary")?,
            globals,
            cwd: cwd.to_path_buf(),
            envs: vec![
                (
                    "AGENT_FLEET_HOME".into(),
                    std::path::absolute(&ctx.paths.dir)?,
                ),
                (
                    "AGENT_FLEET_CONFIG_DIR".into(),
                    std::path::absolute(cfg_dir)?,
                ),
            ],
        })
    }

    async fn run(&self, args: &[String]) -> Result<Done> {
        let out = tokio::process::Command::new(&self.exe)
            .args(&self.globals)
            .args(args)
            .current_dir(&self.cwd)
            .envs(self.envs.iter().map(|(k, v)| (k, v)))
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .with_context(|| format!("run {}", self.exe.display()))?;
        Ok(Done {
            code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).trim().to_string(),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        })
    }

    /// Runs `args`; a nonzero exit is an error carrying the CLI's own words.
    async fn ok(&self, args: &[String]) -> Result<String> {
        let d = self.run(args).await?;
        if d.code != Some(0) {
            bail!(
                "agent-fleet {} failed ({}): {}",
                args.first().map_or("", String::as_str),
                d.code.map_or("signal".into(), |c| format!("exit {c}")),
                if d.stderr.is_empty() {
                    &d.stdout
                } else {
                    &d.stderr
                }
            );
        }
        Ok(d.stdout)
    }
}

fn spawn_args(
    slug: &str,
    title: &str,
    name: &str,
    host: &str,
    root: &str,
    role: Option<&str>,
    brief_file: &Path,
) -> Vec<String> {
    let mut a: Vec<String> = ["spawn", slug].map(String::from).into();
    a.push(format!("--title={title}"));
    a.extend(["--in-place", "--no-queue", "--level", "domain-lead"].map(String::from));
    a.push(format!("--lead={root}"));
    a.push(format!("--name={name}"));
    a.push(format!("--host={host}"));
    if let Some(r) = role {
        a.push(format!("--role={r}"));
    }
    a.push(format!("--brief={}", brief_file.display()));
    a
}

fn task_add_args(task_id: &str, title: &str, lead: &str, root: &str) -> Vec<String> {
    let mut a: Vec<String> = ["task", "add"].map(String::from).into();
    a.push(format!("--title={title}"));
    a.push(format!("--to={lead}"));
    a.push(format!("--lead={root}"));
    a.push("--".into());
    a.push(task_id.into());
    a
}

fn tell_args(lead: &str, task_id: &str, task: &str) -> Vec<String> {
    ["tell", "--", lead, "TASK", task_id, task]
        .map(String::from)
        .into()
}

fn write_brief(dir: &Path, name: &str, text: &str) -> Result<PathBuf> {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    let dir = dir.join("project-route");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    let path = dir.join(format!("{name}.md"));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("create {}", path.display()))?;
    f.write_all(text.as_bytes())?;
    Ok(path)
}

/// One route per project and host at a time on this machine; held until the file is dropped.
async fn lock(dir: &Path, prefix: &str) -> Result<std::fs::File> {
    let dir = dir.join("project-route");
    let path = dir.join(format!("{prefix}.lock"));
    tokio::task::spawn_blocking(move || {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)?;
        let f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        rustix::fs::flock(&f, rustix::fs::FlockOperation::LockExclusive)?;
        Ok(f)
    })
    .await?
}

async fn state_of(ctx: &Ctx) -> Result<State> {
    ctx.client()?
        .state()
        .await
        .context("the hub is unreachable; nothing was started or recorded")
}

pub async fn route(ctx: &Ctx, path: &Path, task: &str, role: Option<&str>) -> Result<()> {
    let task = task.trim();
    check_input(task, role)?;
    let me = ctx.me().await?;
    if state_of(ctx).await?.coordinator() != Some(me.id.as_str()) {
        bail!("only the live root-coordinator can route a project");
    }
    let cfg_dir = spawn::machine_dir(&ctx.cli.instance)
        .context("no user config dir; set AGENT_FLEET_CONFIG_DIR")?;
    let (slug, root_dir, _) = setup::connect(&cfg_dir, path)?;
    let host = ctx.host_name();
    let prefix = lead_prefix(&slug, &host);
    let _held = lock(&ctx.paths.dir, &prefix).await?;
    let runner = Runner::new(ctx, &me.id, &root_dir, &cfg_dir, &slug)?;
    let title = title_of(task);
    let target = std::fs::canonicalize(path)?;
    if !target.starts_with(&root_dir)
        || target
            .to_str()
            .is_none_or(|p| p.chars().any(char::is_control))
    {
        bail!("invalid target path or project changed during routing");
    }
    let assignment = format!("Target: {}\n\n{task}", target.display());
    let task = assignment.as_str();

    let mut waited = 0;
    let found = loop {
        let state = state_of(ctx).await?;
        if state.coordinator() != Some(me.id.as_str()) {
            bail!(
                "{} is not the live root-coordinator; only it routes projects",
                me.id
            );
        }
        match find_lead(&state, &slug, &host, &prefix, &me.id)? {
            Lead::Starting if waited < START_POLLS => {
                waited += 1;
                tokio::time::sleep(START_POLL_DELAY).await;
            }
            Lead::Starting => bail!(
                "the lead of {slug} is still starting; run it again later, nothing was started twice"
            ),
            other => break other,
        }
    };

    match found {
        Lead::Live { id, session, life } => {
            let task_id = spawn::title_task_id(&slug, &format!("r-{}", unique_suffix()));
            delegate(
                ctx,
                &runner,
                &me.id,
                (&id, &session, &life),
                &task_id,
                &title,
                task,
            )
            .await?;
            println!("{task_id} routed to {id}");
        }
        Lead::None => {
            let lead = Start {
                slug: &slug,
                host: &host,
                prefix: &prefix,
                role,
                title: &title,
                task,
            };
            start(ctx, &runner, &me.id, &lead).await?
        }
        Lead::Starting => unreachable!(),
    }
    Ok(())
}

async fn delegate(
    ctx: &Ctx,
    runner: &Runner,
    root: &str,
    (lead, session, life): (&str, &str, &str),
    task_id: &str,
    title: &str,
    task: &str,
) -> Result<()> {
    retry(|| async {
        runner
            .ok(&task_add_args(task_id, title, lead, root))
            .await
            .map(drop)
    })
    .await?;
    let same_generation = |s: &State| {
        s.agents
            .get(lead)
            .is_some_and(|a| a.session == session && a.life == life)
    };
    let gone = || {
        anyhow::anyhow!(
            "{lead} restarted or went down; {task_id} is recorded but not announced, route again"
        )
    };
    let state = state_of(ctx).await?;
    if !same_generation(&state) {
        return Err(gone());
    }
    if state.owner_of(task_id) != Some(lead) {
        bail!("{task_id} is not assigned to {lead}; not announced");
    }
    let sent = |s: &State| {
        s.mail
            .values()
            .any(|m| m.msg.to == lead && m.msg.from == root && m.msg.reference == task_id)
    };
    if sent(&state) {
        return Ok(());
    }
    let mut last = None;
    for attempt in 0..STEP_TRIES {
        if attempt > 0 {
            tokio::time::sleep(STEP_RETRY_DELAY).await;
            let s = state_of(ctx).await?;
            if sent(&s) {
                return Ok(());
            }
            if !same_generation(&s) {
                return Err(gone());
            }
        }
        match runner.ok(&tell_args(lead, task_id, task)).await {
            Ok(_) => return Ok(()),
            Err(e) => last = Some(e),
        }
    }
    Err(last.expect("at least one attempt"))
}

struct Start<'a> {
    slug: &'a str,
    host: &'a str,
    prefix: &'a str,
    role: Option<&'a str>,
    title: &'a str,
    task: &'a str,
}

async fn start(ctx: &Ctx, runner: &Runner, root: &str, s: &Start<'_>) -> Result<()> {
    let name = lead_name(s.prefix);
    let task_id = spawn::title_task_id(s.slug, &name);
    let file = write_brief(
        &ctx.paths.dir,
        &name,
        &brief(s.slug, root, &task_id, s.task),
    )?;
    let args = spawn_args(s.slug, s.title, &name, s.host, root, s.role, &file);
    let mut outcome = Err(anyhow::anyhow!("not run"));
    for attempt in 0..SPAWN_TRIES {
        if attempt > 0 {
            tokio::time::sleep(SPAWN_RETRY_DELAY).await;
        }
        match runner.run(&args).await {
            Ok(d) if d.code == Some(0) => {
                outcome = Ok(d.stdout);
                break;
            }
            Ok(d) if d.code == Some(crate::queued::EXIT_OVER_LIMITS) => {
                outcome = Err(anyhow::anyhow!("the host is over its limits: {}", d.stderr));
            }
            Ok(d) => {
                outcome = Err(anyhow::anyhow!("spawn failed ({:?}): {}", d.code, d.stderr));
                break;
            }
            Err(e) => {
                outcome = Err(e);
                break;
            }
        }
    }
    let _ = std::fs::remove_file(&file);
    let out = outcome.with_context(|| {
        format!(
            "could not confirm the lead of {}; inspect agent-fleet ps before retrying",
            s.slug
        )
    })?;
    if !out.is_empty() {
        println!("{out}");
    }
    let state = state_of(ctx).await?;
    let lead = state
        .agents
        .keys()
        .find(|id| id.rsplit('/').next() == Some(name.as_str()))
        .cloned()
        .with_context(|| {
            format!("spawn finished but {name} is not up; run it again, a live lead is reused")
        })?;
    if state.owner_of(&task_id) != Some(lead.as_str()) {
        bail!("{task_id} is not assigned to {lead}; check `agent-fleet ps`");
    }
    println!("{task_id} started on new lead {lead}");
    Ok(())
}

async fn retry<F, Fut>(mut f: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut last = None;
    for attempt in 0..STEP_TRIES {
        if attempt > 0 {
            tokio::time::sleep(STEP_RETRY_DELAY).await;
        }
        match f().await {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
    }
    Err(last.expect("at least one attempt"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;

    const ROOT: &str = "agent:h/s/root";

    fn ev(kind: ActorKind, id: &str, body: Known) -> Event {
        Envelope::new(
            Actor {
                kind,
                id: id.into(),
            },
            "p",
            body,
        )
        .into_event()
    }

    fn up(id: &str) -> Event {
        ev(
            ActorKind::Host,
            "host:h",
            Known::AgentUp(AgentUp {
                agent: id.into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            }),
        )
    }

    fn role(id: &str, level: Level, lead: Option<&str>) -> Event {
        ev(
            ActorKind::Agent,
            id,
            Known::AgentRole(AgentRole {
                agent: id.into(),
                model_role: None,
                level: Some(level),
                lead: lead.map(String::from),
                domain: None,
            }),
        )
    }

    fn requested(id: &str, repo: &str, in_place: bool) -> Event {
        ev(
            ActorKind::Agent,
            ROOT,
            Known::SpawnRequested(Box::new(SpawnRequested {
                name: id.rsplit('/').next().unwrap().into(),
                agent: id.into(),
                host: "h".into(),
                session: "s".into(),
                repo: repo.into(),
                issue: None,
                branch: "b".into(),
                profile: "p".into(),
                model_role: None,
                brief: "b".into(),
                level: Some(Level::DomainLead),
                lead: Some(ROOT.into()),
                worktree: None,
                in_place,
                replaces: None,
                handoff: None,
                expect: None,
                why: "w".into(),
            })),
        )
    }

    fn lead_id(slug: &str, n: &str) -> String {
        format!("agent:h/s/{}-{n}", lead_prefix(slug, "h"))
    }

    fn fold(events: &[Event]) -> State {
        State::fold(events)
    }

    fn find(s: &State, slug: &str) -> Result<Lead> {
        find_lead(s, slug, "h", &lead_prefix(slug, "h"), ROOT)
    }

    fn live(slug: &str, lead: &str, in_place: bool) -> Vec<Event> {
        let id = lead_id(slug, "00000001");
        vec![
            up(ROOT),
            role(ROOT, Level::RootCoordinator, None),
            requested(&id, slug, in_place),
            up(&id),
            role(&id, Level::DomainLead, Some(lead)),
        ]
    }

    #[test]
    fn prefix_separates_projects_and_hosts_and_names_fit() {
        let a = lead_prefix("o/r", "h");
        assert_ne!(a, lead_prefix("o/r2", "h"));
        assert_ne!(a, lead_prefix("o/r", "h2"));
        assert_eq!(a, lead_prefix("o/r", "h"));
        let name = lead_name(&a);
        assert!(
            name.len() <= 32 && spawn::name_problem(&name).is_none(),
            "{name}"
        );
        assert_ne!(lead_name(&a), lead_name(&a));
    }

    #[test]
    fn input_checks_refuse_empty_huge_and_odd_values() {
        assert!(check_input("do it", Some("fast")).is_ok());
        assert!(check_input("", None).is_err());
        assert!(check_input("a\0b", None).is_err());
        assert!(check_input(&"x".repeat(TASK_MAX + 1), None).is_err());
        assert!(check_input("x", Some("  ")).is_err());
        assert!(check_input("x", Some("a\nb")).is_err());
        assert_eq!(title_of("first line\nsecond"), "first line");
        assert_eq!(title_of(&"y".repeat(500)).len(), TITLE_MAX);
    }

    #[test]
    fn a_live_lead_is_reused_and_a_starting_one_is_waited_for() {
        let slug = "o/r";
        let s = fold(&live(slug, ROOT, true));
        assert!(matches!(find(&s, slug).unwrap(), Lead::Live { .. }));
        assert_eq!(find(&fold(&[up(ROOT)]), slug).unwrap(), Lead::None);
        let id = lead_id(slug, "00000002");
        let starting = fold(&[requested(&id, slug, true)]);
        assert_eq!(find(&starting, slug).unwrap(), Lead::Starting);
        let no_role = fold(&[requested(&id, slug, true), up(&id)]);
        assert_eq!(find(&no_role, slug).unwrap(), Lead::Starting);
    }

    #[test]
    fn a_foreign_lead_other_project_host_or_generation_is_not_taken() {
        let slug = "o/r";
        // a lead of another project
        let s = fold(&live("o/other", ROOT, true));
        assert_eq!(find(&s, slug).unwrap(), Lead::None);
        // same name prefix but not spawned in place for this project
        assert_eq!(
            find(&fold(&live(slug, ROOT, false)), slug).unwrap(),
            Lead::None
        );
        // another host
        assert_eq!(
            find_lead(
                &fold(&live(slug, ROOT, true)),
                slug,
                "h2",
                &lead_prefix(slug, "h2"),
                ROOT
            )
            .unwrap(),
            Lead::None
        );
        // a lead that reports to someone else is refused, not duplicated
        let other = fold(&live(slug, "agent:h/s/other", true));
        assert!(find(&other, slug).is_err());
        // a downed lead is not live
        let id = lead_id(slug, "00000001");
        let mut ev_down = live(slug, ROOT, true);
        let req = ev_down[2].id.clone();
        let mut answered = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::SpawnResult(SpawnResult {
                agent: id.clone(),
                ok: true,
                pane: None,
                worktree: None,
                error: None,
                detail: None,
            }),
        );
        answered = answered.re(req);
        ev_down.push(answered.into_event());
        ev_down.push(ev(
            ActorKind::Host,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: id,
                reason: None,
                session: None,
            }),
        ));
        assert_eq!(find(&fold(&ev_down), slug).unwrap(), Lead::None);
    }

    #[test]
    fn the_new_lead_is_spawned_in_place_without_queue_and_keeps_the_caller() {
        let args = spawn_args(
            "local/p",
            "title",
            "pl-1-2",
            "h",
            ROOT,
            Some("fast"),
            Path::new("/b.md"),
        );
        assert_eq!(args[..2], ["spawn", "local/p"]);
        for want in [
            "--in-place",
            "--no-queue",
            "domain-lead",
            "--lead=agent:h/s/root",
            "--name=pl-1-2",
            "--role=fast",
            "--brief=/b.md",
            "--title=title",
        ] {
            assert!(args.iter().any(|a| a == want), "{want}");
        }
        assert!(
            !spawn_args("o/r", "t", "n", "h", ROOT, None, Path::new("/b"))
                .iter()
                .any(|a| a.starts_with("--role"))
        );
        // a task text that looks like a flag stays one value
        assert_eq!(
            tell_args("l", "task:p/x", "--force")[..],
            ["tell", "--", "l", "TASK", "task:p/x", "--force"]
        );
        assert_eq!(
            task_add_args("task:p/x", "t", "l", ROOT)
                .iter()
                .rev()
                .nth(1)
                .unwrap(),
            "--"
        );
    }

    #[test]
    fn the_brief_follows_the_forge_and_never_names_credentials() {
        let local = brief("local/p", ROOT, "task:t/x", "do it");
        assert!(local.contains("--in-place") && local.contains("do not use `gh`"));
        assert!(local.contains("do not run `git init`"));
        let native = brief("gitlab.example/g/s/r", ROOT, "task:t/x", "do it");
        assert!(native.contains("do not use `gh`") && !native.contains("pull requests"));
        let gh = brief("o/r", ROOT, "task:t/x", "do it");
        assert!(gh.contains("`gh` may be used") && !gh.contains("--in-place"));
        for b in [&local, &native, &gh] {
            assert!(b.contains("--level implementer") && b.contains("do it") && b.contains(ROOT));
            assert!(b.contains("Never ask for, print, write down"));
            assert!(!b.to_lowercase().contains("password=") && !b.contains("/.config"));
        }
        assert_eq!(forge_of("local/p"), Forge::Local);
        assert_eq!(forge_of("o/r"), Forge::GitHub);
        assert_eq!(forge_of("gitlab.com/g/r"), Forge::Native);
    }

    #[test]
    fn the_brief_file_is_private_and_never_overwritten() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        let p = write_brief(d.path(), "n", "x").unwrap();
        assert_eq!(
            std::fs::metadata(&p).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(write_brief(d.path(), "n", "y").is_err());
        assert_eq!(std::fs::read_to_string(p).unwrap(), "x");
    }

    #[tokio::test]
    async fn the_route_lock_blocks_a_second_holder_until_released() {
        let d = tempfile::tempdir().unwrap();
        let first = lock(d.path(), "pl-a").await.unwrap();
        let dir = d.path().to_path_buf();
        let second = tokio::spawn(async move { lock(&dir, "pl-a").await.map(drop) });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!second.is_finished());
        // another project does not wait
        lock(d.path(), "pl-b").await.unwrap();
        drop(first);
        second.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn retry_stops_at_the_first_success_and_gives_up_after_the_limit() {
        let n = std::sync::atomic::AtomicU32::new(0);
        retry(|| async {
            if n.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 1 {
                bail!("again")
            }
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 2);
        let m = std::sync::atomic::AtomicU32::new(0);
        let e = retry(|| async {
            m.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            bail!("no")
        })
        .await;
        assert!(e.is_err());
        assert_eq!(m.load(std::sync::atomic::Ordering::SeqCst), STEP_TRIES);
    }
}
