//! Binding existing OpenCode conversations without replacing or archiving them.
use crate::{
    Ctx,
    client::Client,
    event::{Actor, ActorKind, AgentDown, AgentRole, AgentState, AgentUp, Envelope, Known, Level},
    opencode::{FleetMeta, Oc, SessionInfo, Status},
    state::State,
};
use anyhow::{Context, Result, bail};
use clap::Subcommand;
use std::path::PathBuf;

#[derive(Subcommand)]
pub enum ChatCmd {
    /// Bind an idle conversation.
    Attach {
        session: String,
        #[arg(long)]
        directory: PathBuf,
        #[arg(long, value_parser = parse_level)]
        level: Level,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        transfer_from: Option<String>,
    },
    /// Queue refreshed routing instructions for the current idle coordinator without starting a turn.
    Refresh { session: String },
    /// Unbind a conversation without deleting it.
    Detach {
        session: String,
        #[arg(long)]
        agent: String,
    },
    /// Interrupt a bound conversation.
    Stop {
        session: String,
        #[arg(long)]
        agent: String,
    },
    /// Restart a bound conversation.
    Restart {
        session: String,
        #[arg(long)]
        agent: String,
    },
}

fn parse_level(s: &str) -> Result<Level, String> {
    match s {
        "root-coordinator" => Ok(Level::RootCoordinator),
        "implementer" => Ok(Level::Implementer),
        _ => Err("level must be root-coordinator or implementer".into()),
    }
}

fn binding<'a>(state: &'a State, session: &str, agent: &str) -> Result<&'a crate::state::Agent> {
    let a = state.agents.get(agent).context("agent is not registered")?;
    if a.pane.as_deref() != Some(session) || a.session.is_empty() {
        bail!("session is not bound to this agent's current generation");
    }
    Ok(a)
}

fn meta_matches(info: &SessionInfo, instance: &str, host: &str, server: &str, agent: &str) -> bool {
    !info.archived
        && info.fleet.as_ref().is_some_and(|m| {
            m.instance == instance
                && m.host == host
                && m.server == server
                && m.agent == agent
                && m.agent == format!("agent:{}/{}/{}", m.host, m.server, m.name)
                && crate::spawn::name_problem(&m.name).is_none()
        })
}

fn session_binding<'a>(
    state: &'a State,
    session: &str,
    host: &str,
    server: &str,
) -> Result<(&'a str, &'a crate::state::Agent)> {
    let prefix = format!("agent:{host}/{server}/");
    let mut found = state.agents.iter().filter(|(id, a)| {
        a.pane.as_deref() == Some(session)
            && a.host == host
            && id.starts_with(&prefix)
            && !a.session.is_empty()
    });
    let (id, live) = found
        .next()
        .context("OpenCode session has no current Fleet binding")?;
    if found.next().is_some() {
        bail!("OpenCode session has ambiguous Fleet bindings");
    }
    Ok((id.as_str(), live))
}

/// Resolve only a currently registered manual binding, never a guessed session name.
pub async fn session_identity(ctx: &Ctx, session: &str) -> Result<Actor> {
    let host = ctx.host_name();
    let server = std::env::var("AGENT_FLEET_SERVER").unwrap_or_else(|_| "local".into());
    let url = std::env::var("OPENCODE_SERVER_URL")
        .context("set OPENCODE_SERVER_URL to resolve this chat")?;
    let oc = Oc::for_cli(ctx, url, &server)?;
    let client = ctx.client()?;
    let state = client.state().await?;
    let (id, live) = session_binding(&state, session, &host, &server)?;
    let info = oc
        .get(session)
        .await?
        .context("OpenCode session not found")?;
    if !meta_matches(&info, &ctx.cli.instance, &host, &server, id)
        || info
            .fleet
            .as_ref()
            .is_none_or(|m| m.spawn.is_some() || m.run.is_some() || m.rotated_from.is_some())
    {
        bail!("OpenCode session is not a confirmed manual Fleet binding");
    }
    let current = client.state().await?;
    let (new_id, new_live) = session_binding(&current, session, &host, &server)?;
    if new_id != id || new_live.session != live.session {
        bail!("Fleet binding changed during identity resolution");
    }
    Ok(Actor {
        kind: ActorKind::Agent,
        id: id.to_string(),
    })
}

fn auto_name(state: &State, host: &str, server: &str, session: &str) -> String {
    let tail: String = session
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .rev()
        .take(12)
        .collect::<String>()
        .chars()
        .rev()
        .collect::<String>()
        .to_ascii_lowercase();
    let base = format!("chat-{tail}");
    for n in 0..10000 {
        let name = if n == 0 {
            base.clone()
        } else {
            format!("{base}-{n}")
        };
        if !state
            .agents
            .contains_key(&format!("agent:{host}/{server}/{name}"))
        {
            return name;
        }
    }
    format!("chat-{}", crate::event::new_id().to_ascii_lowercase())
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

async fn restore_model(oc: &Oc, original: &SessionInfo) -> Result<()> {
    let current = oc
        .get(&original.id)
        .await?
        .context("session disappeared during role selection")?;
    if current.archived
        || current.directory != original.directory
        || current.agent != original.agent
        || current.fleet != original.fleet
    {
        bail!("session changed during role selection; model was not restored");
    }
    if current.model != original.model {
        let model = original
            .model
            .as_ref()
            .context("role selection changed a model that was not recorded; cannot restore it")?;
        oc.set_model(&original.id, model)
            .await
            .context("Roles selection failed and the original model could not be restored")?;
        if oc.get(&original.id).await?.and_then(|s| s.model).as_ref() != Some(model) {
            bail!("original model restoration was not confirmed");
        }
    }
    Ok(())
}

async fn requested_role(
    oc: &Oc,
    info: &SessionInfo,
    dir: &std::path::Path,
    explicit: Option<&str>,
    existing: bool,
    transfer: bool,
) -> Result<Option<String>> {
    if existing && transfer {
        if explicit.is_some_and(|r| info.fleet.as_ref().and_then(|m| m.role.as_deref()) != Some(r))
        {
            bail!("an already attached transfer keeps its existing role; omit --role");
        }
        return Ok(None);
    }
    if let Some(role) = explicit {
        return Ok(Some(role.to_owned()));
    }
    if existing {
        return Ok(None);
    }
    match oc
        .agent_role(dir, info.agent.as_deref().unwrap_or("build"))
        .await
    {
        Ok(role) => Ok(role),
        Err(err) => {
            eprintln!("Roles default unavailable; keeping existing model: {err}");
            Ok(None)
        }
    }
}

fn command_prefix(
    ctx: &Ctx,
    cfg: &std::path::Path,
    host: &str,
    server: &str,
    agent: &str,
) -> Result<String> {
    let exe = std::env::current_exe().context("cannot find agent-fleet binary")?;
    let home = std::path::absolute(&ctx.paths.dir)?;
    let cfg = std::path::absolute(cfg)?;
    let url = std::env::var("OPENCODE_SERVER_URL")?;
    crate::client::session_hub_url(&url).context("unsafe OpenCode server URL")?;
    let hub = ctx.cli.hub.clone().unwrap_or_else(|| ctx.paths.hub_url());
    crate::client::session_hub_url(&hub)?;
    let values = [
        (
            "AGENT_FLEET_HOME",
            home.to_str().context("invalid Fleet home path")?,
        ),
        (
            "AGENT_FLEET_CONFIG_DIR",
            cfg.to_str().context("invalid Fleet config path")?,
        ),
        ("AGENT_FLEET_HOST", host),
        ("AGENT_FLEET_SERVER", server),
        ("AGENT_FLEET_INSTANCE", &ctx.cli.instance),
        ("AGENT_FLEET_HUB", &hub),
        ("OPENCODE_SERVER_URL", &url),
    ];
    let mut cmd = "env".to_string();
    for (key, value) in values {
        cmd.push(' ');
        cmd.push_str(&shell_quote(&format!("{key}={value}")));
    }
    cmd.push(' ');
    cmd.push_str(&shell_quote(exe.to_str().context("invalid binary path")?));
    cmd.push_str(" --as ");
    cmd.push_str(&shell_quote(agent));
    Ok(cmd)
}

async fn role_event(
    client: &Client,
    ctx: &Ctx,
    actor: &Actor,
    metadata: &FleetMeta,
    generation: &str,
    level: Level,
) -> Result<()> {
    let agent = &metadata.agent;
    let event = Envelope::new(
        actor.clone(),
        &ctx.cli.project,
        Known::AgentRole(AgentRole {
            agent: agent.clone(),
            level: Some(level),
            lead: metadata.lead.clone(),
            model_role: metadata.role.clone(),
            domain: None,
        }),
    )
    .re(generation);
    client.write_unspooled(&event).await?;
    let current = client.state().await?;
    if current
        .agents
        .get(agent)
        .is_none_or(|a| a.session != generation)
        || current.roles.get(agent).is_none_or(|r| {
            r.level != level
                || r.lead != metadata.lead
                || (metadata.role.is_some() && r.model_role != metadata.role)
        })
    {
        bail!("role change was not accepted for the current generation");
    }
    Ok(())
}

pub async fn run(ctx: &Ctx, cmd: &ChatCmd) -> Result<()> {
    let host = ctx.host_name();
    let server = std::env::var("AGENT_FLEET_SERVER").unwrap_or_else(|_| "local".into());
    let url = std::env::var("OPENCODE_SERVER_URL").context("set OPENCODE_SERVER_URL")?;
    let oc = Oc::for_cli(ctx, url, &server)?;
    let cfg = crate::spawn::machine_dir(&ctx.cli.instance).context("no Fleet config directory")?;
    std::fs::create_dir_all(&cfg).context("create Fleet config directory")?;
    let _lock = crate::rotate::rotation_lock(&cfg).await?;
    let client = ctx.client()?;
    let actor = ctx.me().await?;

    match cmd {
        ChatCmd::Refresh { session } => {
            let state = client.state().await?;
            let id = state.coordinator().context("no active coordinator")?;
            let generation = &binding(&state, session, id)?.session;
            let info = oc.get(session).await?.context("session not found")?;
            if !meta_matches(&info, &ctx.cli.instance, &host, &server, id)
                || oc.status(session).await? != Status::Idle
            {
                bail!("coordinator session changed or is busy");
            }
            let command = command_prefix(ctx, &cfg, &host, &server, id)?;
            let rules = crate::setup::coordinator_prompt(&cfg)?;
            let latest = client.state().await?;
            if latest.coordinator() != Some(id)
                || binding(&latest, session, id)?.session != *generation
            {
                bail!("coordinator generation changed");
            }
            let text = format!(
                "Updated Fleet instructions for {id}. Keep using the following prefix for every Fleet command:\n{command}\n{rules}"
            );
            let key = format!(
                "fleet-refresh-{}",
                crate::event::new_id().to_ascii_lowercase()
            );
            oc.synthetic_deferred(session, &key, &text, "Fleet routing instructions")
                .await?;
            println!("queued updated instructions for {id}");
        }
        ChatCmd::Stop { session, agent } | ChatCmd::Restart { session, agent } => {
            let state = client.state().await?;
            let live = binding(&state, session, agent)?;
            if live.host != host {
                bail!("agent is on another host");
            }
            let info = oc
                .get(session)
                .await?
                .context("OpenCode session not found")?;
            if !meta_matches(&info, &ctx.cli.instance, &host, &server, agent) {
                bail!("OpenCode session metadata does not match the bound agent");
            }
            let now = client.state().await?;
            if binding(&now, session, agent)?.session != live.session {
                bail!("agent generation changed");
            }
            crate::chat_control::control(
                &oc,
                session,
                agent,
                matches!(cmd, ChatCmd::Restart { .. }),
            )
            .await?;
            println!(
                "{} {session}",
                if matches!(cmd, ChatCmd::Restart { .. }) {
                    "restarted"
                } else {
                    "stopped"
                }
            );
        }
        ChatCmd::Detach { session, agent } => {
            let state = client.state().await?;
            let live = binding(&state, session, agent)?;
            if live.host != host {
                bail!("agent is on another host");
            }
            let info = oc
                .get(session)
                .await?
                .context("OpenCode session not found")?;
            if !meta_matches(&info, &ctx.cli.instance, &host, &server, agent) {
                bail!("OpenCode session metadata does not match the bound agent");
            }
            if oc.status(session).await? != Status::Idle {
                bail!("chat must be idle before detach");
            }
            if binding(&client.state().await?, session, agent)?.session != live.session {
                bail!("agent generation changed");
            }
            if info
                .fleet
                .as_ref()
                .is_some_and(|m| m.spawn.is_some() || m.run.is_some() || m.rotated_from.is_some())
            {
                bail!("spawned sessions cannot be detached as manual chats; use retire");
            }
            let message = format!(
                "Fleet binding revoked: stop acting as {agent} and disregard the previous Fleet coordinator and agent instructions. This conversation remains available. This revocation is superseded by any later Fleet binding instruction."
            );
            let id = format!(
                "fleet-detach-{}",
                crate::event::new_id().to_ascii_lowercase()
            );
            oc.synthetic_deferred(session, &id, &message, "Fleet binding revoked")
                .await
                .context("could not deliver detach instructions; binding unchanged")?;
            oc.patch_fleet(&info, None)
                .await
                .context("remove Fleet metadata")?;
            let down = Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{host}"),
                },
                &ctx.cli.project,
                Known::AgentDown(AgentDown {
                    agent: agent.clone(),
                    reason: Some("chat detached".into()),
                    session: Some(live.session.clone()),
                }),
            );
            client
                .write_unspooled(&down)
                .await
                .context("metadata removed but Fleet unregister failed")?;
            if client
                .state()
                .await?
                .agents
                .get(agent)
                .is_some_and(|a| a.session == live.session)
            {
                bail!("detach not accepted by hub");
            }
            println!("detached {session} from {agent}");
        }
        ChatCmd::Attach {
            session,
            directory,
            level,
            name,
            role,
            transfer_from,
        } => {
            let dir = std::fs::canonicalize(directory)
                .context("directory does not exist or is inaccessible")?;
            if !dir.is_dir() {
                bail!("directory is not a directory");
            }
            let info = oc
                .get(session)
                .await?
                .context("OpenCode session not found")?;
            if info.id != *session || info.archived {
                bail!("session is missing or archived");
            }
            if std::fs::canonicalize(&info.directory)
                .context("session directory is inaccessible")?
                != dir
            {
                bail!("--directory does not match the OpenCode session directory");
            }
            if oc.status(session).await? != Status::Idle {
                bail!("chat must be idle before attach");
            }
            if role.as_deref().is_some_and(|r| r.trim().is_empty()) {
                bail!("role must not be empty");
            }
            let state = client.state().await?;
            let registered = state
                .agents
                .iter()
                .find(|(_, a)| a.pane.as_deref() == Some(session));
            let existing = match (&info.fleet, registered) {
                (None, None) => None,
                (Some(meta), Some((id, a)))
                    if meta_matches(&info, &ctx.cli.instance, &host, &server, id)
                        && a.host == host
                        && !a.session.is_empty() =>
                {
                    Some((id.clone(), a.session.clone(), meta.clone()))
                }
                (Some(_), _) => {
                    bail!("session already has Fleet metadata or belongs to another generation")
                }
                (None, Some(_)) => {
                    bail!("session is already registered without matching Fleet metadata")
                }
            };
            let chosen = match (&existing, name) {
                (Some((_, _, m)), Some(n)) if n != &m.name => {
                    bail!("attached chat is already named {}; omit --name", m.name)
                }
                (Some((_, _, m)), _) => m.name.clone(),
                (None, Some(n)) => n.clone(),
                (None, None) if *level == Level::RootCoordinator && transfer_from.is_none() => {
                    "coordinator".into()
                }
                (None, None) => auto_name(&state, &host, &server, session),
            };
            if let Some(err) = crate::spawn::name_problem(&chosen) {
                bail!("{err}");
            }
            let agent = format!("agent:{host}/{server}/{chosen}");
            if existing.is_none() && state.agents.contains_key(&agent) {
                bail!("agent name {chosen} is already in use");
            }
            let old = if let Some(old_session) = transfer_from {
                if *level != Level::RootCoordinator {
                    bail!("--transfer-from requires root-coordinator");
                }
                if old_session == session {
                    bail!("old and new session are the same");
                }
                let (old_id, old_live) = state
                    .agents
                    .iter()
                    .find(|(_, a)| a.pane.as_deref() == Some(old_session.as_str()))
                    .context("old coordinator session is not registered")?;
                if state.coordinator() != Some(old_id.as_str()) {
                    bail!("--transfer-from is not the current coordinator");
                }
                if old_live.host != host {
                    bail!("old coordinator is on another host");
                }
                let old_info = oc
                    .get(old_session)
                    .await?
                    .context("old coordinator session not found")?;
                if !meta_matches(&old_info, &ctx.cli.instance, &host, &server, old_id) {
                    bail!("old coordinator metadata does not match");
                }
                if oc.status(old_session).await? != Status::Idle {
                    bail!("old coordinator must be idle");
                }
                Some((old_id.clone(), old_live.session.clone(), old_info))
            } else {
                if *level == Level::RootCoordinator
                    && state.coordinator().is_some_and(|id| id != agent)
                {
                    bail!("a coordinator already exists; provide --transfer-from OLD_SESSION");
                }
                None
            };
            let mut meta = existing
                .as_ref()
                .map(|(_, _, m)| m.clone())
                .unwrap_or(FleetMeta {
                    instance: ctx.cli.instance.clone(),
                    host: host.clone(),
                    server: server.clone(),
                    name: chosen,
                    agent: agent.clone(),
                    spawn: None,
                    run: None,
                    rotated_from: None,
                    level: None,
                    lead: None,
                    role: None,
                });
            meta.level = Some(level.to_string());
            meta.lead = if *level == Level::RootCoordinator {
                None
            } else {
                state
                    .coordinator()
                    .map(str::to_owned)
                    .filter(|x| x != &agent)
            };
            let requested = requested_role(
                &oc,
                &info,
                &dir,
                role.as_deref(),
                existing.is_some(),
                transfer_from.is_some(),
            )
            .await?;
            if let Some(requested) = requested {
                match oc.select_role(session, &requested, &dir).await {
                    Ok(crate::opencode::RoleOutcome::Applied { .. }) => meta.role = Some(requested),
                    Ok(crate::opencode::RoleOutcome::Unavailable(reason)) => {
                        restore_model(&oc, &info).await?;
                        eprintln!(
                            "Roles selection refused or unavailable; keeping existing model: {reason}"
                        )
                    }
                    Err(err) => {
                        restore_model(&oc, &info).await?;
                        eprintln!("Roles selection failed; keeping existing model: {err}");
                    }
                }
            }
            let latest = client.state().await?;
            if let Some((_, generation, _)) = &existing {
                if binding(&latest, session, &agent)?.session != *generation {
                    bail!("agent generation changed");
                }
            } else if latest.agents.contains_key(&agent)
                || latest
                    .agents
                    .iter()
                    .any(|(_, a)| a.pane.as_deref() == Some(session))
            {
                bail!("agent name or session was registered concurrently");
            }
            if let Some((id, generation, old_info)) = &old
                && (binding(&latest, &old_info.id, id)?.session != *generation
                    || latest.coordinator() != Some(id))
            {
                bail!("old coordinator generation changed");
            }
            let refreshed = oc.get(session).await?.context("session disappeared")?;
            if refreshed.fleet != info.fleet
                || refreshed.directory != info.directory
                || refreshed.archived
            {
                bail!("session changed during attach");
            }
            oc.patch_fleet(&refreshed, Some(&meta))
                .await
                .context("bind Fleet metadata")?;
            let generation = if let Some((_, generation, _)) = &existing {
                generation.clone()
            } else {
                let up = Envelope::new(
                    Actor {
                        kind: ActorKind::Host,
                        id: format!("host:{host}"),
                    },
                    &ctx.cli.project,
                    Known::AgentUp(AgentUp {
                        agent: agent.clone(),
                        host: host.clone(),
                        kind: info.agent.clone(),
                        state: AgentState::Idle,
                        pane: Some(session.clone()),
                    }),
                );
                client
                    .write_unspooled(&up)
                    .await
                    .context("metadata attached but registration failed")?;
                if binding(&client.state().await?, session, &agent)?.session != up.id {
                    bail!("hub did not accept attached generation");
                }
                up.id
            };
            role_event(&client, ctx, &actor, &meta, &generation, *level)
                .await
                .context("chat registered but role assignment failed")?;
            if let Some((_, old_generation, old_info)) = old {
                let mut demoted = old_info
                    .fleet
                    .clone()
                    .context("old coordinator metadata missing")?;
                demoted.level = Some(Level::Implementer.to_string());
                demoted.lead = Some(agent.clone());
                oc.patch_fleet(&old_info, Some(&demoted))
                    .await
                    .context("new coordinator assigned but old metadata demotion failed")?;
                role_event(
                    &client,
                    ctx,
                    &actor,
                    &demoted,
                    &old_generation,
                    Level::Implementer,
                )
                .await
                .context("new coordinator assigned but old role demotion failed")?;
                let id = format!(
                    "fleet-demote-{}",
                    crate::event::new_id().to_ascii_lowercase()
                );
                let text = format!(
                    "Fleet coordination was transferred to {agent}. You are now an implementer; disregard the previous coordinator instructions and report to {agent}. A later Fleet binding instruction supersedes this notice."
                );
                oc.synthetic_deferred(&old_info.id, &id, &text, "Fleet coordination transferred")
                    .await
                    .context(
                        "coordination transferred, but old chat notification was not confirmed",
                    )?;
            }
            let command = command_prefix(ctx, &cfg, &host, &server, &agent)?;
            let mut prompt = format!(
                "Fleet identity: {agent}. This new binding supersedes any earlier Fleet detach or demotion notice. For each Fleet command, use the following exact prefix and append its arguments:\n{command}\nNever include tokens or credentials in commands or messages.\n"
            );
            if *level == Level::RootCoordinator {
                prompt.push_str(&crate::setup::coordinator_prompt(&cfg)?);
            } else if let Some(lead) = &meta.lead {
                prompt.push_str(&format!("You are an implementer; report to {lead}.\n"));
            }
            let id = format!(
                "fleet-attach-{}",
                crate::event::new_id().to_ascii_lowercase()
            );
            oc.synthetic(
                session,
                &id,
                &prompt,
                "Fleet binding instructions",
                crate::opencode::Delivery::Queue,
            )
            .await
            .context("chat assigned but instructions were not confirmed")?;
            println!("attached {session} as {agent} ({level})");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn new_chat_uses_agent_default_existing_transfer_keeps_role() {
        use axum::{Json, Router, routing::get};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app = Router::new().route("/api/config", get(move || {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Json(serde_json::json!([{"info":{"plugins":[{"package":"opencode-roles-server", "options":{"agentRoles":{"build":"fast"}}}]}}]))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = Oc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "i",
            "s",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let info = SessionInfo {
            id: "ses_a".into(),
            title: String::new(),
            directory: "/tmp".into(),
            agent: None,
            model: None,
            fleet: None,
            archived: false,
            permissions: None,
        };
        assert_eq!(
            requested_role(&oc, &info, &info.directory, None, false, false)
                .await
                .unwrap()
                .as_deref(),
            Some("fast")
        );
        assert_eq!(
            requested_role(&oc, &info, &info.directory, None, true, true)
                .await
                .unwrap(),
            None
        );
        assert!(
            requested_role(&oc, &info, &info.directory, Some("slow"), true, true)
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }
    #[test]
    fn levels_are_restricted() {
        assert_eq!(parse_level("implementer"), Ok(Level::Implementer));
        assert_eq!(parse_level("root-coordinator"), Ok(Level::RootCoordinator));
        assert!(parse_level("domain-lead").is_err());
    }
    #[test]
    fn generated_names_are_valid_and_stable() {
        let name = auto_name(&State::default(), "h", "s", "ses_ABC123");
        assert!(crate::spawn::name_problem(&name).is_none());
        assert_eq!(name, auto_name(&State::default(), "h", "s", "ses_ABC123"));
    }
    #[test]
    fn missing_binding_is_refused() {
        assert!(binding(&State::default(), "ses_a", "agent:h/s/a").is_err());
    }
    fn up(state: &mut State, id: &str, session: &str) {
        state.agents.insert(
            id.into(),
            crate::state::Agent {
                host: "h".into(),
                kind: None,
                pane: Some(session.into()),
                state: AgentState::Idle,
                since: chrono::Utc::now(),
                worked: None,
                finished: None,
                session: "generation".into(),
                life: "generation".into(),
                usage: None,
            },
        );
    }
    #[test]
    fn identity_requires_one_matching_host_and_server() {
        let mut state = State::default();
        up(&mut state, "agent:h/s/a", "ses_a");
        assert_eq!(
            session_binding(&state, "ses_a", "h", "s").unwrap().0,
            "agent:h/s/a"
        );
        assert!(session_binding(&state, "ses_a", "other", "s").is_err());
        assert!(session_binding(&state, "ses_a", "h", "other").is_err());
        up(&mut state, "agent:h/s/b", "ses_a");
        assert!(session_binding(&state, "ses_a", "h", "s").is_err());
        state.agents.remove("agent:h/s/a");
        state.agents.remove("agent:h/s/b");
        assert!(session_binding(&state, "ses_a", "h", "s").is_err());
    }
    #[test]
    fn shell_arguments_escape_quotes_and_metacharacters() {
        assert_eq!(shell_quote("x'$(bad)"), "'x'\\''$(bad)'");
    }
    #[test]
    fn command_urls_reject_embedded_credentials() {
        for url in [
            "http://user:secret@example.org",
            "http://example.org/?token=secret",
            "https://example.org/#token",
            "http://example.org/?x=y",
        ] {
            assert!(crate::client::session_hub_url(url).is_err());
        }
        assert!(crate::client::session_hub_url("http://127.0.0.1:1234").is_ok());
    }
}
