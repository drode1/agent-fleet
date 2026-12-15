//! An agent incarnation's replacement as one explicit state (#640).
//!
//! The state lives on the spawn record of the agent being replaced, keyed by that spawn's
//! request id, so a later incarnation of the same agent id starts at `None`. `next` is the one
//! transition table: pure, no I/O, no clock. Writers ask it before requesting a replacement,
//! and the fold asks it again so a refused or late event changes nothing.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Who initiated the handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum Why {
    /// The agent's program is out of quota far enough out that the work moves profiles.
    Quota,
    /// The agent is worn out by context compactions and continues in a fresh session.
    Worn,
    /// `agent-fleet handoff` asked for it.
    Manual,
}

/// Where replacing this spawn's agent stands.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Handoff {
    /// No replacement is open or decided.
    #[default]
    None,
    /// The replacement is the `spawn.requested` whose id is `spawn`.
    Requested {
        spawn: String,
        to: String,
        why: Why,
        at: DateTime<Utc>,
    },
    /// The replacement spawn succeeded. `by` is its agent id; `old_closed` turns true when the
    /// replaced incarnation's own pane is down.
    Replaced { by: String, old_closed: bool },
    /// The replacement spawn failed or expired.
    Failed {
        spawn: String,
        why: String,
        at: DateTime<Utc>,
    },
    /// The lead was asked to hand the agent off (`HANDOFF?`). `at` lets a newer compaction's
    /// ask refresh the state while an older one is refused.
    Suggested { at: DateTime<Utc> },
}

/// One fact offered to the table. Ids are event ids: `spawn` is the replacement request's id,
/// never the replaced agent's name.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    Request {
        spawn: String,
        to: String,
        why: Why,
        at: DateTime<Utc>,
    },
    Result {
        spawn: String,
        agent: String,
        ok: bool,
        error: Option<String>,
        at: DateTime<Utc>,
    },
    OldClosed,
    Suggest {
        at: DateTime<Utc>,
    },
}

impl Handoff {
    /// The default is left off the wire, so an untouched record serializes as it did before.
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }
}

/// The transition table. A pair it does not list is refused (`None`) and the state stays.
pub fn next(state: &Handoff, input: &Input) -> Option<Handoff> {
    use Handoff as H;
    use Input as I;
    match (state, input) {
        (H::None | H::Failed { .. }, I::Request { spawn, to, why, at }) => Some(H::Requested {
            spawn: spawn.clone(),
            to: to.clone(),
            why: *why,
            at: *at,
        }),
        // A suggestion is the lead's decision point: only a person asking (the CLI) turns it
        // into a request. The automatic initiators must not quietly overrule it.
        (
            H::Suggested { .. },
            I::Request {
                spawn,
                to,
                why: Why::Manual,
                at,
            },
        ) => Some(H::Requested {
            spawn: spawn.clone(),
            to: to.clone(),
            why: Why::Manual,
            at: *at,
        }),
        (
            H::Requested { spawn: open, .. },
            I::Result {
                spawn,
                agent,
                ok: true,
                ..
            },
        ) if spawn == open => Some(H::Replaced {
            by: agent.clone(),
            old_closed: false,
        }),
        (
            H::Requested { spawn: open, .. },
            I::Result {
                spawn,
                ok: false,
                error,
                at,
                ..
            },
        ) if spawn == open => Some(H::Failed {
            spawn: spawn.clone(),
            why: error.clone().unwrap_or_else(|| "spawn failed".into()),
            at: *at,
        }),
        (
            H::Replaced {
                by,
                old_closed: false,
            },
            I::OldClosed,
        ) => Some(H::Replaced {
            by: by.clone(),
            old_closed: true,
        }),
        // The spawn machine lets one attempt's failure be corrected to up: the replacement
        // exists. Another attempt's result is refused.
        (
            H::Failed { spawn: failed, .. },
            I::Result {
                spawn,
                agent,
                ok: true,
                ..
            },
        ) if spawn == failed => Some(H::Replaced {
            by: agent.clone(),
            old_closed: false,
        }),
        // A direct suggestion (stuck actions off) starts from None; one after a failed
        // automatic handoff starts from Failed. A newer ask refreshes Suggested, so a later
        // compaction is visible while a late older ask is refused.
        (H::None | H::Failed { .. }, I::Suggest { at }) => Some(H::Suggested { at: *at }),
        (H::Suggested { at: since }, I::Suggest { at }) if at > since => {
            Some(H::Suggested { at: *at })
        }
        _ => None,
    }
}

/// Whether `why` may request this incarnation's replacement now: the table asked with a
/// placeholder request id (the guard does not inspect it).
pub fn may_request(state: &Handoff, why: Why) -> bool {
    next(
        state,
        &Input::Request {
            spawn: String::new(),
            to: String::new(),
            why,
            at: Utc::now(),
        },
    )
    .is_some()
}

/// Whether this state names `spawn` as the open replacement request.
pub fn requests(state: &Handoff, spawn: &str) -> bool {
    matches!(state, Handoff::Requested { spawn: open, .. } if open == spawn)
}

/// The authoritative outcome of a task handoff. A nonempty `untransferred` must
/// keep the old session alive, regardless of whether other assignments succeeded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransferReport {
    pub transferred: Vec<String>,
    pub untransferred: Vec<String>,
}

impl TransferReport {
    pub fn complete(&self) -> bool {
        self.untransferred.is_empty()
    }
}

/// Move only open tasks owned by `old`, through the hub's exclusive sequencer.
/// The caller must already have proved the replacement's specific input turn and
/// a durable successful spawn result. An error means the hub could not establish
/// the full result: the caller must leave the old session running.
#[cfg(test)]
pub async fn transfer_tasks(
    client: &crate::client::Client,
    actor: &crate::event::Actor,
    old: &str,
    new: &str,
    lead: Option<&str>,
) -> anyhow::Result<TransferReport> {
    transfer_tasks_with_spawn_task(client, actor, old, new, lead, None).await
}

async fn transfer_tasks_with_spawn_task(
    client: &crate::client::Client,
    actor: &crate::event::Actor,
    old: &str,
    new: &str,
    lead: Option<&str>,
    spawn_task: Option<&str>,
) -> anyhow::Result<TransferReport> {
    use crate::event::{Envelope, Known, TaskAssigned};
    let initial = client.state().await?;
    let tasks: Vec<_> = initial
        .tasks
        .iter()
        .filter(|(id, task)| {
            !task.state().is_terminal()
                && (task.owner() == Some(old)
                    || (spawn_task == Some(id.as_str()) && task.owner().is_none()))
        })
        .map(|(id, task)| {
            (
                id.clone(),
                task.project.clone(),
                task.attempt().map(str::to_owned),
                task.expect,
            )
        })
        .collect();
    let mut report = TransferReport::default();
    if old == new {
        // Coordinator rotation changes the session generation, not the task owner.
        // Read the hub rather than writing a spurious new ownership attempt.
        return Ok(report);
    }
    for (id, project, mut attempt, expect) in tasks {
        let mut moved = false;
        for retry in 0..=1 {
            let mut event = Envelope::new(
                actor.clone(),
                &project,
                Known::TaskAssigned(TaskAssigned {
                    agent: new.to_string(),
                    lead: lead.map(str::to_owned),
                    expect,
                }),
            )
            .task(&id);
            if let Some(a) = &attempt {
                event = event.re(a);
            }
            match client.write_exclusive(&event).await {
                Ok(_) => {
                    // Accepted is not the same as applied by the reducer.
                    let state = client.state().await?;
                    moved = state.tasks.get(&id).is_some_and(|t| {
                        t.state().is_terminal()
                            || (t.owner() == Some(new) && t.attempt() == Some(event.id.as_str()))
                    });
                    break;
                }
                Err(error) => {
                    let conflict = error
                        .downcast_ref::<crate::client::Refused>()
                        .is_some_and(|r| r.status == reqwest::StatusCode::CONFLICT);
                    if !conflict || retry != 0 {
                        break;
                    }
                    let fresh = client.state().await?;
                    let Some(t) = fresh.tasks.get(&id) else { break };
                    if t.state().is_terminal() || t.owner() == Some(new) {
                        moved = true;
                        break;
                    }
                    if t.owner() != Some(old)
                        && !(spawn_task == Some(id.as_str()) && t.owner().is_none())
                    {
                        break;
                    }
                    let next = t.attempt().map(str::to_owned);
                    if next == attempt {
                        break;
                    }
                    attempt = next;
                }
            }
        }
        if moved {
            report.transferred.push(id)
        } else {
            report.untransferred.push(id)
        }
    }
    // Include tasks assigned to the old agent while the transfer was in flight.
    let final_state = client.state().await?;
    for (id, task) in &final_state.tasks {
        if !task.state().is_terminal()
            && task.owner() == Some(old)
            && !report.untransferred.contains(id)
        {
            report.untransferred.push(id.clone());
        }
    }
    report.transferred.sort();
    report.untransferred.sort();
    Ok(report)
}

/// Notify a lead of a partial transfer. Never spool this decision-dependent warning.
pub async fn report_partial(
    client: &crate::client::Client,
    actor: &crate::event::Actor,
    project: &str,
    lead: &str,
    old: &str,
    new: &str,
    report: &TransferReport,
) -> anyhow::Result<()> {
    use crate::event::{Envelope, Known, MsgSent};
    if report.complete() {
        return Ok(());
    }
    let event = Envelope::new(
        actor.clone(),
        project,
        Known::MsgSent(MsgSent {
            to: lead.to_owned(),
            kind: "HANDOFF".into(),
            reference: new.to_owned(),
            text: format!(
                "{old} remains available: tasks not transferred to {new}: {}",
                report.untransferred.join(", ")
            ),
            closes: Vec::new(),
            group: None,
        }),
    );
    client.write_unspooled(&event).await
}

/// Everything needed to complete a spawned replacement without trusting a pane name.
pub struct Completion<'a> {
    pub oc: &'a crate::opencode::Oc,
    pub client: &'a crate::client::Client,
    pub actor: &'a crate::event::Actor,
    pub project: &'a str,
    pub lead: &'a str,
    pub old_agent: &'a str,
    pub old_session: &'a str,
    pub old_generation: &'a str,
    pub new_agent: &'a str,
    pub new_session: &'a str,
    pub new_generation: &'a str,
    /// The replacement's `spawn.requested` event ID.
    pub replacement_spawn: &'a str,
    /// Stable message ID used to brief the replacement.
    pub brief_id: &'a str,
}

fn matches_generation(
    state: &crate::state::State,
    agent: &str,
    generation: &str,
    session: &str,
) -> bool {
    state
        .agents
        .get(agent)
        .is_some_and(|a| a.session == generation && a.pane.as_deref() == Some(session))
}

async fn session_owned(
    oc: &crate::opencode::Oc,
    id: &str,
    agent: &str,
) -> anyhow::Result<crate::opencode::SessionInfo> {
    use anyhow::{Context, bail};
    let session = oc.get(id).await?.context("session missing")?;
    let meta = session
        .fleet
        .as_ref()
        .context("session has no Fleet metadata")?;
    if meta.instance != oc.instance || meta.server != oc.server || meta.agent != agent {
        bail!("session is not owned by the expected Fleet agent and server");
    }
    Ok(session)
}

fn same_identity(
    expected: &crate::opencode::SessionInfo,
    actual: &crate::opencode::SessionInfo,
) -> bool {
    actual.id == expected.id
        && actual.directory == expected.directory
        && actual.agent == expected.agent
        && actual.fleet == expected.fleet
        && actual.permissions == expected.permissions
}

/// Complete handoff only after the caller has durably published `spawn.result ok`.
/// The specific brief's turn and both generations are checked again here, before
/// assignments and immediately before interrupt/archive. Partial transfer is told
/// to the lead and the old session stays open.
pub async fn complete_handoff(c: Completion<'_>) -> anyhow::Result<TransferReport> {
    use anyhow::bail;
    if c.old_session == c.new_session || c.old_agent == c.new_agent {
        bail!(
            "handoff requires distinct agents and sessions; use coordinator rotation for the same identity"
        );
    }
    let old = session_owned(c.oc, c.old_session, c.old_agent).await?;
    let new = session_owned(c.oc, c.new_session, c.new_agent).await?;
    if old.archived
        || new.archived
        || old.directory != new.directory
        || !c.oc.turn_proven(c.new_session, c.brief_id).await?
    {
        bail!("handoff session is archived, the worktree differs or replacement turn is unproven");
    }
    let state = c.client.state().await?;
    let spawned = state.spawns.get(c.replacement_spawn).filter(|sp| {
        sp.request.agent == c.new_agent
            && sp
                .request
                .replaces
                .as_deref()
                .is_some_and(|old| state.replaced_agent(old) == c.old_agent)
            && sp
                .result()
                .is_some_and(|answer| answer.ok && answer.pane.as_deref() == Some(c.new_session))
    });
    let Some(spawned) = spawned else {
        bail!("hub has no matching successful replacement spawn; old session remains open");
    };
    let spawn_task = crate::spawn::spawn_task(&spawned.request);
    let why = spawned.request.why.clone();
    if !matches_generation(&state, c.old_agent, c.old_generation, c.old_session)
        || !matches_generation(&state, c.new_agent, c.new_generation, c.new_session)
    {
        bail!("handoff generation changed; old session remains open");
    }
    let report = transfer_tasks_with_spawn_task(
        c.client,
        c.actor,
        c.old_agent,
        c.new_agent,
        Some(c.lead),
        spawn_task.as_deref(),
    )
    .await?;
    if !report.complete() {
        report_partial(
            c.client,
            c.actor,
            c.project,
            c.lead,
            c.old_agent,
            c.new_agent,
            &report,
        )
        .await
        .map_err(|error| anyhow::anyhow!(
            "tasks not transferred: {}; old session remains open; lead notification failed: {error:#}",
            report.untransferred.join(", ")
        ))?;
        return Ok(report);
    }
    let state = c.client.state().await?;
    if !matches_generation(&state, c.old_agent, c.old_generation, c.old_session)
        || !matches_generation(&state, c.new_agent, c.new_generation, c.new_session)
    {
        bail!("handoff generation changed after transfer; old session remains open");
    }
    let left: Vec<_> = state
        .tasks
        .iter()
        .filter(|(_, t)| !t.state().is_terminal() && t.owner() == Some(c.old_agent))
        .map(|(id, _)| id.clone())
        .collect();
    if !left.is_empty() {
        let report = TransferReport {
            transferred: report.transferred,
            untransferred: left,
        };
        report_partial(
            c.client,
            c.actor,
            c.project,
            c.lead,
            c.old_agent,
            c.new_agent,
            &report,
        )
        .await
        .map_err(|error| anyhow::anyhow!(
            "tasks not transferred: {}; old session remains open; lead notification failed: {error:#}",
            report.untransferred.join(", ")
        ))?;
        return Ok(report);
    }
    let current = session_owned(c.oc, c.old_session, c.old_agent).await?;
    let replacement = session_owned(c.oc, c.new_session, c.new_agent).await?;
    if !same_identity(&old, &current)
        || !same_identity(&new, &replacement)
        || current.archived
        || replacement.archived
        || !c.oc.turn_proven(c.new_session, c.brief_id).await?
    {
        bail!("handoff sessions or turn changed; old session was not touched");
    }
    c.oc.interrupt(c.old_session).await?;
    c.oc.wait_stopped(c.old_session).await.map_err(|e| {
        anyhow::anyhow!(
            "handoff interrupt was sent but old session stop was not confirmed; not archived: {e}"
        )
    })?;
    let stopped = session_owned(c.oc, c.old_session, c.old_agent).await?;
    let replacement = session_owned(c.oc, c.new_session, c.new_agent).await?;
    if !same_identity(&old, &stopped)
        || !same_identity(&new, &replacement)
        || stopped.archived
        || replacement.archived
        || !c.oc.turn_proven(c.new_session, c.brief_id).await?
    {
        bail!(
            "handoff identity, directory, ownership or turn changed after interrupt; old session was not archived"
        );
    }
    let state = c.client.state().await?;
    if !matches_generation(&state, c.old_agent, c.old_generation, c.old_session)
        || !matches_generation(&state, c.new_agent, c.new_generation, c.new_session)
        || state
            .tasks
            .values()
            .any(|task| !task.state().is_terminal() && task.owner() == Some(c.old_agent))
    {
        bail!(
            "handoff generation or task ownership changed after interrupt; old session was not archived"
        );
    }
    if !c.oc.status(c.old_session).await?.stopped() {
        bail!("handoff old session resumed after interrupt; not archived");
    }
    let archive_result = c.oc.archive(c.old_session).await;
    let archived = session_owned(c.oc, c.old_session, c.old_agent)
        .await
        .map_err(|e| {
            anyhow::anyhow!("handoff archive outcome is unknown; cannot verify old session: {e:#}")
        })?;
    let status = c.oc.status(c.old_session).await.map_err(|e| {
        anyhow::anyhow!("handoff archive outcome is unknown; cannot verify old session status: {e}")
    })?;
    if !same_identity(&old, &archived) || !archived.archived || !status.stopped() {
        bail!(
            "handoff archive was not confirmed with the same identity and stopped status; archive response: {archive_result:?}"
        );
    }
    let old_name = c.old_agent.rsplit('/').next().unwrap_or(c.old_agent);
    let new_name = c.new_agent.rsplit('/').next().unwrap_or(c.new_agent);
    let how = match why.strip_prefix(&format!("handoff: {old_name} → ")) {
        Some(rest) => format!(", profile {rest}"),
        None => format!(": {why}"),
    };
    let mut notice = crate::event::Envelope::new(
        c.actor.clone(),
        c.project,
        crate::event::Known::MsgSent(crate::event::MsgSent {
            to: c.lead.to_owned(),
            kind: "HANDOFF".into(),
            reference: new_name.into(),
            text: format!(
                "{old_name} → {new_name}{how}. It took over {old_name}'s work and tasks; send it what was {old_name}'s."
            ),
            closes: Vec::new(),
            group: None,
        }),
    );
    notice.id =
        crate::host::dead_letter_id(&[c.replacement_spawn.into(), "handoff-success".into()]);
    // Archival has already succeeded, so this factual notification may be replayed.
    if let Err(error) = c.client.write(&notice).await {
        eprintln!("agent-fleet host: handoff completed, but lead notification failed: {error:#}");
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::{Handoff, Input, Why, next};
    use chrono::{Duration, Utc};

    #[test]
    fn generation_match_requires_both_up_id_and_session_id() {
        use crate::event::{Actor, ActorKind, AgentState, AgentUp, Envelope, Known};
        let mut state = crate::state::State::default();
        let event = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/worker".into(),
                host: "h".into(),
                kind: Some("opencode".into()),
                state: AgentState::Working,
                pane: Some("ses_current".into()),
            }),
        );
        state.apply(&event.clone().into_event());
        assert!(super::matches_generation(
            &state,
            "agent:h/s/worker",
            &event.id,
            "ses_current"
        ));
        assert!(!super::matches_generation(
            &state,
            "agent:h/s/worker",
            &event.id,
            "ses_other"
        ));
        assert!(!super::matches_generation(
            &state,
            "agent:h/s/worker",
            "stale",
            "ses_current"
        ));
        assert!(!super::matches_generation(
            &state,
            "agent:h/s/other",
            &event.id,
            "ses_current"
        ));
    }

    #[tokio::test]
    async fn conflicting_assignment_leaves_task_untransferred_and_never_spools() {
        use axum::{
            Json, Router,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let mut state = crate::state::State::default();
        let task = crate::state::task_for_test(
            "p",
            "task",
            crate::event::TaskState::Working,
            Some("agent:h/s/old".into()),
            Utc::now(),
        );
        // The test helper uses a placeholder; a wire assignment must be a real ULID.
        let text = serde_json::to_string(&task)
            .unwrap()
            .replace("test-assignment", &ulid::Ulid::new().to_string());
        state
            .tasks
            .insert("task:p/1".into(), serde_json::from_str(&text).unwrap());
        let state = Arc::new(state);
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/state",
                get({
                    let s = state.clone();
                    move || {
                        let s = s.clone();
                        async move { Json((*s).clone()) }
                    }
                }),
            )
            .route(
                "/events",
                post({
                    let n = calls.clone();
                    move || {
                        let n = n.clone();
                        async move {
                            n.fetch_add(1, Ordering::SeqCst);
                            (
                                axum::http::StatusCode::CONFLICT,
                                Json(serde_json::json!({"error":"conflict"})),
                            )
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        let client =
            crate::client::Client::new(&format!("http://{address}"), "tok".into(), spool.clone());
        let actor = crate::event::Actor {
            kind: crate::event::ActorKind::Host,
            id: "host:h".into(),
        };
        let report = super::transfer_tasks(&client, &actor, "agent:h/s/old", "agent:h/s/new", None)
            .await
            .unwrap();
        assert_eq!(report.untransferred, ["task:p/1"]);
        assert!(report.transferred.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!spool.exists() || std::fs::read(&spool).unwrap().is_empty());
        server.abort();
    }

    fn at() -> chrono::DateTime<Utc> {
        Utc::now()
    }

    fn request(spawn: &str, why: Why) -> Input {
        Input::Request {
            spawn: spawn.into(),
            to: "cl".into(),
            why,
            at: at(),
        }
    }

    #[test]
    fn the_table_lists_every_legal_move_and_refuses_the_rest() {
        let t = at();
        let states = [
            Handoff::None,
            Handoff::Requested {
                spawn: "sp1".into(),
                to: "cl".into(),
                why: Why::Quota,
                at: t,
            },
            Handoff::Replaced {
                by: "agent:h/s/n".into(),
                old_closed: false,
            },
            Handoff::Replaced {
                by: "agent:h/s/n".into(),
                old_closed: true,
            },
            Handoff::Failed {
                spawn: "sp1".into(),
                why: "x".into(),
                at: t,
            },
            Handoff::Suggested { at: t },
        ];
        let inputs = [
            request("sp1", Why::Quota),
            request("sp1", Why::Manual),
            Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/n".into(),
                ok: true,
                error: None,
                at: t,
            },
            Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/n".into(),
                ok: false,
                error: Some("x".into()),
                at: t,
            },
            Input::OldClosed,
            Input::Suggest { at: t },
        ];
        let legal = [
            (0, 0),
            (0, 1),
            (4, 0),
            (4, 1),
            (4, 2),
            (5, 1),
            (1, 2),
            (1, 3),
            (2, 4),
            (0, 5),
            (4, 5),
        ];
        for (si, s) in states.iter().enumerate() {
            for (ii, i) in inputs.iter().enumerate() {
                // The manual retry from Suggested is input 0 only when its why is Manual;
                // input 0 here is Quota, so the legal list needs no special case.
                assert_eq!(
                    next(s, i).is_some(),
                    legal.contains(&(si, ii)),
                    "state {si} input {ii}"
                );
            }
        }
    }

    #[test]
    fn a_second_request_while_one_is_open_or_done_is_refused() {
        let first = next(&Handoff::None, &request("sp1", Why::Worn)).unwrap();
        assert!(next(&first, &request("sp2", Why::Quota)).is_none());
        let done = next(
            &first,
            &Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/new".into(),
                ok: true,
                error: None,
                at: at(),
            },
        )
        .unwrap();
        assert!(next(&done, &request("sp2", Why::Manual)).is_none());
    }

    #[test]
    fn a_result_for_another_spawn_is_refused() {
        let open = next(&Handoff::None, &request("sp1", Why::Quota)).unwrap();
        for ok in [true, false] {
            assert!(
                next(
                    &open,
                    &Input::Result {
                        spawn: "sp2".into(),
                        agent: "agent:h/s/new".into(),
                        ok,
                        error: None,
                        at: at(),
                    },
                )
                .is_none()
            );
        }
    }

    #[test]
    fn a_failed_handoff_accepts_a_retry_but_a_suggested_one_only_a_manual_one() {
        let open = next(&Handoff::None, &request("sp1", Why::Worn)).unwrap();
        let failed = next(
            &open,
            &Input::Result {
                spawn: "sp1".into(),
                agent: "agent:h/s/new".into(),
                ok: false,
                error: Some("expired".into()),
                at: at(),
            },
        )
        .unwrap();
        assert!(next(&failed, &request("sp2", Why::Quota)).is_some());

        let suggested = next(&failed, &Input::Suggest { at: at() }).unwrap();
        assert!(next(&suggested, &request("sp2", Why::Quota)).is_none());
        assert!(next(&suggested, &request("sp2", Why::Manual)).is_some());
    }

    #[test]
    fn an_older_suggestion_does_not_refresh_a_newer_one() {
        let now = at();
        let newer = next(&Handoff::None, &Input::Suggest { at: now }).unwrap();
        assert!(
            next(
                &newer,
                &Input::Suggest {
                    at: now - Duration::minutes(1)
                }
            )
            .is_none()
        );
        assert!(
            next(
                &newer,
                &Input::Suggest {
                    at: now + Duration::minutes(1)
                }
            )
            .is_some()
        );
    }
}
