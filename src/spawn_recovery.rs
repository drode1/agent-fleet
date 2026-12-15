//! Sequenced completion of successful spawns; commands are not themselves stored.
use super::*;
use crate::event::{Reject, SpawnFollowup, SpawnFollowupEffect};

/// Called under the hub's sequencer lock. The history is in arrival order after the request.
pub(crate) fn materialize(
    state: &State,
    history: &[Event],
    mut command: Envelope<Known>,
) -> std::result::Result<Envelope<Known>, Reject> {
    let conflict = |why: &str| Reject::Conflict(why.into());
    let Known::SpawnFollowup(ref followup) = command.body else {
        return Err(conflict("not a spawn followup"));
    };
    let spawn_id = command
        .re
        .as_deref()
        .ok_or_else(|| conflict("missing spawn"))?;
    let sp = state
        .spawns
        .get(spawn_id)
        .ok_or_else(|| conflict("spawn not found"))?;
    let r = &sp.request;
    if command.actor.id != format!("host:{}", r.host) {
        return Err(Reject::Forbidden(
            "only the spawn host may finish it".into(),
        ));
    }
    let sid = session_id(spawn_id);
    if !sp.result().is_some_and(|result| {
        result.ok && result.agent == r.agent && result.pane.as_deref() == Some(sid.as_str())
    }) {
        return Err(conflict("spawn success is not confirmed for this session"));
    }
    let agent = state
        .agents
        .get(&r.agent)
        .ok_or_else(|| conflict("agent not up yet"))?;
    if agent.host != r.host
        || agent.pane.as_deref() != Some(sid.as_str())
        || agent.session != followup.generation
    {
        return Err(conflict("agent generation changed"));
    }
    // Re-up after a host restart can change session but not life. A different life,
    // including a down followed by reuse of the session ID, must not inherit this spawn.
    let first_up = history.iter().find(|e| {
        matches!(&e.body,
        Body::Known(Known::AgentUp(up)) if up.agent == r.agent
            && up.host == r.host && up.pane.as_deref() == Some(sid.as_str()))
    });
    if first_up.is_none_or(|up| up.id != agent.life) {
        return Err(conflict("spawn's agent incarnation is no longer current"));
    }
    match followup.effect {
        SpawnFollowupEffect::Role => {
            let level = r.level.ok_or_else(|| conflict("spawn requested no role"))?;
            if state.roles.contains_key(&r.agent)
                || history.iter().any(|e| {
                    matches!(&e.body,
                Body::Known(Known::AgentRole(role)) if role.agent == r.agent)
                })
            {
                return Err(conflict("role has already been set or changed"));
            }
            command.body = Known::AgentRole(AgentRole {
                agent: r.agent.clone(),
                level: Some(level),
                lead: spawn_role_lead(r, &sp.by),
                domain: None,
                model_role: followup.model_role.clone(),
            });
            command.re = Some(agent.session.clone());
        }
        SpawnFollowupEffect::Task => {
            if r.replaces.is_some() || followup.model_role.is_some() {
                return Err(conflict("replacement tasks use handoff"));
            }
            let task = spawn_task(r).ok_or_else(|| conflict("spawn requested no task"))?;
            if state
                .tasks
                .get(&task)
                .is_some_and(|t| t.owner_or_last_owner().is_some() || t.state().is_terminal())
                || history.iter().any(|e| {
                    e.task.as_deref() == Some(task.as_str())
                        && matches!(
                            &e.body,
                            Body::Known(
                                Known::TaskAssigned(_)
                                    | Known::TaskUnassigned(_)
                                    | Known::TaskState(_)
                            )
                        )
                })
            {
                return Err(conflict("task has been assigned, released or finished"));
            }
            command.body = Known::TaskAssigned(TaskAssigned {
                agent: r.agent.clone(),
                lead: r
                    .lead
                    .clone()
                    .filter(|lead| is_agent_id(lead))
                    .or_else(|| is_agent_id(&sp.by).then(|| sp.by.clone())),
                expect: r.expect,
            });
            command.project = task_project(&r.repo).to_string();
            command.task = Some(task);
            command.re = None;
        }
    }
    Ok(command)
}

/// Retry from authoritative state; no effect is queued while the hub is unreachable.
pub(super) async fn finish(host: &Host, id: &str, sp: &Spawn) {
    let Ok(state) = host.client.state().await else {
        return;
    };
    let Some(current) = state.spawns.get(id) else {
        return;
    };
    let r = &current.request;
    if r != &sp.request || r.host != host.cfg.host || r.session != host.cfg.session {
        return;
    }
    let sid = session_id(id);
    if !current
        .result()
        .is_some_and(|result| result.ok && result.pane.as_deref() == Some(sid.as_str()))
    {
        return;
    }
    let Some(agent) = state.agents.get(&r.agent) else {
        return;
    };
    if agent.host != r.host
        || agent.pane.as_deref() != Some(sid.as_str())
        || agent.session.is_empty()
    {
        return;
    }
    let generation = agent.session.clone();
    // Unknown metadata is not permission to silently lose the selected model role.
    if r.level.is_some()
        && !state.roles.contains_key(&r.agent)
        && let Ok(Some(session)) = host.cfg.oc.get(&sid).await
        && !session.archived
        && let Some(fleet) = session.fleet.filter(|f| {
            f.instance == host.cfg.oc.instance
                && f.host == r.host
                && f.server == r.session
                && f.agent == r.agent
                && f.spawn.as_deref() == Some(id)
        })
    {
        let e = host
            .presence(Known::SpawnFollowup(SpawnFollowup {
                generation: generation.clone(),
                effect: SpawnFollowupEffect::Role,
                model_role: fleet.role,
            }))
            .re(id);
        if let Err(err) = host.client.write_unspooled(&e).await {
            eprintln!("agent-fleet host: spawn {id}: role followup: {err:#}");
        }
    }
    if r.replaces.is_none()
        && let Some(task) = spawn_task(r)
        && state
            .tasks
            .get(&task)
            .is_none_or(|t| t.owner_or_last_owner().is_none() && !t.state().is_terminal())
    {
        let e = host
            .presence(Known::SpawnFollowup(SpawnFollowup {
                generation,
                effect: SpawnFollowupEffect::Task,
                model_role: None,
            }))
            .re(id);
        if let Err(err) = host.client.write_unspooled(&e).await {
            eprintln!("agent-fleet host: spawn {id}: task followup: {err:#}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::{Hub, Scope};
    use crate::store::Store;

    fn post(
        hub: &mut Hub,
        e: &Envelope<Known>,
    ) -> std::result::Result<crate::hub::Accepted, Reject> {
        hub.submit_as(
            &serde_json::to_value(e).unwrap(),
            &Scope::Shared(Arc::default()),
        )
    }

    fn host(body: Known) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            body,
        )
    }

    fn requester(body: Known) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/lead".into(),
            },
            "p",
            body,
        )
    }

    fn request() -> Envelope<Known> {
        let req: SpawnRequested = serde_json::from_value(json!({
            "name":"a", "agent":"agent:h/s/a", "host":"h", "session":"s",
            "repo":"owner/repo", "issue":1, "branch":"b", "profile":"p",
            "brief":"x", "level":"implementer", "why":"test"
        }))
        .unwrap();
        requester(Known::SpawnRequested(Box::new(req)))
    }

    fn result(id: &str) -> Envelope<Known> {
        host(Known::SpawnResult(SpawnResult {
            agent: "agent:h/s/a".into(),
            ok: true,
            pane: Some(session_id(id)),
            worktree: Some("/w".into()),
            error: None,
            detail: None,
        }))
        .re(id)
    }

    fn up(id: &str) -> Envelope<Known> {
        host(Known::AgentUp(AgentUp {
            agent: "agent:h/s/a".into(),
            host: "h".into(),
            kind: Some("build".into()),
            state: AgentState::Idle,
            pane: Some(session_id(id)),
        }))
    }

    fn command(id: &str, generation: &str, effect: SpawnFollowupEffect) -> Envelope<Known> {
        host(Known::SpawnFollowup(SpawnFollowup {
            generation: generation.into(),
            effect,
            model_role: None,
        }))
        .re(id)
    }

    fn events(db: &Path) -> Vec<Event> {
        Store::open_readonly(db).unwrap().all().unwrap()
    }

    #[test]
    fn late_presence_and_restart_recover_each_effect_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        let mut hub = Hub::new(Store::open(&db).unwrap()).unwrap();
        let req = request();
        post(&mut hub, &req).unwrap();
        post(&mut hub, &result(&req.id)).unwrap();
        let agent_up = up(&req.id);
        let role = command(&req.id, &agent_up.id, SpawnFollowupEffect::Role);
        assert!(matches!(post(&mut hub, &role), Err(Reject::Conflict(_))));
        post(&mut hub, &agent_up).unwrap();
        assert!(!post(&mut hub, &role).unwrap().duplicate);
        // The hub took the write but its response was lost. Retrying even after a restart
        // acknowledges the same event; a new command cannot apply a second role.
        drop(hub);
        let mut hub = Hub::new(Store::open(&db).unwrap()).unwrap();
        assert!(post(&mut hub, &role).unwrap().duplicate);
        assert!(matches!(
            post(
                &mut hub,
                &command(&req.id, &agent_up.id, SpawnFollowupEffect::Role)
            ),
            Err(Reject::Conflict(_))
        ));
        let task = command(&req.id, &agent_up.id, SpawnFollowupEffect::Task);
        assert!(!post(&mut hub, &task).unwrap().duplicate);
        assert!(post(&mut hub, &task).unwrap().duplicate);
        let log = events(&db);
        assert_eq!(
            log.iter()
                .filter(|e| matches!(e.body, Body::Known(Known::AgentRole(_))))
                .count(),
            1
        );
        assert_eq!(
            log.iter()
                .filter(|e| matches!(e.body, Body::Known(Known::TaskAssigned(_))))
                .count(),
            1
        );
        assert!(
            !log.iter()
                .any(|e| matches!(e.body, Body::Known(Known::SpawnFollowup(_))))
        );
        let state = State::fold(&log);
        assert_eq!(state.owner_of("task:repo/1"), Some("agent:h/s/a"));
        assert_eq!(state.roles["agent:h/s/a"].level, Level::Implementer);
    }

    #[tokio::test]
    async fn host_recovers_after_result_before_presence_and_remains_idempotent_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        let req = request();
        let sid = session_id(&req.id);
        fake.oc
            .create(crate::opencode::CreateSession {
                id: sid,
                title: "a".into(),
                directory: "/w".into(),
                agent: Some("build".into()),
                model: None,
                permissions: None,
                fleet: crate::opencode::FleetMeta {
                    instance: "test".into(),
                    host: "h".into(),
                    server: "s".into(),
                    name: "a".into(),
                    agent: "agent:h/s/a".into(),
                    spawn: Some(req.id.clone()),
                    rotated_from: None,
                    run: None,
                    level: Some("implementer".into()),
                    lead: None,
                    role: Some("small".into()),
                },
            })
            .await
            .unwrap();
        let hub = Hub::new(Store::memory().unwrap()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, crate::hub::router(hub, "t".into()))
                .await
                .unwrap()
        });
        let client = crate::client::Client::new(&base, "t".into(), dir.path().join("spool"));
        client.write_unspooled(&req).await.unwrap();
        client.write_unspooled(&result(&req.id)).await.unwrap();
        let cfg = || crate::host::Config {
            host: "h".into(),
            session: "s".into(),
            oc: fake.oc.clone(),
            replica: dir.path().join("replica.db"),
            data_dir: dir.path().into(),
            repos: Vec::new(),
            checkouts: Default::default(),
            config_dir: None,
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        };
        let host = Host::new(cfg(), client.clone(), Store::memory().unwrap());
        let sp = client.state().await.unwrap().spawns[&req.id].clone();
        finish(&host, &req.id, &sp).await;
        assert!(
            !client
                .state()
                .await
                .unwrap()
                .roles
                .contains_key("agent:h/s/a")
        );
        client.write_unspooled(&up(&req.id)).await.unwrap();
        finish(&host, &req.id, &sp).await;
        let state = client.state().await.unwrap();
        assert_eq!(
            state.roles["agent:h/s/a"].model_role.as_deref(),
            Some("small")
        );
        assert_eq!(state.owner_of("task:repo/1"), Some("agent:h/s/a"));
        drop(host);
        let restarted = Host::new(cfg(), client.clone(), Store::memory().unwrap());
        finish(&restarted, &req.id, &sp).await;
        let log = client.all_events().await.unwrap();
        assert_eq!(
            log.iter()
                .filter(|e| matches!(e.body, Body::Known(Known::AgentRole(_))))
                .count(),
            1
        );
        assert_eq!(
            log.iter()
                .filter(|e| matches!(e.body, Body::Known(Known::TaskAssigned(_))))
                .count(),
            1
        );
    }

    #[test]
    fn manual_role_and_removal_after_request_prevent_recovery() {
        let mut hub = Hub::new(Store::memory().unwrap()).unwrap();
        let req = request();
        post(&mut hub, &req).unwrap();
        post(&mut hub, &result(&req.id)).unwrap();
        let agent_up = up(&req.id);
        post(&mut hub, &agent_up).unwrap();
        for level in [Some(Level::DomainLead), None] {
            let role = requester(Known::AgentRole(AgentRole {
                agent: "agent:h/s/a".into(),
                level,
                lead: None,
                model_role: None,
                domain: None,
            }));
            post(&mut hub, &role).unwrap();
            assert!(matches!(
                post(
                    &mut hub,
                    &command(&req.id, &agent_up.id, SpawnFollowupEffect::Role)
                ),
                Err(Reject::Conflict(_))
            ));
        }
        // A role decision must not block an otherwise valid task followup.
        assert!(
            post(
                &mut hub,
                &command(&req.id, &agent_up.id, SpawnFollowupEffect::Task)
            )
            .is_ok()
        );
    }

    #[test]
    fn release_after_lost_response_is_not_undone() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        let mut hub = Hub::new(Store::open(&db).unwrap()).unwrap();
        let req = request();
        post(&mut hub, &req).unwrap();
        post(&mut hub, &result(&req.id)).unwrap();
        let agent_up = up(&req.id);
        post(&mut hub, &agent_up).unwrap();
        let task = command(&req.id, &agent_up.id, SpawnFollowupEffect::Task);
        post(&mut hub, &task).unwrap();
        let release = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "repo",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        )
        .task("task:repo/1")
        .re(&task.id);
        post(&mut hub, &release).unwrap();
        drop(hub);
        let mut hub = Hub::new(Store::open(&db).unwrap()).unwrap();
        assert!(post(&mut hub, &task).unwrap().duplicate);
        assert!(matches!(
            post(
                &mut hub,
                &command(&req.id, &agent_up.id, SpawnFollowupEffect::Task)
            ),
            Err(Reject::Conflict(_))
        ));
        assert_eq!(State::fold(&events(&db)).owner_of("task:repo/1"), None);
    }

    #[test]
    fn completed_or_reassigned_work_is_not_taken_back() {
        for finish in [true, false] {
            let mut hub = Hub::new(Store::memory().unwrap()).unwrap();
            let req = request();
            post(&mut hub, &req).unwrap();
            post(&mut hub, &result(&req.id)).unwrap();
            let agent_up = up(&req.id);
            post(&mut hub, &agent_up).unwrap();
            let initial = requester(Known::TaskAssigned(TaskAssigned {
                agent: "agent:h/s/b".into(),
                lead: None,
                expect: None,
            }))
            .task("task:repo/1");
            post(&mut hub, &initial).unwrap();
            let owner = Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/b".into(),
            };
            let end = if finish {
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                })
            } else {
                Known::TaskUnassigned(TaskUnassigned { reason: None })
            };
            let end = Envelope::new(owner, "repo", end)
                .task("task:repo/1")
                .re(&initial.id);
            post(&mut hub, &end).unwrap();
            if !finish {
                let next = requester(Known::TaskAssigned(TaskAssigned {
                    agent: "agent:h/s/c".into(),
                    lead: None,
                    expect: None,
                }))
                .task("task:repo/1");
                post(&mut hub, &next).unwrap();
            }
            assert!(matches!(
                post(
                    &mut hub,
                    &command(&req.id, &agent_up.id, SpawnFollowupEffect::Task)
                ),
                Err(Reject::Conflict(_))
            ));
        }
    }

    /// A competing release and reclaim lands after the first hub read, before its takeover.
    #[tokio::test]
    async fn handoff_retries_only_the_new_current_attempt() {
        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post as route_post},
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        let mut hub = Hub::new(Store::open(&db).unwrap()).unwrap();
        let old = "agent:h/s/b";
        let new = "agent:h/s/a";
        let task = "task:repo/1";
        let mut original = request();
        let Known::SpawnRequested(ref mut original_body) = original.body else {
            unreachable!()
        };
        original_body.name = "b".into();
        original_body.agent = old.into();
        post(&mut hub, &original).unwrap();
        post(
            &mut hub,
            &host(Known::SpawnResult(SpawnResult {
                agent: old.into(),
                ok: true,
                pane: Some("ses_old".into()),
                worktree: Some("/old".into()),
                error: None,
                detail: None,
            }))
            .re(&original.id),
        )
        .unwrap();
        let mut req = request();
        let Known::SpawnRequested(ref mut body) = req.body else {
            unreachable!()
        };
        body.replaces = Some(old.into());
        post(&mut hub, &req).unwrap();
        let old_actor = Actor {
            kind: ActorKind::Agent,
            id: old.into(),
        };
        let first = Envelope::new(
            old_actor.clone(),
            "repo",
            Known::TaskAssigned(TaskAssigned {
                agent: old.into(),
                lead: None,
                expect: None,
            }),
        )
        .task(task);
        post(&mut hub, &first).unwrap();
        let hub = Arc::new(std::sync::Mutex::new(hub));
        let injected = Arc::new(AtomicBool::new(false));
        let app = Router::new()
            .route(
                "/state",
                get({
                    let db = db.clone();
                    move || {
                        let db = db.clone();
                        async move { Json(State::fold(&events(&db))) }
                    }
                }),
            )
            .route(
                "/events",
                route_post({
                    let hub = hub.clone();
                    let injected = injected.clone();
                    let first_id = first.id.clone();
                    move |Json(raw): Json<Value>| {
                        let hub = hub.clone();
                        let injected = injected.clone();
                        let first_id = first_id.clone();
                        let old_actor = old_actor.clone();
                        async move {
                            let mut hub = hub.lock().unwrap();
                            if raw["type"] == "task.assigned"
                                && raw["data"]["agent"] == new
                                && !injected.swap(true, Ordering::SeqCst)
                            {
                                let release = Envelope::new(
                                    old_actor.clone(),
                                    "repo",
                                    Known::TaskUnassigned(TaskUnassigned { reason: None }),
                                )
                                .task(task)
                                .re(&first_id);
                                post(&mut hub, &release).unwrap();
                                let reclaim = Envelope::new(
                                    old_actor,
                                    "repo",
                                    Known::TaskAssigned(TaskAssigned {
                                        agent: old.into(),
                                        lead: None,
                                        expect: None,
                                    }),
                                )
                                .task(task);
                                post(&mut hub, &reclaim).unwrap();
                            }
                            match hub.submit_as(&raw, &Scope::Shared(Arc::default())) {
                                Ok(result) => (
                                    StatusCode::OK,
                                    Json(json!({"id":result.id,"duplicate":result.duplicate})),
                                ),
                                Err(err) => (
                                    StatusCode::CONFLICT,
                                    Json(json!({"error":format!("{err:?}")})),
                                ),
                            }
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = crate::client::Client::new(&base, "t".into(), dir.path().join("spool"));
        let actor = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let report = crate::handoff::transfer_tasks(&client, &actor, old, new, None)
            .await
            .unwrap();
        assert!(
            injected.load(Ordering::SeqCst),
            "the conflicting takeover was exercised"
        );
        assert_eq!(report.transferred, [task]);
        assert!(report.untransferred.is_empty());
        let log = events(&db);
        let state = State::fold(&log);
        assert_eq!(state.owner_of(task), Some(new));
        let assignments: Vec<_> = log
            .iter()
            .filter(|e| {
                e.task.as_deref() == Some(task)
                    && matches!(e.body, Body::Known(Known::TaskAssigned(_)))
            })
            .collect();
        assert_eq!(
            assignments.len(),
            3,
            "the refused stale attempt was not appended"
        );
        assert_eq!(
            assignments[2].re.as_deref(),
            Some(assignments[1].id.as_str())
        );
    }

    #[test]
    fn replacement_generation_and_reused_session_do_not_inherit_spawn() {
        let mut hub = Hub::new(Store::memory().unwrap()).unwrap();
        let req = request();
        post(&mut hub, &req).unwrap();
        post(&mut hub, &result(&req.id)).unwrap();
        let first = up(&req.id);
        post(&mut hub, &first).unwrap();
        let down = host(Known::AgentDown(AgentDown {
            agent: "agent:h/s/a".into(),
            reason: None,
            session: Some(first.id.clone()),
        }));
        post(&mut hub, &down).unwrap();
        let second = up(&req.id);
        post(&mut hub, &second).unwrap();
        for generation in [&first.id, &second.id] {
            for effect in [SpawnFollowupEffect::Role, SpawnFollowupEffect::Task] {
                assert!(matches!(
                    post(&mut hub, &command(&req.id, generation, effect)),
                    Err(Reject::Conflict(_))
                ));
            }
        }
    }
}
