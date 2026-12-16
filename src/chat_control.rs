//! Stop or restart one OpenCode chat. Both act on the exact session the Fleet
//! metadata names and never touch its history.
use crate::opencode::{Oc, OcError, SessionInfo};
use anyhow::{Context, Result, bail};
use serde_json::Value;

const MARKER: &str = "msg_fleetrestart_";

pub async fn control(oc: &Oc, session: &str, agent: &str, restart: bool) -> Result<()> {
    let before = owned(oc, session, agent).await?;
    if restart && restart_pending(oc, session).await? {
        return Ok(());
    }
    if !oc.status(session).await?.stopped() {
        oc.interrupt(session).await?;
        oc.wait_stopped(session)
            .await
            .context("interrupt was sent but the session did not stop")?;
    }
    let after = owned(oc, session, agent).await?;
    if !same(&before, &after) {
        bail!("session {session} changed while stopping; nothing was restarted");
    }
    if !restart {
        return Ok(());
    }
    if !oc.status(session).await?.stopped() {
        bail!("session {session} resumed after interrupt; restart not sent");
    }
    // Same stop boundary, same input ID: a retry after a lost reply is one prompt.
    let recent = oc.recent_messages(session, 50).await?;
    let id = restart_id(session, &recent);
    oc.prompt(session, &id, &restart_text(agent)).await?;
    Ok(())
}

async fn owned(oc: &Oc, session: &str, agent: &str) -> Result<SessionInfo> {
    let found = oc
        .get(session)
        .await?
        .with_context(|| format!("session {session} not found"))?;
    let fleet = found
        .fleet
        .as_ref()
        .with_context(|| format!("session {session} has no Fleet metadata"))?;
    if found.id != session
        || found.archived
        || fleet.instance != oc.instance
        || fleet.server != oc.server
        || fleet.agent != agent
    {
        bail!("session {session} is not the live session of {agent}");
    }
    Ok(found)
}

fn same(a: &SessionInfo, b: &SessionInfo) -> bool {
    a.id == b.id
        && !b.archived
        && a.directory == b.directory
        && a.agent == b.agent
        && a.fleet == b.fleet
}

/// A restart prompt that has been queued or has not been followed by an idle
/// boundary yet is already a restart in progress.
async fn restart_pending(oc: &Oc, session: &str) -> Result<bool, OcError> {
    if oc
        .inbox(session)
        .await?
        .iter()
        .any(|m| m["id"].as_str().is_some_and(|id| id.starts_with(MARKER)))
    {
        return Ok(true);
    }
    for m in oc.recent_messages(session, 50).await? {
        if m["type"] == "idle" {
            return Ok(false);
        }
        if m["id"].as_str().is_some_and(|id| id.starts_with(MARKER)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `recent` is newest first. The newest idle message marks the stop boundary.
fn restart_id(session: &str, recent: &[Value]) -> String {
    let boundary = recent
        .iter()
        .find(|m| m["type"] == "idle")
        .and_then(|m| m["id"].as_str())
        .map(|id| id.strip_prefix("msg_").unwrap_or(id))
        .filter(|id| {
            !id.is_empty()
                && id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        })
        .unwrap_or("none");
    format!("{MARKER}{session}_{boundary}")
}

fn restart_text(agent: &str) -> String {
    format!(
        "Fleet restart for {agent}: you were stopped and restarted by the operator. Keep working \
         in this same session. Read the history and the current repository state, then continue \
         the interrupted task from where it stopped. Do not start over or repeat completed work."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::{Path, State},
        http::StatusCode,
        routing::{get, post},
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct World {
        session: Value,
        active: bool,
        stuck: bool,
        messages: Vec<Value>,
        interrupts: usize,
        prompts: Vec<Value>,
    }
    type Shared = Arc<Mutex<World>>;

    async fn session(State(w): State<Shared>, Path(id): Path<String>) -> Json<Value> {
        let w = w.lock().unwrap();
        assert_eq!(w.session["id"], id);
        Json(json!({"data":w.session}))
    }
    async fn empty() -> Json<Value> {
        Json(json!({"data":[]}))
    }
    async fn active(State(w): State<Shared>) -> Json<Value> {
        let w = w.lock().unwrap();
        let id = w.session["id"].as_str().unwrap();
        Json(json!({"data": if w.active { json!({id: {}}) } else { json!({}) }}))
    }
    async fn messages(State(w): State<Shared>) -> Json<Value> {
        let w = w.lock().unwrap();
        let mut list = w.messages.clone();
        list.reverse();
        Json(json!({"data":list,"cursor":{}}))
    }
    async fn interrupt(State(w): State<Shared>) -> Json<Value> {
        let mut w = w.lock().unwrap();
        w.interrupts += 1;
        if w.active && !w.stuck {
            w.active = false;
            let n = w.messages.len();
            w.messages
                .push(json!({"id":format!("msg_idle{n}"),"type":"idle","outcome":"interrupted"}));
        }
        Json(json!({"interrupted":true}))
    }
    async fn prompt(
        State(w): State<Shared>,
        Json(body): Json<Value>,
    ) -> Result<Json<Value>, StatusCode> {
        let mut w = w.lock().unwrap();
        let id = body["id"].as_str().unwrap().to_owned();
        let sid = w.session["id"].clone();
        if !w.prompts.iter().any(|p| p["id"] == id) {
            w.prompts.push(body.clone());
            w.messages
                .push(json!({"id":id,"sessionID":sid,"type":"user"}));
            w.active = true;
        }
        Ok(Json(json!({"data":{"id":id,"sessionID":sid}})))
    }

    async fn start(active: bool) -> (Oc, Shared, tokio::task::JoinHandle<()>) {
        let world: Shared = Arc::new(Mutex::new(World {
            session: json!({
                "id":"ses_one","agent":"build","location":{"directory":"/repo"},
                "metadata":{"other":1,"fleet":{"instance":"i","server":"local","host":"h",
                    "name":"a","agent":"agent:h/local/a","spawn":null,"run":null,
                    "level":null,"lead":null,"role":null}},
                "time":{}
            }),
            active,
            messages: vec![json!({"id":"msg_old","type":"user"})],
            ..Default::default()
        }));
        let app = Router::new()
            .route("/api/session/active", get(active_h))
            .route("/api/session/{id}", get(session))
            .route("/api/session/{id}/permission", get(empty))
            .route("/api/session/{id}/form", get(empty))
            .route("/api/session/{id}/inbox", get(empty))
            .route("/api/session/{id}/message", get(messages))
            .route("/api/session/{id}/interrupt", post(interrupt))
            .route("/api/session/{id}/prompt", post(prompt))
            .with_state(world.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = Oc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "i",
            "local",
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (oc, world, task)
    }
    use active as active_h;

    #[test]
    fn restart_ids_are_unique_across_chats_without_idle_messages() {
        assert_ne!(restart_id("ses_one", &[]), restart_id("ses_two", &[]));
        let boundary = [json!({"id":"msg_idle_2-3", "type":"idle"})];
        assert_ne!(restart_id("ses_one", &boundary), restart_id("ses_one", &[]));
    }

    #[tokio::test]
    async fn stop_interrupts_a_working_turn_and_keeps_history() {
        let (oc, w, task) = start(true).await;
        control(&oc, "ses_one", "agent:h/local/a", false)
            .await
            .unwrap();
        {
            let w = w.lock().unwrap();
            assert_eq!((w.interrupts, w.active, w.prompts.len()), (1, false, 0));
            assert_eq!(w.messages[0]["id"], "msg_old");
        }
        control(&oc, "ses_one", "agent:h/local/a", false)
            .await
            .unwrap();
        assert_eq!(w.lock().unwrap().interrupts, 1, "idle stop is a no-op");
        task.abort();
    }

    #[tokio::test]
    async fn restart_interrupts_then_prompts_once_in_the_same_session() {
        let (oc, w, task) = start(true).await;
        control(&oc, "ses_one", "agent:h/local/a", true)
            .await
            .unwrap();
        {
            let w = w.lock().unwrap();
            assert_eq!(w.interrupts, 1);
            assert_eq!(w.prompts.len(), 1);
            assert!(w.prompts[0]["id"].as_str().unwrap().starts_with(MARKER));
            assert!(
                w.prompts[0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("agent:h/local/a")
            );
            assert!(w.messages.iter().any(|m| m["id"] == "msg_old"));
            assert_eq!(w.session["id"], "ses_one");
        }
        // The prompt is working and no idle boundary follows it: a repeat is a duplicate.
        control(&oc, "ses_one", "agent:h/local/a", true)
            .await
            .unwrap();
        let w = w.lock().unwrap();
        assert_eq!((w.interrupts, w.prompts.len()), (1, 1));
        task.abort();
    }

    #[tokio::test]
    async fn restart_of_an_idle_session_does_not_interrupt() {
        let (oc, w, task) = start(false).await;
        control(&oc, "ses_one", "agent:h/local/a", true)
            .await
            .unwrap();
        let w = w.lock().unwrap();
        assert_eq!((w.interrupts, w.prompts.len()), (0, 1));
        assert_eq!(w.prompts[0]["id"], "msg_fleetrestart_ses_one_none");
        task.abort();
    }

    #[tokio::test]
    async fn a_new_restart_after_a_finished_one_is_not_suppressed() {
        let (oc, w, task) = start(false).await;
        control(&oc, "ses_one", "agent:h/local/a", true)
            .await
            .unwrap();
        {
            let mut w = w.lock().unwrap();
            w.active = false;
            w.messages
                .push(json!({"id":"msg_idleX","type":"idle","outcome":"succeeded"}));
        }
        control(&oc, "ses_one", "agent:h/local/a", true)
            .await
            .unwrap();
        let w = w.lock().unwrap();
        let ids: Vec<_> = w.prompts.iter().map(|p| p["id"].clone()).collect();
        assert_eq!(
            ids,
            [
                json!("msg_fleetrestart_ses_one_none"),
                json!("msg_fleetrestart_ses_one_idleX")
            ]
        );
        task.abort();
    }

    #[tokio::test]
    async fn wrong_agent_other_fleet_or_archived_session_is_refused_untouched() {
        let (oc, w, task) = start(true).await;
        assert!(
            control(&oc, "ses_one", "agent:h/local/other", true)
                .await
                .is_err()
        );
        let other = Oc::new(oc.endpoint(), "other", "local");
        assert!(
            control(&other, "ses_one", "agent:h/local/a", false)
                .await
                .is_err()
        );
        w.lock().unwrap().session["time"]["archived"] = json!(1);
        assert!(
            control(&oc, "ses_one", "agent:h/local/a", false)
                .await
                .is_err()
        );
        w.lock().unwrap().session["metadata"] = json!({});
        assert!(
            control(&oc, "ses_one", "agent:h/local/a", false)
                .await
                .is_err()
        );
        let w = w.lock().unwrap();
        assert_eq!((w.interrupts, w.prompts.len()), (0, 0));
        task.abort();
    }
}
