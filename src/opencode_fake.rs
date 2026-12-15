//! Controlled in-process V2 server for client tests.
use crate::opencode::{CreateSession, Delivery, FleetMeta, MsgState, Oc, OcError};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Data {
    sessions: HashMap<String, Value>,
    inbox: HashMap<String, Value>,
    inbox_order: Vec<String>,
    messages: HashMap<String, Value>,
    log: Vec<Value>,
    order: Vec<String>,
    active: HashMap<String, Value>,
    permissions: HashMap<String, Vec<Value>>,
    forms: HashMap<String, Vec<Value>>,
    context_usage: HashMap<String, Value>,
    fail_list: bool,
    fail_get: bool,
    fail_status: bool,
    fail_after_enqueue: bool,
    enqueues: usize,
    hidden: HashSet<String>,
    omit_synced: bool,
    watermark: Option<u64>,
    omit_cursor: bool,
    list_barrier: Option<Arc<ListBarrier>>,
}

#[derive(Default)]
pub(crate) struct ListBarrier {
    captured: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl ListBarrier {
    pub async fn captured(&self) {
        self.captured.notified().await;
    }

    pub fn release(&self) {
        self.release.notify_one();
    }
}
type Shared = Arc<Mutex<Data>>;

/// A V2 server whose state can be controlled independently of the host.
#[derive(Clone)]
pub(crate) struct FakeOc {
    pub oc: Oc,
    state: Shared,
}
impl FakeOc {
    pub fn set_context_usage(&self, id: &str, value: Value) {
        self.state
            .lock()
            .unwrap()
            .context_usage
            .insert(id.into(), value);
    }
    pub async fn start(instance: &str, server: &str) -> Self {
        let (base, state) = serve().await;
        Self {
            oc: Oc::new(base, instance, server),
            state,
        }
    }

    pub fn insert_session(&self, id: &str, name: &str, host: &str, server: &str, instance: &str) {
        self.state.lock().unwrap().sessions.insert(
            id.into(),
            json!({
                "id":id, "title":name, "agent":"build", "location":{"directory":"/workspace"},
                "metadata":{"fleet":{"instance":instance,"host":host,"server":server,
                    "name":name,"agent":format!("agent:{host}/{server}/{name}"),
                    "spawn":null,"run":null,"level":null,"lead":null,"role":null}},
                "time":{}
            }),
        );
    }
    pub fn insert_unmanaged(&self, id: &str) {
        self.state.lock().unwrap().sessions.insert(
            id.into(),
            json!({
                "id":id, "title":"unmanaged", "location":{"directory":"/workspace"}, "time":{}
            }),
        );
    }
    pub fn set_active(&self, id: &str, active: bool) {
        let mut d = self.state.lock().unwrap();
        if active {
            d.active.insert(id.into(), json!({}));
        } else {
            d.active.remove(id);
        }
    }
    pub fn set_permission(&self, id: &str, waiting: bool) {
        let mut d = self.state.lock().unwrap();
        if waiting {
            d.permissions
                .insert(id.into(), vec![json!({"id":"permission-1","sessionID":id})]);
        } else {
            d.permissions.remove(id);
        }
    }
    pub fn set_form(&self, id: &str, waiting: bool) {
        let mut d = self.state.lock().unwrap();
        if waiting {
            d.forms
                .insert(id.into(), vec![json!({"id":"form-1","sessionID":id})]);
        } else {
            d.forms.remove(id);
        }
    }
    /// Pause one list after capturing its response, to exercise stale snapshots.
    pub fn pause_next_list(&self) -> Arc<ListBarrier> {
        let barrier = Arc::new(ListBarrier::default());
        self.state.lock().unwrap().list_barrier = Some(barrier.clone());
        barrier
    }

    pub fn fail_list(&self, fail: bool) {
        self.state.lock().unwrap().fail_list = fail;
    }
    pub fn fail_get(&self, fail: bool) {
        self.state.lock().unwrap().fail_get = fail;
    }
    pub fn fail_status(&self, fail: bool) {
        self.state.lock().unwrap().fail_status = fail;
    }
    pub fn fail_after_enqueue(&self, fail: bool) {
        self.state.lock().unwrap().fail_after_enqueue = fail;
    }
    pub fn mark_archived(&self, id: &str) {
        self.state.lock().unwrap().sessions.get_mut(id).unwrap()["time"]["archived"] = json!(100);
    }
    pub fn delete_session(&self, id: &str) {
        self.state.lock().unwrap().sessions.remove(id);
    }
    pub fn hide_session(&self, id: &str) {
        self.state.lock().unwrap().hidden.insert(id.into());
    }
    pub fn forget_input(&self, id: &str) {
        self.state.lock().unwrap().inbox.remove(id);
    }
    pub fn watermark(&self, seq: u64) {
        self.state.lock().unwrap().watermark = Some(seq);
    }
    pub fn omit_synced(&self, omit: bool) {
        self.state.lock().unwrap().omit_synced = omit;
    }
    pub fn omit_cursor(&self, omit: bool) {
        self.state.lock().unwrap().omit_cursor = omit;
    }
    pub fn push_event(&self, id: &str, seq: u64, kind: &str) {
        self.state.lock().unwrap().log.push(json!({"type":kind,"id":format!("evt_{seq}"),"created":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,
            "durable":{"aggregateID":id,"seq":seq},"data":{"sessionID":id}}));
    }
    pub fn push_compaction(&self, id: &str, seq: u64, reason: &str) {
        self.state.lock().unwrap().log.push(json!({"type":"session.compaction.ended","id":format!("evt_{seq}"),
            "created":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,
            "durable":{"aggregateID":id,"seq":seq},"data":{"sessionID":id,"reason":reason}}));
    }
    pub fn enqueues(&self) -> usize {
        self.state.lock().unwrap().enqueues
    }
    pub fn inbox(&self, id: &str) -> Vec<Value> {
        let d = self.state.lock().unwrap();
        d.inbox_order
            .iter()
            .filter_map(|key| d.inbox.get(key))
            .filter(|m| m["sessionID"] == id)
            .cloned()
            .collect()
    }
    /// Move the exact queued input to history, optionally followed by a response.
    pub fn deliver(&self, id: &str, answer: bool) -> bool {
        let mut d = self.state.lock().unwrap();
        let Some(mut item) = d.inbox.remove(id) else {
            return false;
        };
        let session = item["sessionID"].as_str().unwrap_or_default().to_string();
        let kind = if item["type"] == "user" {
            "user"
        } else {
            "synthetic"
        };
        item["type"] = json!(kind);
        d.order.push(id.into());
        d.messages.insert(id.into(), item);
        if answer {
            Self::finish_turn(&mut d, &session);
        }
        true
    }
    pub fn respond(&self, session: &str) {
        Self::finish_turn(&mut self.state.lock().unwrap(), session);
    }
    fn finish_turn(d: &mut Data, session: &str) {
        let answer_id = format!("msg_answer_{}", d.order.len());
        d.order.push(answer_id.clone());
        d.messages.insert(
            answer_id.clone(),
            json!({"id":answer_id,"sessionID":session,"type":"assistant"}),
        );
        // Rune dev-1441 exposes an idle message between independent turns.
        let idle_id = format!("msg_idle_{}", d.order.len());
        d.order.push(idle_id.clone());
        d.messages.insert(
            idle_id.clone(),
            json!({
                "id":idle_id, "sessionID":session, "type":"idle", "outcome":"succeeded"
            }),
        );
    }
}

async fn list(State(state): State<Shared>) -> Result<Json<Value>, StatusCode> {
    let (response, barrier) = {
        let mut d = state.lock().unwrap();
        if d.fail_list {
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        let sessions: Vec<_> = d
            .sessions
            .values()
            .filter(|s| {
                s.pointer("/time/archived").is_none()
                    && !d.hidden.contains(s["id"].as_str().unwrap_or_default())
            })
            .cloned()
            .collect();
        let response = if d.omit_cursor {
            json!({"data":sessions})
        } else {
            json!({"data":sessions, "cursor":{}})
        };
        (response, d.list_barrier.take())
    };
    if let Some(barrier) = barrier {
        barrier.captured.notify_one();
        barrier.release.notified().await;
    }
    Ok(Json(response))
}
async fn active(State(state): State<Shared>) -> Result<Json<Value>, StatusCode> {
    let d = state.lock().unwrap();
    if d.fail_status {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(json!({"data":d.active})))
}
async fn context_usage(
    State(state): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let d = state.lock().unwrap();
    d.context_usage
        .get(&id)
        .cloned()
        .map(|v| Json(json!({"data":v})))
        .ok_or(StatusCode::NOT_FOUND)
}
async fn permission(
    State(state): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let d = state.lock().unwrap();
    if d.fail_status {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(
        json!({"data":d.permissions.get(&id).cloned().unwrap_or_default()}),
    ))
}
async fn form(
    State(state): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let d = state.lock().unwrap();
    if d.fail_status {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(
        json!({"data":d.forms.get(&id).cloned().unwrap_or_default()}),
    ))
}
async fn info() -> Json<Value> {
    Json(json!({"version":"fake-v2","pid":1,"urls":[],"paths":{"tmp":"/tmp"}}))
}
/// A deliberately finite event stream exercises reconnect; durable history is
/// served independently by the session log.
async fn events() -> impl axum::response::IntoResponse {
    (
        [("content-type", "text/event-stream")],
        "data: {\"type\":\"server.connected\"}\n\n",
    )
}
async fn create(State(state): State<Shared>, Json(req): Json<Value>) -> Json<Value> {
    let mut d = state.lock().unwrap();
    let id = req["id"].as_str().unwrap().to_owned();
    let session=d.sessions.entry(id).or_insert_with(||json!({"id":req["id"],"title":req["title"],"location":req["location"],"metadata":req["metadata"],"agent":req["agent"],"model":req["model"],"permissions":req["permissions"],"time":{}})).clone();
    Json(json!({"data":session}))
}
async fn session(
    State(state): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if state.lock().unwrap().fail_get {
        return Err((StatusCode::INTERNAL_SERVER_ERROR, Json(json!({}))));
    }
    if id == "ses_untyped_404" {
        return Err((StatusCode::NOT_FOUND, Json(json!({}))));
    }
    state
        .lock()
        .unwrap()
        .sessions
        .get(&id)
        .cloned()
        .map(|v| Json(json!({"data":v})))
        .ok_or((
            StatusCode::NOT_FOUND,
            Json(json!({"_tag":"SessionNotFoundError"})),
        ))
}
async fn send(
    State(state): State<Shared>,
    Path((id, kind)): Path<(String, String)>,
    Json(req): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let mut d = state.lock().unwrap();
    let mid = req["id"].as_str().unwrap();
    let wire_kind = if kind == "prompt" {
        "user"
    } else {
        kind.as_str()
    };
    if !mid.starts_with("msg_") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(old) = d.inbox.get(mid).or_else(|| d.messages.get(mid)) {
        if old["sessionID"] != id || old["type"] != wire_kind {
            return Err(StatusCode::CONFLICT);
        }
        return Ok(Json(json!({"data":old})));
    }
    let value = json!({"id":mid,"sessionID":id,"type":wire_kind,"delivery":req["delivery"],
        "payload":{"text":req["text"],"description":req["description"]}});
    d.inbox_order.push(mid.into());
    d.inbox.insert(mid.into(), value.clone());
    d.enqueues += 1;
    if d.fail_after_enqueue {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(json!({"data":value})))
}
async fn inbox(State(state): State<Shared>, Path(id): Path<String>) -> Json<Value> {
    let d = state.lock().unwrap();
    Json(
        json!({"data":d.inbox_order.iter().filter_map(|key| d.inbox.get(key))
        .filter(|v| v["sessionID"]==id).collect::<Vec<_>>()}),
    )
}
async fn message(
    State(state): State<Shared>,
    Path((id, mid)): Path<(String, String)>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let d = state.lock().unwrap();
    if !d.sessions.contains_key(&id) {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"_tag":"SessionNotFoundError"})),
        ));
    }
    d.messages
        .get(&mid)
        .filter(|v| v["sessionID"] == id)
        .cloned()
        .map(|v| Json(json!({"data":v})))
        .ok_or((
            StatusCode::NOT_FOUND,
            Json(json!({"_tag":"MessageNotFoundError"})),
        ))
}
async fn messages(State(state): State<Shared>, Path(id): Path<String>) -> Json<Value> {
    let d = state.lock().unwrap();
    let mut items: Vec<&Value> = d
        .order
        .iter()
        .filter_map(|key| d.messages.get(key))
        .filter(|v| v["sessionID"] == id)
        .collect();
    for (key, value) in &d.messages {
        if !d.order.contains(key) && value["sessionID"] == id {
            items.push(value);
        }
    }
    Json(json!({"data":items,"cursor":{}}))
}
async fn log(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> impl axum::response::IntoResponse {
    let d = state.lock().unwrap();
    let mut body = String::new();
    let after = query.get("after").and_then(|n| n.parse::<u64>().ok());
    for event in d.log.iter().filter(|event| {
        event.pointer("/data/sessionID").and_then(Value::as_str) == Some(id.as_str())
            && after.is_none_or(|after| {
                event
                    .pointer("/durable/seq")
                    .and_then(Value::as_u64)
                    .unwrap_or(1)
                    > after
            })
    }) {
        body.push_str(&format!("data: {event}\n\n"));
    }
    if !d.omit_synced {
        let seq = d
            .log
            .iter()
            .filter(|event| {
                event.pointer("/data/sessionID").and_then(Value::as_str) == Some(id.as_str())
            })
            .filter_map(|event| event.pointer("/durable/seq").and_then(Value::as_u64))
            .max();
        body.push_str(&format!(
            "data: {}\n\n",
            json!({"type":"log.synced", "aggregateID":id,"seq":d.watermark.or(seq)})
        ));
    }
    ([("content-type", "text/event-stream")], body)
}
async fn serve() -> (String, Shared) {
    let state = Shared::default();
    let app = Router::new()
        .route("/api/info", get(info))
        .route("/api/event", get(events))
        .route("/api/session", get(list).post(create))
        .route("/api/session/active", get(active))
        .route("/api/session/{id}", get(session))
        .route("/api/session/{id}/{kind}", post(send))
        .route("/api/session/{id}/inbox", get(inbox))
        .route("/api/session/{id}/permission", get(permission))
        .route("/api/session/{id}/form", get(form))
        .route("/api/session/{id}/message/{mid}", get(message))
        .route("/api/session/{id}/message", get(messages))
        .route("/api/experimental/session/{id}/log", get(log))
        .route(
            "/api/experimental/session/{id}/context/usage",
            get(context_usage),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), state)
}
async fn server() -> (Oc, Shared) {
    let (base, state) = serve().await;
    (Oc::new(base, "instance", "local"), state)
}
fn create_request() -> CreateSession {
    CreateSession {
        id: "ses_test".into(),
        title: "agent".into(),
        directory: "/workspace".into(),
        agent: Some("build".into()),
        model: None,
        permissions: None,
        fleet: FleetMeta {
            rotated_from: None,
            instance: "instance".into(),
            host: "host".into(),
            server: "local".into(),
            name: "agent".into(),
            agent: "agent".into(),
            spawn: Some("spawn".into()),
            run: None,
            level: None,
            lead: None,
            role: None,
        },
    }
}
#[tokio::test]
async fn a_failed_execution_is_stopped_only_without_active_turn_or_prompt() {
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    fake.state
        .lock()
        .unwrap()
        .sessions
        .get_mut("ses_a")
        .unwrap()["outcome"] = json!("failed");
    fake.oc.wait_stopped("ses_a").await.unwrap();
    fake.set_active("ses_a", true);
    assert!(!fake.oc.status("ses_a").await.unwrap().stopped());
    fake.set_active("ses_a", false);
    fake.set_form("ses_a", true);
    assert!(!fake.oc.status("ses_a").await.unwrap().stopped());
    fake.set_form("ses_a", false);
    fake.set_permission("ses_a", true);
    assert!(!fake.oc.status("ses_a").await.unwrap().stopped());
    fake.fail_status(true);
    assert!(fake.oc.wait_stopped("ses_a").await.is_err());
}

#[tokio::test]
async fn create_is_idempotent_and_conflicts_on_identity() {
    let (oc, state) = server().await;
    let c = create_request();
    oc.create(c.clone()).await.unwrap();
    oc.create(c.clone()).await.unwrap();
    let mut other = c.clone();
    other.directory = "/other".into();
    assert!(matches!(oc.create(other).await, Err(OcError::Conflict(_))));
    let mut policy = c.clone();
    policy.permissions = Some(json!({"bash": "allow"}));
    assert!(matches!(oc.create(policy).await, Err(OcError::Conflict(_))));
    state.lock().unwrap().sessions.get_mut(&c.id).unwrap()["time"]["archived"] = json!(100);
    assert!(matches!(oc.create(c).await, Err(OcError::Conflict(_))));
}
#[tokio::test]
async fn repeated_turns_use_the_idle_boundary_in_rune_history() {
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    let brief = fake.oc.prompt("ses_a", "brief", "start").await.unwrap();
    assert!(fake.deliver(&brief, true));
    for msg in ["first", "second"] {
        let input = fake
            .oc
            .synthetic("ses_a", msg, "test", "mail", Delivery::Steer)
            .await
            .unwrap();
        assert!(fake.deliver(&input, true));
        assert!(fake.oc.turn_proven("ses_a", &input).await.unwrap());
    }
}

#[tokio::test]
async fn stable_message_id_tracks_queue_and_history() {
    let (oc, state) = server().await;
    oc.create(create_request()).await.unwrap();
    let id = oc
        .synthetic(
            "ses_test",
            "fleet-ring-one-1",
            "read mail",
            "mail",
            Delivery::Queue,
        )
        .await
        .unwrap();
    assert_eq!(id, "msg_fleet-ring-one-1");
    assert_eq!(
        oc.find_message("ses_test", &id).await.unwrap(),
        Some(MsgState::Queued)
    );
    oc.synthetic(
        "ses_test",
        "fleet-ring-one-1",
        "read mail",
        "mail",
        Delivery::Queue,
    )
    .await
    .unwrap();
    {
        let mut d = state.lock().unwrap();
        assert_eq!(d.inbox.len(), 1);
        let item = d.inbox.remove(&id).unwrap();
        d.messages.insert(id.clone(), item);
    }
    assert_eq!(
        oc.find_message("ses_test", &id).await.unwrap(),
        Some(MsgState::Delivered)
    );
}

#[tokio::test]
async fn message_history_alone_does_not_prove_a_turn() {
    let (oc, state) = server().await;
    oc.create(create_request()).await.unwrap();
    let id = oc
        .synthetic("ses_test", "fleet-ring-2", "read", "mail", Delivery::Steer)
        .await
        .unwrap();
    {
        let mut d = state.lock().unwrap();
        let item = d.inbox.remove(&id).unwrap();
        d.messages.insert(id.clone(), item);
    }
    assert!(!oc.turn_proven("ses_test", &id).await.unwrap());
}

#[tokio::test]
async fn cancelled_message_is_not_mistaken_for_delivery_or_missing() {
    let (oc, state) = server().await;
    oc.create(create_request()).await.unwrap();
    let id = oc
        .synthetic(
            "ses_test",
            "fleet-ring-cancel",
            "read",
            "mail",
            Delivery::Queue,
        )
        .await
        .unwrap();
    {
        let mut d = state.lock().unwrap();
        d.inbox.remove(&id);
        d.log
            .push(json!({"type":"session.inbox.cancelled", "data": {
                "sessionID":"ses_other", "inboxID":id
            }}));
    }
    assert_eq!(oc.find_message("ses_test", &id).await.unwrap(), None);
    {
        let mut d = state.lock().unwrap();
        d.log
            .push(json!({"type":"session.inbox.cancelled", "data": {
                "sessionID":"ses_test", "inboxID":id
            }}));
    }
    assert_eq!(
        oc.find_message("ses_test", &id).await.unwrap(),
        Some(MsgState::Cancelled)
    );
}

#[tokio::test]
async fn a_missing_session_is_not_a_missing_input() {
    let (oc, _) = server().await;
    assert!(oc.get("ses_missing").await.unwrap().is_none());
    assert!(matches!(
        oc.find_message("ses_missing", "fleet-ring-one").await,
        Err(OcError::NotTaken(_))
    ));
}

#[tokio::test]
async fn untyped_404_does_not_prove_session_absence() {
    let (oc, _) = server().await;
    assert!(matches!(
        oc.get("ses_untyped_404").await,
        Err(OcError::NotTaken(_))
    ));
}

#[tokio::test]
async fn lost_enqueue_response_is_reconciled_by_the_same_id() {
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    fake.fail_after_enqueue(true);
    assert!(matches!(
        fake.oc
            .synthetic("ses_a", "fleet-ring-1", "read", "mail", Delivery::Queue)
            .await,
        Err(OcError::Unknown(_))
    ));
    assert_eq!(
        fake.oc.find_message("ses_a", "fleet-ring-1").await.unwrap(),
        Some(MsgState::Queued)
    );
    assert_eq!(fake.enqueues(), 1);
    fake.fail_after_enqueue(false);
    let id = fake
        .oc
        .synthetic("ses_a", "fleet-ring-1", "read", "mail", Delivery::Queue)
        .await
        .unwrap();
    assert_eq!(
        fake.enqueues(),
        1,
        "repeating the same ID cannot enqueue again"
    );
    assert!(fake.deliver(&id, false));
    assert!(
        !fake.oc.turn_proven("ses_a", &id).await.unwrap(),
        "delivery alone is not execution"
    );
}

#[tokio::test]
async fn disconnected_event_stream_can_reconnect_and_read_exclusive_log_cursor() {
    use futures_util::StreamExt;
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    fake.push_event("ses_a", 1, "session.execution.started");
    fake.push_event("ses_a", 2, "session.execution.succeeded");
    let mut events = fake.oc.events().await.unwrap();
    assert!(matches!(
        events.next().await,
        Some(Ok(crate::opencode::OcEvent::Connected))
    ));
    assert!(events.next().await.is_none(), "stream ended");
    let mut reconnected = fake.oc.events().await.unwrap();
    assert!(matches!(
        reconnected.next().await,
        Some(Ok(crate::opencode::OcEvent::Connected))
    ));
    let mut log = fake.oc.log("ses_a", Some(1), false).await.unwrap();
    let event = log.next().await.unwrap().unwrap();
    assert_eq!(event["durable"]["seq"], 2);
    let synced = log.next().await.unwrap().unwrap();
    assert_eq!(synced["type"], "log.synced");
    assert_eq!(synced["seq"], 2);
}

#[tokio::test]
async fn initial_history_includes_sequence_zero_once() {
    use futures_util::StreamExt;
    let fake = FakeOc::start("test", "s").await;
    assert_eq!(fake.oc.ping().await.unwrap()["version"], "fake-v2");
    fake.insert_session("ses_a", "a", "h", "s", "test");
    fake.push_event("ses_a", 0, "session.created");
    let mut log = fake.oc.log("ses_a", None, false).await.unwrap();
    assert_eq!(log.next().await.unwrap().unwrap()["durable"]["seq"], 0);
    let mut resumed = fake.oc.log("ses_a", Some(0), false).await.unwrap();
    assert_eq!(resumed.next().await.unwrap().unwrap()["type"], "log.synced");
}

#[tokio::test]
async fn reusing_an_input_id_in_another_session_is_a_conflict() {
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    fake.insert_session("ses_b", "b", "h", "s", "test");
    let id = fake
        .oc
        .synthetic("ses_a", "fleet-ring-one", "a", "mail", Delivery::Queue)
        .await
        .unwrap();
    assert!(matches!(
        fake.oc
            .synthetic("ses_b", "fleet-ring-one", "b", "mail", Delivery::Queue)
            .await,
        Err(OcError::Conflict(_))
    ));
    assert_eq!(fake.inbox("ses_a").len(), 1);
    assert!(fake.inbox("ses_b").is_empty());
    assert!(fake.deliver(&id, true));
    assert!(matches!(
        fake.oc
            .synthetic("ses_b", "fleet-ring-one", "b", "mail", Delivery::Queue)
            .await,
        Err(OcError::Conflict(_))
    ));
}

#[tokio::test]
async fn list_all_includes_other_fleets_servers_and_unmanaged_sessions() {
    let fake = FakeOc::start("our-instance", "local").await;
    fake.insert_session("ses_ours", "a", "h", "local", "our-instance");
    fake.insert_session("ses_foreign", "b", "h", "local", "other-instance");
    fake.insert_session("ses_other_server", "c", "h", "remote", "our-instance");
    fake.insert_unmanaged("ses_unmanaged");
    let mut all: Vec<_> = fake
        .oc
        .list_all()
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.id)
        .collect();
    all.sort();
    assert_eq!(
        all,
        [
            "ses_foreign",
            "ses_other_server",
            "ses_ours",
            "ses_unmanaged"
        ]
    );
    let ours: Vec<_> = fake
        .oc
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert_eq!(ours, ["ses_ours"]);
    fake.omit_cursor(true);
    assert!(
        matches!(fake.oc.list_all().await, Err(OcError::Unknown(_))),
        "a page without cursor cannot prove a complete inventory"
    );
    assert!(matches!(fake.oc.list().await, Err(OcError::Unknown(_))));
}

#[tokio::test]
async fn paused_list_returns_the_captured_snapshot_once() {
    let fake = FakeOc::start("test", "s").await;
    fake.insert_session("ses_a", "a", "h", "s", "test");
    let barrier = fake.pause_next_list();
    let request = tokio::spawn({
        let oc = fake.oc.clone();
        async move { oc.list().await.unwrap() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), barrier.captured())
        .await
        .expect("list captured its snapshot");
    fake.delete_session("ses_a");
    fake.insert_session("ses_b", "b", "h", "s", "test");
    barrier.release();
    let snapshot = request.await.unwrap();
    assert_eq!(
        snapshot.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["ses_a"]
    );
    let current = fake.oc.list().await.unwrap();
    assert_eq!(
        current.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["ses_b"]
    );
}
