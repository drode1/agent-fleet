use super::*;
use axum::{
    Json, Router,
    extract::{Path as AxumPath, State as AxumState},
    http::StatusCode,
    routing::{get, post},
};
use std::sync::{Arc, Mutex};

const SPAWN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

#[derive(Default)]
struct Server {
    requests: usize,
    queued: Option<String>,
}

async fn prompt(
    AxumState(server): AxumState<Arc<Mutex<Server>>>,
    Json(body): Json<Value>,
) -> StatusCode {
    let mut server = server.lock().unwrap();
    server.requests += 1;
    server.queued = body["id"].as_str().map(str::to_owned);
    // The server accepted the input, but the host cannot know that from this response.
    StatusCode::INTERNAL_SERVER_ERROR
}

async fn inbox() -> Json<Value> {
    Json(json!({"data": []}))
}

async fn missing_message() -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"_tag":"MessageNotFoundError"})),
    )
}

async fn log(AxumPath(id): AxumPath<String>) -> ([(&'static str, &'static str); 1], String) {
    (
        [("content-type", "text/event-stream")],
        format!(
            "data: {}\n\n",
            json!({"type":"log.synced","aggregateID":id,"seq":null})
        ),
    )
}

async fn server() -> (crate::opencode::Oc, Arc<Mutex<Server>>, String) {
    let data = Arc::new(Mutex::new(Server::default()));
    let app = Router::new()
        .route("/api/session/{id}/prompt", post(prompt))
        .route("/api/session/{id}/inbox", get(inbox))
        .route("/api/session/{id}/message/{mid}", get(missing_message))
        .route("/api/experimental/session/{id}/log", get(log))
        .with_state(data.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (crate::opencode::Oc::new(&url, "test", "s"), data, url)
}

#[tokio::test]
async fn server_reposting_the_cancelled_id_would_resurrect_it() {
    let (oc, server, _) = server().await;
    assert!(
        oc.prompt(&session_id(SPAWN), &brief_id(SPAWN), "brief")
            .await
            .is_err()
    );
    server.lock().unwrap().queued = None;
    assert!(
        oc.prompt(&session_id(SPAWN), &brief_id(SPAWN), "brief")
            .await
            .is_err()
    );
    let state = server.lock().unwrap();
    assert_eq!(state.requests, 2);
    assert_eq!(state.queued.as_deref(), Some(brief_id(SPAWN).as_str()));
}

#[tokio::test]
async fn cancelled_input_without_a_durable_event_is_not_resurrected_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (oc, server, url) = server().await;
    submit_brief_once(&oc, dir.path(), SPAWN, "brief")
        .await
        .unwrap();
    {
        let mut state = server.lock().unwrap();
        assert_eq!(state.requests, 1);
        assert_eq!(state.queued.as_deref(), Some(brief_id(SPAWN).as_str()));
        // Rune removes a cancelled inbox item and does not retain a cancellation event.
        state.queued = None;
    }
    let restarted = crate::opencode::Oc::new(&url, "test", "s");
    assert_eq!(
        restarted
            .find_message(&session_id(SPAWN), &brief_id(SPAWN))
            .await
            .unwrap(),
        None,
        "a synchronized but empty server history cannot distinguish cancellation"
    );
    submit_brief_once(&restarted, dir.path(), SPAWN, "brief")
        .await
        .unwrap();
    let state = server.lock().unwrap();
    assert_eq!(state.requests, 1, "restart must not send the input again");
    assert!(
        state.queued.is_none(),
        "the cancelled input must stay absent"
    );
    assert!(
        dir.path()
            .join(format!("spawn-brief-{SPAWN}.intent"))
            .is_file()
    );
}

#[tokio::test]
async fn failed_reservation_never_sends_and_concurrent_attempts_send_only_once() {
    let dir = tempfile::tempdir().unwrap();
    let (oc, server, _) = server().await;
    assert!(
        submit_brief_once(&oc, &dir.path().join("missing"), SPAWN, "brief")
            .await
            .is_err()
    );
    assert_eq!(server.lock().unwrap().requests, 0);
    let (first, second) = tokio::join!(
        submit_brief_once(&oc, dir.path(), SPAWN, "brief"),
        submit_brief_once(&oc, dir.path(), SPAWN, "brief"),
    );
    first.unwrap();
    second.unwrap();
    assert_eq!(server.lock().unwrap().requests, 1);
    let next_spawn = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
    submit_brief_once(&oc, dir.path(), next_spawn, "new brief")
        .await
        .unwrap();
    assert_eq!(
        server.lock().unwrap().requests,
        2,
        "a new spawn remains sendable"
    );
    let interrupted = "01ARZ3NDEKTSV4RRFFQ69G5FAX";
    std::fs::write(
        dir.path().join(format!("spawn-brief-{interrupted}.intent")),
        b"",
    )
    .unwrap();
    submit_brief_once(&oc, dir.path(), interrupted, "brief")
        .await
        .unwrap();
    assert_eq!(
        server.lock().unwrap().requests,
        2,
        "a pre-send crash leaves an ambiguous intent"
    );
}
