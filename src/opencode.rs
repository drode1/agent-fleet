//! OpenCode V2 client. A successful enqueue is not evidence of execution.
use futures_util::{StreamExt, stream::BoxStream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

pub type SessionId = String;
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FleetMeta {
    pub instance: String,
    pub host: String,
    pub server: String,
    pub name: String,
    pub agent: String,
    pub spawn: Option<String>,
    #[serde(
        rename = "rotatedFrom",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub rotated_from: Option<SessionId>,
    pub run: Option<String>,
    pub level: Option<String>,
    pub lead: Option<String>,
    pub role: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelRef {
    #[serde(rename = "providerID")]
    pub provider: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct SessionInfo {
    pub id: SessionId,
    pub title: String,
    pub directory: PathBuf,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub fleet: Option<FleetMeta>,
    pub archived: bool,
    pub permissions: Option<Value>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Idle,
    Working,
    Blocked(BlockReason),
}
impl Status {
    /// A failed last turn is blocked for dispatch but no execution is active.
    /// status() checks permissions, forms and active execution first.
    pub fn stopped(&self) -> bool {
        matches!(self, Self::Idle | Self::Blocked(BlockReason::Failed(_)))
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockReason {
    Permission,
    Form,
    Failed(String),
}
#[derive(Debug, Clone)]
pub struct CreateSession {
    pub id: SessionId,
    pub title: String,
    pub directory: PathBuf,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub fleet: FleetMeta,
    pub permissions: Option<Value>,
}
#[derive(Debug, Clone, Copy)]
pub enum Delivery {
    Steer,
    Queue,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OcError {
    NotTaken(String),
    Conflict(String),
    Unknown(String),
}
impl std::fmt::Display for OcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotTaken(x) | Self::Conflict(x) | Self::Unknown(x) => f.write_str(x),
        }
    }
}
impl std::error::Error for OcError {}
#[derive(Debug, Clone)]
pub enum OcEvent {
    Connected,
    Created(SessionId),
    Started(SessionId),
    Succeeded(SessionId),
    Failed(SessionId, String),
    Interrupted(SessionId),
    Deleted(SessionId),
    Archived(SessionId),
    PermissionAsked(SessionId, String),
    PermissionReplied(SessionId, String),
    FormCreated(SessionId),
    FormReplied(SessionId),
    RetryScheduled(SessionId),
    CompactionStarted(SessionId),
    CompactionEnded(SessionId),
    InboxDelivered(SessionId, String),
    Reconcile(SessionId),
    Other,
}
#[derive(Debug, Clone)]
pub enum RoleOutcome {
    Applied { model: ModelRef },
    Unavailable(String),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsgState {
    Queued,
    Delivered,
    Cancelled,
}
pub type ServerInfo = Value;
pub type EventStream = BoxStream<'static, Result<OcEvent, OcError>>;
pub type LogStream = BoxStream<'static, Result<Value, OcError>>;

/// Persistent, monotonic session-log positions, separate from the hub cursor.
/// Open once per host and clone this handle; independent handles are not coordinated.
/// Advance only after the corresponding events have been applied durably.
#[derive(Clone)]
pub struct CursorStore {
    path: PathBuf,
    positions: std::sync::Arc<std::sync::Mutex<BTreeMap<String, BTreeMap<String, u64>>>>,
}
impl CursorStore {
    pub fn open(data_dir: &Path) -> Result<Self, OcError> {
        let path = data_dir.join("opencode-cursors.json");
        let positions = match std::fs::read(&path) {
            Ok(data) => serde_json::from_slice(&data)
                .map_err(|e| OcError::Unknown(format!("invalid OpenCode cursors: {e}")))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(OcError::Unknown(format!("read OpenCode cursors: {e}"))),
        };
        Ok(Self {
            path,
            positions: std::sync::Arc::new(std::sync::Mutex::new(positions)),
        })
    }

    pub fn get(&self, server: &str, session: &str) -> Result<Option<u64>, OcError> {
        let positions = self
            .positions
            .lock()
            .map_err(|_| OcError::Unknown("cursor lock poisoned".into()))?;
        Ok(positions.get(server).and_then(|m| m.get(session)).copied())
    }

    pub fn advance(&self, server: &str, session: &str, seq: u64) -> Result<(), OcError> {
        use std::io::Write;
        let mut positions = self
            .positions
            .lock()
            .map_err(|_| OcError::Unknown("cursor lock poisoned".into()))?;
        let current = positions.get(server).and_then(|m| m.get(session)).copied();
        if current.is_some_and(|n| seq <= n) {
            return Ok(());
        }
        let mut next = positions.clone();
        next.entry(server.to_owned())
            .or_default()
            .insert(session.to_owned(), seq);
        let bytes = serde_json::to_vec(&next).map_err(|e| OcError::Unknown(e.to_string()))?;
        let parent = self
            .path
            .parent()
            .ok_or_else(|| OcError::Unknown("cursor path has no parent".into()))?;
        std::fs::create_dir_all(parent).map_err(|e| OcError::Unknown(e.to_string()))?;
        let temporary = parent.join(format!(".opencode-cursors-{}", ulid::Ulid::new()));
        let saved = (|| -> std::io::Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&temporary, &self.path)?;
            Ok(())
        })();
        if let Err(e) = saved {
            let _ = std::fs::remove_file(&temporary);
            return Err(OcError::Unknown(format!("save OpenCode cursors: {e}")));
        }
        *positions = next;
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| OcError::Unknown(format!("sync OpenCode cursor directory: {e}")))?;
        Ok(())
    }
}
#[derive(Clone)]
pub struct Oc {
    client: reqwest::Client,
    password: Option<std::sync::Arc<str>>,
    base: String,
    pub instance: String,
    pub server: String,
}
impl Oc {
    pub fn new(
        base: impl Into<String>,
        instance: impl Into<String>,
        server: impl Into<String>,
    ) -> Self {
        Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("OpenCode HTTP client"),
            password: None,
            base: base.into().trim_end_matches('/').to_string(),
            instance: instance.into(),
            server: server.into(),
        }
    }
    /// Only operators configure this file. It is never sent through session environment.
    pub fn configured(
        base: String,
        instance: String,
        server: impl Into<String>,
    ) -> Result<Self, OcError> {
        let path = std::env::var_os("AGENT_FLEET_OPENCODE_PASSWORD_FILE").map(PathBuf::from);
        Self::new(base, instance, server).with_credentials(path.as_deref())
    }
    /// A session shell has no credential variables. Only reuse a host's private
    /// file reference for the exact local endpoint verified during its startup.
    pub(crate) fn for_cli(ctx: &crate::Ctx, base: String, server: &str) -> Result<Self, OcError> {
        let oc = Self::configured(base, ctx.cli.instance.clone(), server)?;
        if oc.password.is_some() {
            return Ok(oc);
        }
        let Ok(replica) = crate::store::Store::open_readonly(&ctx.paths.replica()) else {
            return Ok(oc);
        };
        oc.with_host_binding(&replica, &ctx.host_name())
    }

    fn with_host_binding(self, replica: &crate::store::Store, host: &str) -> Result<Self, OcError> {
        let key = format!("opencode.auth/{host}/{}", self.server);
        let binding = replica
            .meta(&key)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<(String, String, PathBuf)>(&raw).ok());
        let Some((instance, base, path)) = binding else {
            return Ok(self);
        };
        if instance != self.instance
            || base != self.base
            || !path.is_absolute()
            || !self.base.starts_with("http://127.0.0.1:")
        {
            return Ok(self);
        }
        self.with_credentials(Some(&path))
    }

    fn with_credentials(mut self, path: Option<&Path>) -> Result<Self, OcError> {
        use std::os::unix::fs::PermissionsExt;
        let invalid = || {
            OcError::NotTaken(
                "invalid OpenCode server URL; use a plain HTTP(S) base without credentials".into(),
            )
        };
        let url = reqwest::Url::parse(&self.base).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        let Some(path) = path else { return Ok(self) };
        if url.scheme() == "http"
            && !matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"))
        {
            return Err(OcError::NotTaken(
                "OpenCode password requires loopback HTTP or HTTPS".into(),
            ));
        }
        let bad_file = || {
            OcError::NotTaken("AGENT_FLEET_OPENCODE_PASSWORD_FILE must be a readable private file with a single password".into())
        };
        let file = std::fs::File::open(path).map_err(|_| bad_file())?;
        let info = file.metadata().map_err(|_| bad_file())?;
        if !info.is_file() || info.permissions().mode() & 0o077 != 0 || info.len() > 4096 {
            return Err(bad_file());
        }
        let value = std::io::read_to_string(file).map_err(|_| bad_file())?;
        let password = value.trim_end_matches(['\r', '\n']);
        if password.is_empty() || password.chars().any(char::is_control) {
            return Err(bad_file());
        }
        self.password = Some(password.into());
        Ok(self)
    }
    fn authenticated(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match self.password.as_deref() {
            Some(password) => request.basic_auth("opencode", Some(password)),
            None => request,
        }
    }
    pub(crate) fn endpoint(&self) -> &str {
        &self.base
    }
    pub fn new_session_id() -> SessionId {
        format!("ses_{}", ulid::Ulid::new())
    }
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<Value, OcError> {
        let mut r = self
            .client
            .request(method, format!("{}{}", self.base, path))
            .timeout(Duration::from_secs(30))
            .query(query);
        if let Some(b) = body {
            r = r.json(&b);
        }
        let response = self.authenticated(r).send().await.map_err(|e| {
            if e.is_connect() {
                OcError::NotTaken(e.without_url().to_string())
            } else {
                OcError::Unknown(e.without_url().to_string())
            }
        })?;
        let status = response.status();
        if !status.is_success() {
            let code = response.json::<Value>().await.ok().and_then(|v| {
                v["type"]
                    .as_str()
                    .or_else(|| v["_tag"].as_str())
                    .filter(|x| {
                        matches!(
                            *x,
                            "session_busy"
                                | "rpc.unavailable"
                                | "unknown_role"
                                | "no_model"
                                | "SessionNotFoundError"
                                | "MessageNotFoundError"
                        )
                    })
                    .map(str::to_owned)
            });
            let msg = match code {
                Some(code) => format!("OpenCode HTTP {}: {code}", status.as_u16()),
                None => format!("OpenCode HTTP {}", status.as_u16()),
            };
            return Err(if status.as_u16() == 409 {
                OcError::Conflict(msg)
            } else if status.is_client_error() && status.as_u16() != 408 {
                OcError::NotTaken(msg)
            } else {
                OcError::Unknown(msg)
            });
        }
        if status.as_u16() == 204 {
            return Ok(Value::Null);
        }
        response
            .json()
            .await
            .map_err(|e| OcError::Unknown(e.without_url().to_string()))
    }
    fn path(id: &str, suffix: &str) -> Result<String, OcError> {
        if !id.starts_with("ses_")
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err(OcError::NotTaken("invalid session id".into()));
        }
        Ok(format!("/api/session/{id}{suffix}"))
    }
    fn info(v: &Value) -> Result<SessionInfo, OcError> {
        let field = |p: &str| v.pointer(p).and_then(Value::as_str);
        Ok(SessionInfo {
            id: field("/id")
                .ok_or_else(|| OcError::Unknown("missing session id".into()))?
                .to_string(),
            title: field("/title").unwrap_or("").into(),
            directory: PathBuf::from(
                field("/location/directory")
                    .ok_or_else(|| OcError::Unknown("missing session directory".into()))?,
            ),
            agent: field("/agent").map(str::to_owned),
            model: v
                .get("model")
                .filter(|x| !x.is_null())
                .map(|x| serde_json::from_value(x.clone()))
                .transpose()
                .map_err(|e| OcError::Unknown(e.to_string()))?,
            fleet: v
                .pointer("/metadata/fleet")
                .filter(|x| !x.is_null())
                .map(|x| serde_json::from_value(x.clone()))
                .transpose()
                .map_err(|e| OcError::Unknown(e.to_string()))?,
            archived: v.pointer("/time/archived").is_some_and(|x| !x.is_null()),
            permissions: v.get("permissions").filter(|x| !x.is_null()).cloned(),
        })
    }
    pub async fn ping(&self) -> Result<ServerInfo, OcError> {
        let info = self
            .request(reqwest::Method::GET, "/api/info", &[], None)
            .await?;
        if info["version"].as_str().is_none_or(str::is_empty)
            || !info["urls"].is_array()
            || !info["pid"].is_u64()
            || !info["paths"]["tmp"].is_string()
        {
            return Err(OcError::Unknown(
                "incompatible OpenCode V2 server info".into(),
            ));
        }
        Ok(info)
    }
    /// Current context occupancy for one session, not cumulative provider usage.
    pub async fn context_usage(&self, id: &str) -> Result<Value, OcError> {
        Self::path(id, "")?;
        let response = self
            .request(
                reqwest::Method::GET,
                &format!("/api/experimental/session/{id}/context/usage"),
                &[],
                None,
            )
            .await?;
        let data = response
            .get("data")
            .filter(|v| v.is_object())
            .ok_or_else(|| OcError::Unknown("missing context usage data".into()))?;
        if data["sessionID"].as_str() != Some(id) {
            return Err(OcError::Unknown("context usage session mismatch".into()));
        }
        Ok(data.clone())
    }
    pub async fn list(&self) -> Result<Vec<SessionInfo>, OcError> {
        let mut sessions = self.list_all().await?;
        sessions.retain(|s| {
            s.fleet
                .as_ref()
                .is_some_and(|f| f.instance == self.instance && f.server == self.server)
        });
        Ok(sessions)
    }

    /// A worktree can also be occupied by an unmanaged session or another fleet.
    pub(crate) async fn list_all(&self) -> Result<Vec<SessionInfo>, OcError> {
        self.list_pages(false).await
    }

    /// Archiving a session is not evidence that its last turn has stopped.
    pub(crate) async fn list_all_including_archived(&self) -> Result<Vec<SessionInfo>, OcError> {
        self.list_pages(true).await
    }

    async fn list_pages(&self, include_archived: bool) -> Result<Vec<SessionInfo>, OcError> {
        let mut result = Vec::new();
        let mut cursor = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let q = if let Some(c) = cursor {
                vec![("cursor", c)]
            } else if include_archived {
                Vec::new()
            } else {
                vec![("archived", "false".into())]
            };
            let v = self
                .request(reqwest::Method::GET, "/api/session", &q, None)
                .await?;
            let items = v["data"]
                .as_array()
                .ok_or_else(|| OcError::Unknown("invalid sessions response".into()))?;
            for i in items {
                let s = Self::info(i)?;
                if include_archived || !s.archived {
                    result.push(s)
                }
            }
            let page = v["cursor"]
                .as_object()
                .ok_or_else(|| OcError::Unknown("missing sessions cursor".into()))?;
            match page.get("next") {
                None | Some(Value::Null) => break,
                Some(Value::String(next)) if !next.is_empty() && seen.insert(next.clone()) => {
                    cursor = Some(next.clone());
                }
                _ => {
                    return Err(OcError::Unknown(
                        "invalid or repeated sessions cursor".into(),
                    ));
                }
            }
        }
        Ok(result)
    }
    pub async fn get(&self, id: &str) -> Result<Option<SessionInfo>, OcError> {
        let p = Self::path(id, "")?;
        match self.request(reqwest::Method::GET, &p, &[], None).await {
            Ok(v) => {
                let session = Self::info(&v["data"])?;
                if session.id != id {
                    return Err(OcError::Conflict(
                        "session response identity mismatch".into(),
                    ));
                }
                Ok(Some(session))
            }
            Err(OcError::NotTaken(e)) if e.contains("404: SessionNotFoundError") => Ok(None),
            Err(e) => Err(e),
        }
    }
    pub async fn status(&self, id: &str) -> Result<Status, OcError> {
        let p = Self::path(id, "/permission")?;
        let permissions = self.request(reqwest::Method::GET, &p, &[], None).await?;
        let permissions = permissions["data"]
            .as_array()
            .ok_or_else(|| OcError::Unknown("invalid permission response".into()))?;
        if !permissions.is_empty() {
            return Ok(Status::Blocked(BlockReason::Permission));
        }
        let p = Self::path(id, "/form")?;
        let forms = self.request(reqwest::Method::GET, &p, &[], None).await?;
        let forms = forms["data"]
            .as_array()
            .ok_or_else(|| OcError::Unknown("invalid form response".into()))?;
        if !forms.is_empty() {
            return Ok(Status::Blocked(BlockReason::Form));
        }
        let active = self
            .request(reqwest::Method::GET, "/api/session/active", &[], None)
            .await?;
        let active = active["data"]
            .as_object()
            .ok_or_else(|| OcError::Unknown("invalid active sessions response".into()))?;
        if active.contains_key(id) {
            return Ok(Status::Working);
        }
        let p = Self::path(id, "")?;
        let s = self.request(reqwest::Method::GET, &p, &[], None).await?;
        if s.pointer("/data/id").and_then(Value::as_str) != Some(id) {
            return Err(OcError::Unknown("status response identity mismatch".into()));
        }
        if s.pointer("/data/outcome").and_then(Value::as_str) == Some("failed") {
            return Ok(Status::Blocked(BlockReason::Failed(
                "last execution failed".into(),
            )));
        }
        Ok(Status::Idle)
    }
    pub async fn create(&self, c: CreateSession) -> Result<SessionInfo, OcError> {
        let _ = Self::path(&c.id, "")?;
        let mut b = json!({"id":c.id,"title":c.title,"location":{"directory":c.directory},"metadata":{"fleet":c.fleet}});
        if let Some(a) = &c.agent {
            b["agent"] = json!(a)
        }
        if let Some(m) = &c.model {
            b["model"] = json!(m)
        }
        if let Some(p) = &c.permissions {
            b["permissions"] = p.clone()
        }
        let s = match self
            .request(reqwest::Method::POST, "/api/session", &[], Some(b))
            .await
        {
            Ok(v) => Self::info(&v["data"])?,
            Err(e @ (OcError::Unknown(_) | OcError::Conflict(_))) => match self.get(&c.id).await {
                Ok(Some(existing)) => existing,
                _ => return Err(e),
            },
            Err(e) => return Err(e),
        };
        if s.archived
            || s.id != c.id
            || s.directory != c.directory
            || s.agent != c.agent
            || c.model
                .as_ref()
                .is_some_and(|m| s.model.as_ref() != Some(m))
            || s.fleet.as_ref() != Some(&c.fleet)
            || s.permissions != c.permissions
        {
            return Err(OcError::Conflict("existing session does not match requested identity, location, agent, metadata or permissions".into()));
        }
        Ok(s)
    }
    pub async fn set_env(&self, id: &str, vars: BTreeMap<String, String>) -> Result<(), OcError> {
        self.request(
            reqwest::Method::PUT,
            &Self::path(id, "/environment")?,
            &[],
            Some(json!({"variables":vars})),
        )
        .await
        .map(|_| ())
    }
    async fn snapshot(&self, id: &str) -> Result<(SessionInfo, Value), OcError> {
        let response = self
            .request(reqwest::Method::GET, &Self::path(id, "")?, &[], None)
            .await?;
        let session = Self::info(&response["data"])?;
        if session.id != id {
            return Err(OcError::Conflict(
                "session response identity mismatch".into(),
            ));
        }
        Ok((session, response["data"]["metadata"].clone()))
    }
    /// Sets (Some) or removes (None) metadata.fleet. PATCH replaces the whole metadata
    /// object, so the other plugins' keys are carried over. Compare-and-swap on the
    /// Fleet value: the session must still match expected. Repeating a completed change
    /// succeeds without a write, and a lost reply is verified by reading the session.
    pub async fn patch_fleet(
        &self,
        expected: &SessionInfo,
        fleet: Option<&FleetMeta>,
    ) -> Result<(), OcError> {
        let path = Self::path(&expected.id, "")?;
        if fleet.is_some_and(|f| f.instance != self.instance || f.server != self.server) {
            return Err(OcError::Conflict(
                "Fleet metadata belongs to another instance or server".into(),
            ));
        }
        let same_session = |s: &SessionInfo| {
            s.id == expected.id
                && !s.archived
                && s.directory == expected.directory
                && s.agent == expected.agent
        };
        let (current, metadata) = self.snapshot(&expected.id).await?;
        if !same_session(&current) {
            return Err(OcError::Conflict(
                "session changed before Fleet metadata update".into(),
            ));
        }
        if current
            .fleet
            .as_ref()
            .is_some_and(|f| f.instance != self.instance || f.server != self.server)
        {
            return Err(OcError::Conflict(
                "invalid or foreign Fleet metadata".into(),
            ));
        }
        if current.fleet.as_ref() == fleet {
            return Ok(());
        }
        if current.fleet != expected.fleet {
            return Err(OcError::Conflict(
                "Fleet metadata changed since it was read".into(),
            ));
        }
        let mut next = match metadata.clone() {
            Value::Object(map) => map,
            Value::Null => Default::default(),
            _ => {
                return Err(OcError::Conflict(
                    "session metadata is not an object".into(),
                ));
            }
        };
        match fleet {
            Some(f) => {
                next.insert(
                    "fleet".into(),
                    serde_json::to_value(f).map_err(|e| OcError::Unknown(e.to_string()))?,
                );
            }
            None => {
                next.remove("fleet");
            }
        }
        match self
            .request(
                reqwest::Method::PATCH,
                &path,
                &[],
                Some(json!({"metadata":next})),
            )
            .await
        {
            Ok(_) | Err(OcError::Unknown(_)) => {}
            Err(e) => return Err(e),
        }
        let (after, after_metadata) = self.snapshot(&expected.id).await?;
        let others = |m: &Value| {
            let mut m = m.as_object().cloned().unwrap_or_default();
            m.remove("fleet");
            m
        };
        if same_session(&after)
            && after.fleet.as_ref() == fleet
            && others(&after_metadata) == others(&metadata)
        {
            Ok(())
        } else {
            Err(OcError::Conflict(
                "Fleet metadata update not confirmed".into(),
            ))
        }
    }
    /// Newest history messages first, at most limit.
    pub(crate) async fn recent_messages(
        &self,
        id: &str,
        limit: usize,
    ) -> Result<Vec<Value>, OcError> {
        let q = [("order", "desc".to_owned()), ("limit", limit.to_string())];
        let v = self
            .request(reqwest::Method::GET, &Self::path(id, "/message")?, &q, None)
            .await?;
        let list = v["data"]
            .as_array()
            .ok_or_else(|| OcError::Unknown("invalid messages".into()))?;
        if list
            .iter()
            .any(|m| m.get("sessionID").is_some_and(|x| x != id))
        {
            return Err(OcError::Unknown(
                "history response identity mismatch".into(),
            ));
        }
        Ok(list.clone())
    }
    pub async fn set_model(&self, id: &str, m: &ModelRef) -> Result<(), OcError> {
        self.request(
            reqwest::Method::POST,
            &Self::path(id, "/model")?,
            &[],
            Some(json!({"model":m})),
        )
        .await
        .map(|_| ())
    }
    /// Roles binds agentRoles in its first prompt hook. Resolve that mapping before
    /// setting a profile model: an explicit model suppresses the hook's selection.
    pub async fn agent_role(&self, dir: &Path, agent: &str) -> Result<Option<String>, OcError> {
        let q = [("location[directory]", dir.to_string_lossy().into_owned())];
        let docs = self
            .request(reqwest::Method::GET, "/api/config", &q, None)
            .await?;
        let docs = docs
            .as_array()
            .ok_or_else(|| OcError::Unknown("invalid config response".into()))?;
        Ok(configured_agent_role(docs, agent))
    }

    pub async fn select_role(
        &self,
        id: &str,
        role: &str,
        dir: &Path,
    ) -> Result<RoleOutcome, OcError> {
        let q = [("location[directory]", dir.to_string_lossy().into_owned())];
        let call = || {
            self.request(
                reqwest::Method::POST,
                "/api/rpc/roles.settings/select",
                &q,
                Some(json!({"input":{"sessionID":id,"role":role}})),
            )
        };
        let mut r = call().await;
        // Rune starts location plugins asynchronously on the first RPC. Only
        // dispatch rejection and Roles' pre-apply no_model (catalog still
        // loading) are safe to retry. Never replay an ambiguous selection.
        for delay_ms in [50, 100, 200, 400, 800, 1000] {
            if !matches!(&r, Err(OcError::NotTaken(e)) if e == "OpenCode HTTP 400: rpc.unavailable" || e == "OpenCode HTTP 400: no_model")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            r = call().await;
        }
        if matches!(&r, Err(OcError::NotTaken(e) | OcError::Conflict(e)) if e.contains("session_busy"))
        {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return Ok(RoleOutcome::Unavailable(
                        "session_busy: session did not become idle".into(),
                    ));
                }
                match self.status(id).await {
                    Ok(Status::Idle) => {
                        r = call().await;
                        break;
                    }
                    Ok(_) => {
                        // A stream notification is only a wake-up: status above is authoritative.
                        let wake = self.wait_for(
                            id,
                            |e| {
                                matches!(
                                    e,
                                    OcEvent::Succeeded(_)
                                        | OcEvent::Failed(..)
                                        | OcEvent::Interrupted(_)
                                        | OcEvent::PermissionReplied(..)
                                        | OcEvent::FormReplied(_)
                                )
                            },
                            Duration::from_secs(2),
                        );
                        if tokio::time::timeout_at(deadline, wake)
                            .await
                            .is_ok_and(|r| r.is_err())
                        {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                    }
                    Err(e) => {
                        return Ok(RoleOutcome::Unavailable(format!(
                            "session status unavailable: {e}"
                        )));
                    }
                }
            }
        }
        let result = match r {
            Ok(value) => value,
            Err(OcError::Unknown(_)) => {
                // A lost select response may already have changed the role. Reconcile it,
                // never blindly apply another selection.
                match self
                    .request(
                        reqwest::Method::POST,
                        "/api/rpc/roles.settings/overview",
                        &q,
                        Some(json!({"input":{"sessionID":id}})),
                    )
                    .await
                {
                    Ok(value) => value,
                    Err(e) => {
                        return Ok(RoleOutcome::Unavailable(format!(
                            "role selection unconfirmed: {e}"
                        )));
                    }
                }
            }
            Err(OcError::NotTaken(e) | OcError::Conflict(e)) => {
                return Ok(RoleOutcome::Unavailable(e));
            }
        };
        if result
            .pointer("/output/session/role")
            .and_then(Value::as_str)
            != Some(role)
        {
            return Ok(RoleOutcome::Unavailable(
                "role not confirmed by Roles".into(),
            ));
        }
        let selected = result
            .pointer("/output/session/model")
            .and_then(Value::as_str);
        let session = self
            .get(id)
            .await?
            .filter(|s| s.id == id && !s.archived && s.directory == dir);
        match session.and_then(|s| s.model) {
            Some(model) if selected.is_some_and(|s| s == role_model_ref(&model)) => {
                Ok(RoleOutcome::Applied { model })
            }
            _ => Ok(RoleOutcome::Unavailable(
                "session model does not match Roles".into(),
            )),
        }
    }

    pub async fn prompt(&self, id: &str, msg_id: &str, text: &str) -> Result<String, OcError> {
        self.enqueue(
            id,
            "/prompt",
            json!({"id":wire_message_id(msg_id)?,"text":text}),
        )
        .await
    }
    pub async fn synthetic(
        &self,
        id: &str,
        msg_id: &str,
        text: &str,
        label: &str,
        d: Delivery,
    ) -> Result<String, OcError> {
        self.enqueue(id,"/synthetic",json!({"id":wire_message_id(msg_id)?,"text":text,"description":label,"delivery":match d {Delivery::Steer=>"steer",Delivery::Queue=>"queue"},"resume":true})).await
    }
    /// Queue context for the next turn without starting a turn now.
    pub async fn synthetic_deferred(
        &self,
        id: &str,
        msg_id: &str,
        text: &str,
        label: &str,
    ) -> Result<String, OcError> {
        self.enqueue(
            id,
            "/synthetic",
            json!({"id":wire_message_id(msg_id)?, "text":text,
            "description":label, "delivery":"queue", "resume":false}),
        )
        .await
    }
    async fn enqueue(&self, id: &str, suffix: &str, body: Value) -> Result<String, OcError> {
        let expected = body["id"].as_str().unwrap_or("").to_owned();
        let v = self
            .request(
                reqwest::Method::POST,
                &Self::path(id, suffix)?,
                &[],
                Some(body),
            )
            .await?;
        if v.pointer("/data/id").and_then(Value::as_str) != Some(expected.as_str())
            || v.pointer("/data/sessionID").and_then(Value::as_str) != Some(id)
        {
            return Err(OcError::Unknown(
                "enqueue response identity mismatch".into(),
            ));
        }
        Ok(expected)
    }
    pub async fn find_message(&self, id: &str, msg_id: &str) -> Result<Option<MsgState>, OcError> {
        let wire = wire_message_id(msg_id)?;
        let msg_id = wire.as_str();
        let v = self
            .request(reqwest::Method::GET, &Self::path(id, "/inbox")?, &[], None)
            .await?;
        let inbox = v["data"]
            .as_array()
            .ok_or_else(|| OcError::Unknown("invalid inbox response".into()))?;
        if inbox
            .iter()
            .any(|x| x["id"] == msg_id && x["sessionID"] == id)
        {
            return Ok(Some(MsgState::Queued));
        }
        let p = Self::path(id, &format!("/message/{msg_id}"))?;
        match self.request(reqwest::Method::GET, &p, &[], None).await {
            Ok(v) if v.pointer("/data/id").and_then(Value::as_str) == Some(msg_id) => {
                Ok(Some(MsgState::Delivered))
            }
            Ok(_) => Err(OcError::Unknown("invalid message response".into())),
            Err(OcError::NotTaken(e)) if e.contains("404: MessageNotFoundError") => {
                // An empty inbox is not proof of delivery: cancellation removes an
                // item too. The durable log is the only source for that distinction.
                let mut log = self.log(id, None, false).await?;
                while let Some(event) = log.next().await {
                    let event = event?;
                    if event["type"] == "session.inbox.cancelled"
                        && event.pointer("/data/sessionID").and_then(Value::as_str) == Some(id)
                        && event.pointer("/data/inboxID").and_then(Value::as_str) == Some(msg_id)
                    {
                        return Ok(Some(MsgState::Cancelled));
                    }
                    if event["type"] == "log.synced" {
                        if event["aggregateID"].as_str() != Some(id) {
                            return Err(OcError::Unknown("session log identity mismatch".into()));
                        }
                        return Ok(None);
                    }
                }
                Err(OcError::Unknown(
                    "session log ended before synchronization".into(),
                ))
            }
            Err(e) => Err(e),
        }
    }
    /// Current pending inputs, fetched again after reconnect rather than inferred
    /// from a non-durable event subscription.
    pub async fn inbox(&self, id: &str) -> Result<Vec<Value>, OcError> {
        let v = self
            .request(reqwest::Method::GET, &Self::path(id, "/inbox")?, &[], None)
            .await?;
        v["data"]
            .as_array()
            .cloned()
            .ok_or_else(|| OcError::Unknown("invalid inbox response".into()))
    }
    /// Evidence is scoped to this session and message, never just an active status.
    pub async fn turn_proven(&self, id: &str, msg_id: &str) -> Result<bool, OcError> {
        let wire = wire_message_id(msg_id)?;
        let mut cursor: Option<String> = None;
        let mut visited = std::collections::HashSet::new();
        let mut evidence = TurnEvidence::default();
        loop {
            let q = if let Some(c) = cursor {
                vec![("cursor", c)]
            } else {
                vec![("order", "asc".into()), ("limit", "100".into())]
            };
            let v = self
                .request(reqwest::Method::GET, &Self::path(id, "/message")?, &q, None)
                .await?;
            let list = v["data"]
                .as_array()
                .ok_or_else(|| OcError::Unknown("invalid messages".into()))?;
            for m in list {
                if m.get("sessionID").is_some_and(|session| session != id) {
                    return Err(OcError::Unknown(
                        "history response identity mismatch".into(),
                    ));
                }
                if evidence.observe(m, &wire) {
                    return Ok(true);
                }
            }
            match v.pointer("/cursor/next") {
                None | Some(Value::Null) => break,
                Some(Value::String(next)) if !next.is_empty() && visited.insert(next.clone()) => {
                    cursor = Some(next.clone());
                }
                _ => {
                    return Err(OcError::Unknown(
                        "invalid or repeated messages cursor".into(),
                    ));
                }
            }
        }
        Ok(false)
    }
    /// A successful interrupt is acceptance, not proof that work has ended.
    pub async fn wait_stopped(&self, id: &str) -> Result<(), OcError> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if self.status(id).await?.stopped() {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .map_err(|_| OcError::Unknown("session did not stop within 30s".into()))?
    }
    pub async fn interrupt(&self, id: &str) -> Result<(), OcError> {
        self.request(
            reqwest::Method::POST,
            &Self::path(id, "/interrupt")?,
            &[],
            None,
        )
        .await
        .map(|_| ())
    }
    pub async fn archive(&self, id: &str) -> Result<(), OcError> {
        self.request(
            reqwest::Method::PATCH,
            &Self::path(id, "")?,
            &[],
            Some(json!({"archived":true})),
        )
        .await
        .map(|_| ())
    }
    /// PATCH replaces metadata. Keep the other plugins' keys and verify a lost reply
    /// by reading the same session, never by selecting the role a second time.
    pub async fn record_role(&self, expected: &SessionInfo, role: &str) -> Result<(), OcError> {
        let path = Self::path(&expected.id, "")?;
        let response = self.request(reqwest::Method::GET, &path, &[], None).await?;
        let current = Self::info(&response["data"])?;
        let mut fleet = current
            .fleet
            .ok_or_else(|| OcError::Conflict("missing Fleet binding".into()))?;
        if current.id != expected.id
            || current.archived
            || current.directory != expected.directory
            || current.agent != expected.agent
            || fleet.instance != self.instance
            || fleet.server != self.server
            || Some(&fleet) != expected.fleet.as_ref()
        {
            return Err(OcError::Conflict(
                "session changed during role selection".into(),
            ));
        }
        if fleet.role.as_deref() == Some(role) {
            return Ok(());
        }
        fleet.role = Some(role.to_owned());
        let mut metadata = response["data"]["metadata"].clone();
        metadata["fleet"]["role"] = json!(role);
        match self
            .request(
                reqwest::Method::PATCH,
                &path,
                &[],
                Some(json!({"metadata":metadata})),
            )
            .await
        {
            Ok(_) | Err(OcError::Unknown(_)) => {}
            Err(e) => return Err(e),
        }
        match self.get(&expected.id).await? {
            Some(s)
                if !s.archived
                    && s.id == expected.id
                    && s.directory == expected.directory
                    && s.agent == expected.agent
                    && s.fleet.as_ref() == Some(&fleet) =>
            {
                Ok(())
            }
            _ => Err(OcError::Conflict("role metadata not confirmed".into())),
        }
    }
    async fn sse(&self, path: &str, query: &[(&str, String)]) -> Result<LogStream, OcError> {
        let mut request = self
            .client
            .get(format!("{}{}", self.base, path))
            .query(query);
        let limit = Duration::from_secs(30);
        if query
            .iter()
            .any(|(key, v)| *key == "follow" && v == "false")
        {
            request = request.timeout(limit);
        }
        let response = tokio::time::timeout(limit, self.authenticated(request).send())
            .await
            .map_err(|_| OcError::Unknown("OpenCode stream headers timed out".into()))?
            .map_err(|e| {
                if e.is_connect() {
                    OcError::NotTaken(e.without_url().to_string())
                } else {
                    OcError::Unknown(e.without_url().to_string())
                }
            })?;
        if !response.status().is_success() {
            return Err(OcError::Unknown(format!(
                "OpenCode stream HTTP {}",
                response.status().as_u16()
            )));
        }
        let stream = response.bytes_stream();
        let out = futures_util::stream::unfold(
            (stream, Vec::<u8>::new(), false),
            |(mut stream, mut buf, mut ended)| async move {
                loop {
                    let boundary = frame_boundary(&buf);
                    if boundary.map_or(buf.len(), |(pos, _)| pos) > 16 * 1024 * 1024 {
                        return Some((
                            Err(OcError::Unknown("oversize OpenCode event".into())),
                            (stream, Vec::new(), true),
                        ));
                    }
                    if let Some((pos, len)) = boundary {
                        let frame = buf[..pos].to_vec();
                        buf.drain(..pos + len);
                        let frame = match std::str::from_utf8(&frame) {
                            Ok(frame) => frame,
                            Err(e) => {
                                return Some((
                                    Err(OcError::Unknown(e.to_string())),
                                    (stream, buf, ended),
                                ));
                            }
                        };
                        let data = frame
                            .lines()
                            .filter_map(|l| l.strip_prefix("data:").map(str::trim_start))
                            .collect::<Vec<_>>()
                            .join("\n");
                        if data.is_empty() {
                            continue;
                        }
                        return Some((
                            serde_json::from_str::<Value>(&data)
                                .map_err(|e| OcError::Unknown(e.to_string())),
                            (stream, buf, ended),
                        ));
                    }
                    if ended {
                        if !buf.is_empty() {
                            buf.clear();
                            return Some((
                                Err(OcError::Unknown("incomplete event stream frame".into())),
                                (stream, buf, ended),
                            ));
                        }
                        return None;
                    }
                    match stream.next().await {
                        Some(Ok(bytes)) => buf.extend_from_slice(&bytes),
                        Some(Err(e)) => {
                            ended = true;
                            buf.clear();
                            return Some((
                                Err(OcError::Unknown(e.to_string())),
                                (stream, buf, ended),
                            ));
                        }
                        None => ended = true,
                    }
                }
            },
        );
        Ok(out.boxed())
    }
    pub async fn events(&self) -> Result<EventStream, OcError> {
        Ok(self
            .sse("/api/event", &[])
            .await?
            .map(|x| x.map(parse_event))
            .boxed())
    }
    pub async fn log(
        &self,
        id: &str,
        after_seq: Option<u64>,
        follow: bool,
    ) -> Result<LogStream, OcError> {
        let _ = Self::path(id, "")?;
        let mut query = vec![("follow", follow.to_string())];
        if let Some(seq) = after_seq {
            query.push(("after", seq.to_string()));
        }
        self.sse(&format!("/api/experimental/session/{id}/log"), &query)
            .await
    }
    pub async fn wait_for(
        &self,
        id: &str,
        pred: impl Fn(&OcEvent) -> bool,
        timeout: Duration,
    ) -> Result<bool, OcError> {
        let fut = async {
            let mut s = self.events().await?;
            while let Some(e) = s.next().await {
                let e = e?;
                if event_session(&e) == Some(id) && pred(&e) {
                    return Ok(true);
                }
            }
            Err(OcError::Unknown("event stream ended".into()))
        };
        match tokio::time::timeout(timeout, fut).await {
            Ok(x) => x,
            Err(_) => Ok(false),
        }
    }
}

/// An execution event has no input ID. Only an unambiguous history interval can
/// establish that an assistant response belongs to this input. In particular a
/// steer during an existing turn, or another input before the response, cannot.
#[derive(Default)]
struct TurnEvidence {
    completed_shells: std::collections::HashSet<String>,
    prior_work: bool,
    idle_boundary: bool,
    candidate: bool,
    saw_reset: bool,
}
impl TurnEvidence {
    fn observe(&mut self, message: &Value, wanted: &str) -> bool {
        match message["type"].as_str() {
            Some("idle") => {
                self.idle_boundary = true;
                self.candidate = false;
            }
            // Rune puts a background shell's completion into the next turn
            // as synthetic context. Match it once to its own shell record;
            // arbitrary synthetic inputs must still break attribution.
            Some("shell") if message["status"] == "exited" => {
                if let Some(id) = message["shellID"]
                    .as_str()
                    .filter(|id| id.starts_with("sh_"))
                {
                    self.completed_shells.insert(id.to_owned());
                }
            }
            Some("synthetic")
                if message["metadata"]["source"] == "shell"
                    && message["metadata"]["state"] == "completed"
                    && message["metadata"]["shellID"]
                        .as_str()
                        .is_some_and(|id| self.completed_shells.remove(id)) => {}
            // After a restart Rune adds one Code Mode reset notice to the
            // pending input. It is context, never evidence of a turn by itself.
            Some("synthetic")
                if self.candidate
                    && !self.saw_reset
                    && message["metadata"]["notice"] == "repl-reset"
                    && message["id"].as_str().is_some_and(|id| {
                        id.starts_with("msg_") && !id.starts_with("msg_fleet") && id != wanted
                    }) =>
            {
                self.saw_reset = true;
            }
            Some("user" | "synthetic") => {
                self.saw_reset = false;
                self.candidate = message["id"].as_str() == Some(wanted)
                    && (!self.prior_work || self.idle_boundary);
                self.prior_work = true;
                self.idle_boundary = false;
            }
            Some("assistant") => {
                let proven = self.candidate
                    && message.get("error").is_none_or(Value::is_null)
                    && message["finish"] != "error";
                self.prior_work = true;
                // Rune can drain a queued input immediately after a completed
                // stop, emitting a single idle only at the end of the batch.
                self.idle_boundary = message["finish"] == "stop"
                    && message["time"]["completed"].is_number()
                    && message.get("error").is_none_or(Value::is_null);
                self.candidate = false;
                return proven;
            }
            _ => {}
        }
        false
    }
}
fn wire_message_id(id: &str) -> Result<String, OcError> {
    if id.is_empty()
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        return Err(OcError::NotTaken("invalid message id".into()));
    }
    Ok(if id.starts_with("msg_") {
        id.into()
    } else {
        format!("msg_{id}")
    })
}
fn configured_agent_role(documents: &[Value], agent: &str) -> Option<String> {
    // OpenCode returns sources from lowest to highest precedence. Never persist
    // the documents: unrelated plugins' options can contain credentials.
    documents
        .iter()
        .rev()
        .filter_map(|doc| doc.pointer("/info/plugins")?.as_array())
        .flat_map(|plugins| plugins.iter().rev())
        .find(|entry| {
            let package = entry
                .as_str()
                .or_else(|| entry["package"].as_str())
                .unwrap_or("");
            let path = package
                .split(['#', '?'])
                .next()
                .unwrap_or("")
                .trim_end_matches('/');
            let name = path
                .rsplit('/')
                .next()
                .unwrap_or("")
                .trim_end_matches(".git");
            name == "opencode-roles-server" || name.starts_with("opencode-roles-server@")
        })?
        .pointer("/options/agentRoles")?
        .get(agent)?
        .as_str()
        .filter(|name| !name.trim().is_empty())
        .map(str::to_owned)
}

/// Roles Server serializes its snapshot as provider/model[#variant], not Model.Ref.
fn role_model_ref(model: &ModelRef) -> String {
    let mut key = format!("{}/{}", model.provider, model.id);
    if let Some(variant) = model
        .variant
        .as_deref()
        .filter(|v| !v.is_empty() && *v != "default")
    {
        key.push('#');
        key.push_str(variant);
    }
    key
}

fn frame_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    // A proxy may mix CRLF and LF frames in one network read.
    buf.iter().enumerate().find_map(|(i, byte)| {
        if *byte != b'\n' {
            return None;
        }
        match buf.get(i + 1..) {
            Some([b'\n', ..]) => Some((i, 2)),
            Some([b'\r', b'\n', ..]) => Some((i, 3)),
            _ => None,
        }
    })
}

pub(crate) fn event_session(e: &OcEvent) -> Option<&str> {
    match e {
        OcEvent::Created(id)
        | OcEvent::Started(id)
        | OcEvent::Succeeded(id)
        | OcEvent::Interrupted(id)
        | OcEvent::Deleted(id)
        | OcEvent::Archived(id)
        | OcEvent::FormCreated(id)
        | OcEvent::FormReplied(id)
        | OcEvent::Reconcile(id)
        | OcEvent::RetryScheduled(id)
        | OcEvent::CompactionStarted(id)
        | OcEvent::CompactionEnded(id) => Some(id),
        OcEvent::Failed(id, error) if !error.is_empty() => Some(id),
        OcEvent::PermissionAsked(id, request) | OcEvent::PermissionReplied(id, request)
            if !request.is_empty() =>
        {
            Some(id)
        }
        OcEvent::InboxDelivered(id, input) if input.starts_with("msg_") => Some(id),
        _ => None,
    }
}
fn parse_event(v: Value) -> OcEvent {
    let typ = v["type"].as_str().unwrap_or("");
    let p = v.get("data").or_else(|| v.get("properties")).unwrap_or(&v);
    let id = p["sessionID"]
        .as_str()
        .or_else(|| p.pointer("/info/id").and_then(Value::as_str))
        .or_else(|| p.pointer("/form/sessionID").and_then(Value::as_str))
        .unwrap_or("")
        .to_string();
    let x = p["inboxID"]
        .as_str()
        .or_else(|| p["id"].as_str())
        .or_else(|| p["requestID"].as_str())
        .or_else(|| p["messageID"].as_str())
        .unwrap_or("")
        .to_string();
    match typ {
        "server.connected" => OcEvent::Connected,
        "session.created" => OcEvent::Created(id),
        "session.execution.started" => OcEvent::Started(id),
        "session.execution.succeeded" => OcEvent::Succeeded(id),
        "session.execution.failed" => OcEvent::Failed(
            id,
            p.pointer("/error/type")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned(),
        ),
        "session.execution.interrupted" => OcEvent::Interrupted(id),
        "session.deleted" => OcEvent::Deleted(id),
        "session.archived" => OcEvent::Archived(id),
        "permission.asked" => OcEvent::PermissionAsked(id, x),
        "permission.replied" => OcEvent::PermissionReplied(id, x),
        "form.created" => OcEvent::FormCreated(id),
        "form.replied" => OcEvent::FormReplied(id),
        "session.retry.scheduled" => OcEvent::RetryScheduled(id),
        "session.compaction.started" => OcEvent::CompactionStarted(id),
        "session.compaction.ended" => OcEvent::CompactionEnded(id),
        "session.inbox.delivered" => OcEvent::InboxDelivered(id, x),
        // Refresh state without reporting success or implicitly granting permission.
        "form.cancelled"
        | "session.idle"
        | "session.permissions"
        | "session.inbox.enqueued"
        | "session.inbox.delivery.changed"
        | "session.compaction.failed"
        | "session.inbox.cancelled"
        | "session.metadata.updated"
        | "session.model.selected"
        | "session.agent.selected"
        | "session.moved"
        | "session.unarchived" => OcEvent::Reconcile(id),
        _ => OcEvent::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn deferred_synthetic_queues_without_resuming_and_regular_synthetic_resumes() {
        use axum::{Json, Router, routing::post};
        use std::sync::{Arc, Mutex};
        let received = Arc::new(Mutex::new(Vec::new()));
        let capture = received.clone();
        let app = Router::new().route(
            "/api/session/ses_a/synthetic",
            post(move |Json(body): Json<Value>| {
                let capture = capture.clone();
                async move {
                    capture.lock().unwrap().push(body.clone());
                    Json(json!({"data":{"id":body["id"],"sessionID":"ses_a"}}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = Oc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "i",
            "s",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        oc.synthetic_deferred("ses_a", "detach", "old", "detach")
            .await
            .unwrap();
        oc.synthetic("ses_a", "attach", "new", "attach", Delivery::Queue)
            .await
            .unwrap();
        let requests = received.lock().unwrap();
        assert_eq!(requests[0]["resume"], false);
        assert_eq!(requests[0]["delivery"], "queue");
        assert_eq!(requests[1]["resume"], true);
        server.abort();
    }
    #[test]
    fn automatic_credentials_match_only_the_registered_loopback_endpoint() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        std::fs::write(&file, "fixture").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        let db = crate::store::Store::memory().unwrap();
        let url = "http://127.0.0.1:1234";
        db.set_meta(
            "opencode.auth/box/app",
            &json!(["i", url, file]).to_string(),
        )
        .unwrap();
        for (base, instance, server, host, expected) in [
            (url, "i", "app", "box", true),
            (url, "i", "app", "other", false),
            (url, "i", "other", "box", false),
            (url, "j", "app", "box", false),
            ("http://127.0.0.1:1235", "i", "app", "box", false),
        ] {
            let oc = Oc::new(base, instance, server)
                .with_host_binding(&db, host)
                .unwrap();
            assert_eq!(oc.password.is_some(), expected);
        }
    }
    #[tokio::test]
    async fn credentials_are_private_and_cover_both_transports() {
        use axum::{Router, http::HeaderMap, routing::get};
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        std::fs::write(&file, "test\n").unwrap();
        let connect = |base: &str| Oc::new(base, "a", "b").with_credentials(Some(&file));
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(connect("http://localhost").is_err());
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(connect("http://example.org").is_err());
        assert!(connect("https://name:pass@example.org").is_err());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = connect(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let app = Router::new()
            .route(
                "/api/info",
                get(|h: HeaderMap| async move {
                    assert_eq!(h["authorization"], "Basic b3BlbmNvZGU6dGVzdA==");
                    axum::Json(json!({"version":"test","pid":1,"paths":{"tmp":"."},"urls":[]}))
                }),
            )
            .route(
                "/api/event",
                get(|h: HeaderMap| async move {
                    assert_eq!(h["authorization"], "Basic b3BlbmNvZGU6dGVzdA==");
                    "data: {\"type\":\"server.connected\"}\n\n"
                }),
            );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        oc.ping().await.unwrap();
        assert!(matches!(
            oc.events().await.unwrap().next().await,
            Some(Ok(OcEvent::Connected))
        ));
        task.abort();
    }
    #[test]
    fn wakeups_keep_failure_cancellation_and_completion_distinct() {
        let event = |kind: &str| parse_event(json!({"type":kind,"data":{"sessionID":"ses_a"}}));
        for kind in [
            "form.cancelled",
            "session.compaction.failed",
            "session.inbox.cancelled",
            "session.unarchived",
        ] {
            let e = event(kind);
            assert!(matches!(e, OcEvent::Reconcile(_)));
            assert_eq!(event_session(&e), Some("ses_a"));
        }
        assert!(matches!(
            event("session.compaction.ended"),
            OcEvent::CompactionEnded(_)
        ));
        assert!(event_session(&event("session.text.delta")).is_none());
        let form =
            parse_event(json!({"type":"form.created","data":{"form":{"sessionID":"ses_b"}}}));
        assert_eq!(event_session(&form), Some("ses_b"));
    }
    #[tokio::test]
    async fn roles_snapshot_matches_effort_and_metadata_survives_lost_patch_reply() {
        use axum::{
            Json, Router,
            extract::State,
            http::StatusCode,
            routing::{get, post},
        };
        use std::sync::{Arc, Mutex};
        type Session = Arc<Mutex<Value>>;
        async fn snapshot(State(s): State<Session>) -> Json<Value> {
            Json(json!({"data":s.lock().unwrap().clone()}))
        }
        async fn patch(State(s): State<Session>, Json(body): Json<Value>) -> StatusCode {
            s.lock().unwrap()["metadata"] = body["metadata"].clone();
            StatusCode::BAD_GATEWAY
        }
        async fn select(Json(body): Json<Value>) -> Json<Value> {
            assert_eq!(
                body,
                json!({"input":{"sessionID":"ses_one","role":"review"}})
            );
            Json(json!({"output":{"session":{"role":"review","model":"test/foo/bar#medium"}}}))
        }
        let s = Arc::new(Mutex::new(json!({
            "id":"ses_one","agent":"build","location":{"directory":"/repo"},
            "model":{"providerID":"test","id":"foo/bar","variant":"medium"},
            "metadata":{"other":42,"fleet":{"instance":"i","server":"local","host":"h",
                "name":"a","agent":"agent:h/local/a","role":"old","extra":true}}
        })));
        let app = Router::new()
            .route("/api/session/ses_one", get(snapshot).patch(patch))
            .route("/api/rpc/roles.settings/select", post(select))
            .with_state(s.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = Oc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "i",
            "local",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let original = oc.get("ses_one").await.unwrap().unwrap();
        assert!(matches!(
            oc.select_role("ses_one", "review", &original.directory)
                .await
                .unwrap(),
            RoleOutcome::Applied { .. }
        ));
        oc.record_role(&original, "review").await.unwrap();
        assert!(matches!(
            oc.record_role(&original, "wrong").await,
            Err(OcError::Conflict(_))
        ));
        let metadata = s.lock().unwrap()["metadata"].clone();
        assert_eq!(metadata["other"], 42);
        assert_eq!(metadata["fleet"]["extra"], true);
        assert_eq!(metadata["fleet"]["role"], "review");
        s.lock().unwrap()["model"]["variant"] = json!("low");
        assert!(matches!(
            oc.select_role("ses_one", "review", &original.directory)
                .await
                .unwrap(),
            RoleOutcome::Unavailable(_)
        ));
        server.abort();
    }

    #[test]
    fn agent_roles_follow_the_roles_plugin_and_location_priority() {
        let docs = [
            json!({"info":{"plugins":[{"package":"@example/opencode-roles-server@1",
                "options":{"agentRoles":{"build":"slow"}}}]}}),
            json!({"info":{"plugins":[{"package":"git+ssh://example.org/o/opencode-roles-server.git#v1",
                "options":{"agentRoles":{"build":"fast"}}},
                {"package":"unrelated", "options":{"agentRoles":{"build":"wrong"}}}]}}),
        ];
        assert_eq!(
            configured_agent_role(&docs[..1], "build").as_deref(),
            Some("slow")
        );
        assert_eq!(
            configured_agent_role(&docs, "build").as_deref(),
            Some("fast")
        );
        assert_eq!(configured_agent_role(&docs, "other"), None);
    }

    #[test]
    fn sse_consumes_the_first_frame_even_with_mixed_line_endings() {
        assert_eq!(frame_boundary(b"data: a\r\n\r\ndata: b\n\n"), Some((8, 3)));
        assert_eq!(frame_boundary(b"data: a\n\r"), None);
        assert_eq!(frame_boundary(b"data: a\n\n"), Some((7, 2)));
    }

    #[test]
    fn status_changes_wake_reconciliation_but_token_deltas_do_not() {
        for kind in [
            "session.idle",
            "session.permissions",
            "session.inbox.enqueued",
            "session.inbox.delivery.changed",
            "session.compaction.failed",
        ] {
            let e = parse_event(json!({"type": kind, "data":{"sessionID":"ses_one"}}));
            assert_eq!(event_session(&e), Some("ses_one"), "{kind}");
        }
        let delta =
            parse_event(json!({"type":"session.text.delta","data":{"sessionID":"ses_one"}}));
        assert_eq!(event_session(&delta), None);
    }

    #[test]
    fn v2_event_data_uses_inbox_id_not_event_id() {
        let event = parse_event(
            json!({"type":"session.inbox.delivered","id":"evt_other","data":{"sessionID":"ses_one","inboxID":"msg_one"}}),
        );
        assert!(
            matches!(event,OcEvent::InboxDelivered(session,id) if session=="ses_one" && id=="msg_one")
        );
    }
    #[test]
    fn wire_ids_are_stable_and_cannot_escape_the_path() {
        assert_eq!(
            wire_message_id("fleet-brief-1").unwrap(),
            "msg_fleet-brief-1"
        );
        assert_eq!(
            wire_message_id("msg_fleet-brief-1").unwrap(),
            "msg_fleet-brief-1"
        );
        assert!(wire_message_id("../foreign").is_err());
    }

    #[test]
    fn turn_evidence_rejects_other_inputs_and_previous_active_turn() {
        fn proven(items: &[Value]) -> bool {
            let mut state = TurnEvidence::default();
            items.iter().any(|v| state.observe(v, "msg_ours"))
        }
        let ours = json!({"type":"synthetic","id":"msg_ours"});
        let other = json!({"type":"user","id":"msg_other"});
        let assistant = json!({"type":"assistant","id":"msg_answer"});
        let idle = json!({"type":"idle"});
        assert!(proven(&[ours.clone(), assistant.clone()]));
        assert!(!proven(&[ours.clone(), other.clone(), assistant.clone()]));
        assert!(!proven(&[other.clone(), ours.clone(), assistant.clone()]));
        assert!(!proven(&[
            other.clone(),
            assistant.clone(),
            ours.clone(),
            assistant.clone()
        ]));
        let end = json!({"type":"assistant","finish":"stop","time":{"completed":42}});
        let tool = json!({"type":"assistant","finish":"tool-calls","time":{"completed":42}});
        assert!(proven(&[
            other.clone(),
            end,
            ours.clone(),
            assistant.clone()
        ]));
        assert!(!proven(&[
            other.clone(),
            tool,
            ours.clone(),
            assistant.clone()
        ]));
        assert!(!proven(&[
            ours.clone(),
            json!({"type":"assistant","finish":"error","error":{}})
        ]));
        let reset =
            json!({"type":"synthetic","id":"msg_notice","metadata":{"notice":"repl-reset"}});
        assert!(proven(&[ours.clone(), reset.clone(), assistant.clone()]));
        assert!(!proven(&[reset.clone(), assistant.clone()]));
        for foreign in [
            json!({"type":"synthetic","id":"msg_notice","metadata":{"notice":"other"}}),
            json!({"type":"synthetic","id":"msg_fleet-ring-x","metadata":{"notice":"repl-reset"}}),
            json!({"type":"user","id":"msg_notice","metadata":{"notice":"repl-reset"}}),
        ] {
            assert!(!proven(&[ours.clone(), foreign, assistant.clone()]));
        }
        assert!(!proven(&[
            ours.clone(),
            reset.clone(),
            reset,
            assistant.clone()
        ]));
        let shell = json!({"type":"shell","shellID":"sh_1","status":"exited"});
        let context = json!({"type":"synthetic","id":"msg_context",
            "metadata":{"source":"shell","shellID":"sh_1","state":"completed"}});
        assert!(!proven(&[context.clone(), ours.clone(), assistant.clone()]));
        assert!(!proven(&[
            shell.clone(),
            context.clone(),
            context.clone(),
            ours.clone(),
            assistant.clone()
        ]));
        assert!(proven(&[
            idle.clone(),
            shell,
            context,
            ours.clone(),
            assistant.clone()
        ]));
        assert!(proven(&[other, assistant.clone(), idle, ours, assistant]));
    }

    #[test]
    fn durable_cursors_are_per_server_and_session_and_never_go_backwards() {
        let dir = tempfile::tempdir().unwrap();
        let cursors = CursorStore::open(dir.path()).unwrap();
        cursors.advance("local", "ses_zero", 0).unwrap();
        cursors.advance("local", "ses_one", 7).unwrap();
        cursors.advance("remote", "ses_one", 3).unwrap();
        cursors.advance("local", "ses_two", 5).unwrap();
        cursors.advance("local", "ses_one", 2).unwrap();
        let reopened = CursorStore::open(dir.path()).unwrap();
        assert_eq!(reopened.get("local", "ses_zero").unwrap(), Some(0));
        assert_eq!(reopened.get("local", "ses_one").unwrap(), Some(7));
        assert_eq!(reopened.get("remote", "ses_one").unwrap(), Some(3));
        assert_eq!(reopened.get("local", "ses_two").unwrap(), Some(5));
        assert_eq!(reopened.get("remote", "ses_two").unwrap(), None);
    }

    #[tokio::test]
    async fn patch_fleet_keeps_foreign_keys_is_idempotent_and_checks_identity() {
        use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
        use std::sync::{Arc, Mutex};
        type Session = Arc<Mutex<(Value, usize)>>;
        async fn snapshot(State(s): State<Session>) -> Json<Value> {
            Json(json!({"data":s.lock().unwrap().0.clone()}))
        }
        async fn patch(State(s): State<Session>, Json(body): Json<Value>) -> StatusCode {
            let mut s = s.lock().unwrap();
            assert_eq!(body.as_object().unwrap().len(), 1);
            s.0["metadata"] = body["metadata"].clone();
            s.1 += 1;
            StatusCode::BAD_GATEWAY
        }
        let fleet = json!({"instance":"i","server":"local","host":"h","name":"a",
            "agent":"agent:h/local/a","spawn":null,"run":null,"level":null,"lead":null,"role":null});
        let s: Session = Arc::new(Mutex::new((
            json!({"id":"ses_one","agent":"build","location":{"directory":"/repo"},
                "metadata":{"other":{"k":1}}}),
            0,
        )));
        let app = Router::new()
            .route("/api/session/ses_one", get(snapshot).patch(patch))
            .with_state(s.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc = Oc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "i",
            "local",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bare = oc.get("ses_one").await.unwrap().unwrap();
        let meta: FleetMeta = serde_json::from_value(fleet).unwrap();
        s.lock().unwrap().0["metadata"]["fleet"] = json!({"unknown":true});
        assert!(matches!(
            oc.patch_fleet(&bare, Some(&meta)).await,
            Err(OcError::Unknown(message)) if message.contains("missing field")
        ));
        assert_eq!(s.lock().unwrap().1, 0);
        s.lock().unwrap().0["metadata"]
            .as_object_mut()
            .unwrap()
            .remove("fleet");
        oc.patch_fleet(&bare, Some(&meta)).await.unwrap();
        assert_eq!(s.lock().unwrap().1, 1);
        assert_eq!(s.lock().unwrap().0["metadata"]["other"]["k"], 1);
        oc.patch_fleet(&bare, Some(&meta)).await.unwrap();
        assert_eq!(s.lock().unwrap().1, 1, "already applied: no second write");
        let attached = oc.get("ses_one").await.unwrap().unwrap();
        let mut stale = attached.clone();
        stale.fleet.as_mut().unwrap().name = "x".into();
        let mut changed = meta.clone();
        changed.role = Some("r".into());
        assert!(matches!(
            oc.patch_fleet(&stale, Some(&changed)).await,
            Err(OcError::Conflict(_))
        ));
        let mut foreign = meta.clone();
        foreign.server = "elsewhere".into();
        assert!(matches!(
            oc.patch_fleet(&attached, Some(&foreign)).await,
            Err(OcError::Conflict(_))
        ));
        oc.patch_fleet(&attached, None).await.unwrap();
        let m = s.lock().unwrap().0["metadata"].clone();
        assert!(m.get("fleet").is_none());
        assert_eq!(m["other"]["k"], 1);
        server.abort();
    }

    #[test]
    fn damaged_cursor_file_is_not_silently_reset() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("opencode-cursors.json"), b"{").unwrap();
        assert!(matches!(
            CursorStore::open(dir.path()),
            Err(OcError::Unknown(_))
        ));
    }
}
