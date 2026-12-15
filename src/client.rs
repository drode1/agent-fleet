//! Talking to the hub: writes with a local spool for when it is unreachable, reads, and the SSE feed.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use reqwest::StatusCode;
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::event::{Envelope, Event, Known};
use crate::state::State;
use crate::store::{Standing, Store};

/// Where this machine keeps one instance's files. `AGENT_FLEET_HOME` names the directory outright;
/// otherwise the platform data directory holds the default instance, and `instances/<name>`
/// every other one.
pub struct Paths {
    pub dir: PathBuf,
}

pub const DEFAULT_INSTANCE: &str = "default";

fn valid_instance_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// `base` for the default instance, `base/instances/<name>` for any other: the layout of both
/// the data dirs and the config dirs.
pub fn instance_dir(base: &Path, instance: &str) -> PathBuf {
    match instance {
        DEFAULT_INSTANCE => base.to_path_buf(),
        name => base.join("instances").join(name),
    }
}
const DEFAULT_HUB: &str = "http://127.0.0.1:7710";

impl Paths {
    pub fn from_env(instance: &str) -> Result<Self> {
        if !valid_instance_name(instance) {
            bail!("instance names are letters, digits, - and _: {instance:?}");
        }
        let dir = match std::env::var_os("AGENT_FLEET_HOME") {
            Some(d) => PathBuf::from(d),
            None => instance_dir(&Self::base()?, instance),
        };
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    pub fn base() -> Result<PathBuf> {
        Ok(directories::ProjectDirs::from("", "", "agent-fleet")
            .ok_or_else(|| anyhow!("no home directory; set AGENT_FLEET_HOME"))?
            .data_dir()
            .to_path_buf())
    }

    /// The instances on this machine, by name, with the hub each one points at.
    pub fn instances() -> Result<Vec<(String, String)>> {
        Ok(Self::instances_in(&Self::base()?))
    }

    /// The instances whose data dirs are under `base`.
    pub fn instances_in(base: &Path) -> Vec<(String, String)> {
        let base = base.to_path_buf();
        let mut out = vec![(
            DEFAULT_INSTANCE.to_string(),
            Self { dir: base.clone() }.hub_url(),
        )];
        if let Ok(dir) = std::fs::read_dir(base.join("instances")) {
            let mut named: Vec<(String, String)> = dir
                .flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_str()?.to_string();
                    // Not a stray file (`.DS_Store`), a name `--instance` refuses, or a second
                    // `default`: that one is `base` itself.
                    (valid_instance_name(&name) && name != DEFAULT_INSTANCE && e.path().is_dir())
                        .then(|| (name, Self { dir: e.path() }.hub_url()))
                })
                .collect();
            named.sort();
            out.extend(named);
        }
        out
    }

    /// The hub this instance uses: what `agent-fleet hub` last wrote here, or the local default.
    pub fn hub_url(&self) -> String {
        std::fs::read_to_string(self.hub_file())
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_HUB.into())
    }

    pub fn hub_file(&self) -> PathBuf {
        self.dir.join("hub")
    }
    pub fn hub_db(&self) -> PathBuf {
        self.dir.join("hub.db")
    }
    pub fn replica(&self) -> PathBuf {
        self.dir.join("replica.db")
    }
    pub fn spool(&self) -> PathBuf {
        self.dir.join("spool.jsonl")
    }
    pub fn token(&self) -> PathBuf {
        self.dir.join("token")
    }
    /// The hub's table of scoped tokens (`agent-fleet mint-token`).
    pub fn hub_tokens(&self) -> PathBuf {
        self.dir.join("hub-tokens")
    }
}

pub fn read_token(path: &Path) -> Result<String> {
    let t = std::fs::read_to_string(path).with_context(|| {
        format!(
            "read token {} (start the hub here, or copy its token file)",
            path.display()
        )
    })?;
    let t = t.trim();
    if t.is_empty() {
        bail!("token file {} is empty", path.display());
    }
    Ok(t.to_string())
}

/// The hub's token file, created with 32 random bytes and mode 0600 on first start.
pub fn read_or_create_token(path: &Path) -> Result<String> {
    if !path.exists() {
        write_new_token(path)?;
        eprintln!("agent-fleet hub: wrote a new token to {}", path.display());
    }
    read_token(path)
}

/// 32 random bytes as hex, in a new file of mode 0600; never overwrites one.
pub fn write_new_token(path: &Path) -> Result<String> {
    let mut bytes = [0u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("create {}", path.display()))?
        .write_all(hex.as_bytes())?;
    Ok(hex)
}

/// Holds an flock until dropped, then unlocks it outright. Closing the file is not enough: a
/// child that another thread forked meanwhile shares the open file and keeps the lock until it
/// execs, so the next flush would wrongly see a replay in progress.
pub(crate) struct Held(pub(crate) File);

impl Drop for Held {
    fn drop(&mut self) {
        let _ = flock(&self.0, FlockOperation::Unlock);
    }
}

/// Appends `line` and syncs it. A writer killed mid-line leaves a tail with no newline; start
/// on a fresh line so this one is not glued onto it.
fn append_line(path: &Path, line: &str) -> Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let mut out = String::new();
    let len = f.metadata()?.len();
    if len > 0 {
        let mut last = [0u8; 1];
        f.read_exact_at(&mut last, len - 1)?;
        if last[0] != b'\n' {
            out.push('\n');
        }
    }
    out.push_str(line);
    out.push('\n');
    f.write_all(out.as_bytes())?;
    f.sync_data()?;
    Ok(())
}

#[derive(Clone)]
pub struct Client {
    base: String,
    token: String,
    http: reqwest::Client,
    spool: PathBuf,
}

#[derive(Debug, PartialEq)]
pub enum Sent {
    Accepted {
        duplicate: bool,
    },
    /// Kept in the local spool; the string says why it was not sent.
    Spooled(String),
}

#[derive(Debug, Default, PartialEq)]
pub struct Flushed {
    pub sent: usize,
    pub rejected: usize,
    pub left: usize,
    /// Why replay stopped with events left, so callers can say it instead of guessing.
    pub stuck: Option<String>,
}

/// The hub's verdict on one replayed event, as `spool.verdicts.jsonl` keeps it.
#[derive(Debug, Serialize, Deserialize)]
pub struct Verdict {
    pub id: String,
    pub status: u16,
    pub why: String,
}

/// A non-success answer from the hub. On POST it is a verdict on the event (400, 403, 409, 413,
/// 415, 422 with an error body) and is not retried; on GET it is any non-2xx status.
#[derive(Debug)]
pub struct Refused {
    pub status: StatusCode,
    pub message: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "hub refused ({}): {}", self.status, self.message)
    }
}

impl std::error::Error for Refused {}

enum Post {
    Ok {
        duplicate: bool,
    },
    Refused(Refused),
    /// Unreachable, timed out, or any answer that says nothing about the event (401, 404, 429,
    /// 5xx…): kept and retried, never dropped.
    Transient(String),
}

/// Trusted values supplied by the host, never by a profile.
pub struct SessionIdentity<'a> {
    pub agent: &'a str,
    pub session: &'a str,
    pub server: &'a str,
    pub host: &'a str,
    pub instance: &'a str,
    pub project: &'a str,
    pub data_dir: &'a Path,
    pub config_dir: Option<&'a Path>,
}

/// Refuse addresses that would disclose URL-embedded credentials to a session.
/// Errors intentionally never contain the input URL.
pub(crate) fn session_hub_url(raw: &str) -> Result<&str> {
    let authority = raw
        .strip_prefix("http://")
        .or_else(|| raw.strip_prefix("https://"))
        .context("hub URL must use HTTP or HTTPS")?;
    let host = authority.split('/').next().unwrap_or("");
    if host.is_empty()
        || host.contains('@')
        || raw.contains(['?', '#', '\\'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        bail!(
            "hub URL with credentials, query, fragment, or invalid characters cannot be passed to an agent"
        );
    }
    Ok(raw)
}

impl Client {
    pub fn new(base: &str, token: String, spool: PathBuf) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .build()
            .expect("http client");
        Self {
            base: base.trim_end_matches('/').to_string(),
            token,
            http,
            spool,
        }
    }

    /// Complete V2 session environment. Profile-specific variables survive, while
    /// Fleet identity and the hub come only from the host's effective client.
    pub fn session_environment(
        &self,
        mut env: std::collections::BTreeMap<String, String>,
        id: SessionIdentity<'_>,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let hub = session_hub_url(&self.base)?;
        // The server may have a different working directory. Resolve a relative
        // host data directory before handing it to the session.
        let data_path = if id.data_dir.is_absolute() {
            id.data_dir.to_path_buf()
        } else {
            std::env::current_dir()?.join(id.data_dir)
        };
        let data_dir = data_path
            .to_str()
            .context("Fleet data directory is not valid UTF-8")?;
        // The server may have been launched independently of Fleet. Child
        // spawns must resolve this host's profiles, brief and repository map.
        env.remove("AGENT_FLEET_CONFIG_DIR");
        if let Some(dir) = id.config_dir {
            let path = std::path::absolute(dir)?;
            env.insert(
                "AGENT_FLEET_CONFIG_DIR".into(),
                path.to_str()
                    .context("Fleet config directory is not valid UTF-8")?
                    .into(),
            );
        }
        let mut parts = id.agent.strip_prefix("agent:").unwrap_or("").split('/');
        if parts.next() != Some(id.host)
            || parts.next() != Some(id.server)
            || parts.next().is_none_or(str::is_empty)
            || parts.next().is_some()
            || id.session.is_empty()
            || id.instance.is_empty()
            || id.project.is_empty()
        {
            bail!("session identity does not match its Fleet host and server");
        }
        // Host service credentials are never forwarded, including accidental profile overrides.
        for key in [
            "AGENT_FLEET_TOKEN",
            "AGENT_FLEET_TOKEN_FILE",
            "AGENT_FLEET_OPENCODE_PASSWORD_FILE",
            "OPENCODE_SERVER_PASSWORD",
            "OPENCODE_SERVER_USERNAME",
        ] {
            env.remove(key);
        }
        for (key, value) in [
            ("AGENT_FLEET_HUB", hub),
            ("AGENT_FLEET_HOME", data_dir),
            ("AGENT_FLEET_HOST", id.host),
            ("AGENT_FLEET_PROJECT", id.project),
            ("AGENT_FLEET_INSTANCE", id.instance),
            ("AGENT_FLEET_AGENT", id.agent),
            ("AGENT_FLEET_SERVER", id.server),
            ("AGENT_FLEET_SESSION_ID", id.session),
        ] {
            env.insert(key.into(), value.into());
        }
        Ok(env)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    async fn post(&self, event: &Value) -> Post {
        let res = self
            .http
            .post(self.url("/events"))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(10))
            .json(event)
            .send()
            .await;
        let res = match res {
            Ok(r) => r,
            Err(e) => return Post::Transient(e.to_string()),
        };
        let status = res.status();
        let body: Value = res.json().await.unwrap_or_default();
        if status.is_success() {
            Post::Ok {
                duplicate: body["duplicate"].as_bool().unwrap_or(false),
            }
        } else if matches!(
            status,
            StatusCode::BAD_REQUEST
                | StatusCode::FORBIDDEN
                | StatusCode::CONFLICT
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::UNSUPPORTED_MEDIA_TYPE
                | StatusCode::UNPROCESSABLE_ENTITY
        ) && (body["error"].is_string() || status == StatusCode::PAYLOAD_TOO_LARGE)
        {
            // A verdict needs the hub's own error body: a bare 403 from a proxy is not one.
            Post::Refused(Refused {
                status,
                message: body["error"].as_str().unwrap_or("").to_string(),
            })
        } else {
            Post::Transient(format!("{status} {}", body["error"].as_str().unwrap_or("")))
        }
    }

    /// An ordinary write: sent if the hub is reachable, otherwise spooled for a later replay.
    /// Spooled events go first, so the hub sees writes in the order they were made.
    /// The event is checked here first, so nothing the hub would refuse is ever spooled.
    pub async fn write(&self, e: &Envelope<Known>) -> Result<Sent> {
        let raw = self.check(e)?;
        match e.body {
            Known::TaskAssigned(_) => {
                bail!("task.assigned is exclusive: use write_exclusive, it is never spooled");
            }
            Known::TaskUnassigned(_)
            | Known::TaskState(_)
            | Known::WorktreePathRetireRequested(_) => bail!(
                "{} is exclusive: use write_unspooled, it is never spooled",
                e.body.type_name()
            ),
            _ => {}
        }
        let f = self.flush_spool().await?;
        if f.left > 0 {
            self.spool_append(&raw)?;
            let why = f
                .stuck
                .unwrap_or_else(|| "another process is replaying".into());
            return Ok(Sent::Spooled(format!(
                "{} earlier writes still spooled: {why}",
                f.left
            )));
        }
        match self.post(&raw).await {
            Post::Ok { duplicate } => Ok(Sent::Accepted { duplicate }),
            Post::Refused(r) => Err(r.into()),
            Post::Transient(why) => {
                self.spool_append(&raw)?;
                Ok(Sent::Spooled(why))
            }
        }
    }

    /// A write whose decision depends on the hub's current state: sent or refused, never spooled.
    /// It still waits for earlier spooled writes, so it cannot overtake them.
    pub async fn write_unspooled(&self, e: &Envelope<Known>) -> Result<()> {
        let raw = self.check(e)?;
        if let Known::TaskAssigned(_) = e.body {
            bail!("task.assigned is exclusive: use write_exclusive, it is never spooled");
        }
        let f = self.flush_spool().await?;
        if f.left > 0 {
            bail!(
                "{} earlier writes are still spooled ({}); {} waits for them",
                f.left,
                f.stuck
                    .unwrap_or_else(|| "another process is replaying".into()),
                e.body.type_name()
            );
        }
        match self.post(&raw).await {
            Post::Ok { .. } => Ok(()),
            Post::Refused(r) => Err(r.into()),
            Post::Transient(why) => bail!(
                "hub unreachable ({why}); {} is refused, not spooled",
                e.body.type_name()
            ),
        }
    }

    /// Puts `e` in the spool without sending anything: for a writer on a budget — the event
    /// is safe before any network wait, and `flush_spool` sends it when the hub answers.
    pub fn queue(&self, e: &Envelope<Known>) -> Result<()> {
        let raw = self.check(e)?;
        match e.body {
            Known::TaskAssigned(_) => {
                bail!("task.assigned is exclusive: use write_exclusive, it is never spooled");
            }
            Known::TaskUnassigned(_)
            | Known::TaskState(_)
            | Known::WorktreePathRetireRequested(_) => bail!(
                "{} is exclusive: use write_unspooled, it is never spooled",
                e.body.type_name()
            ),
            _ => {}
        }
        self.spool_append(&raw)
    }

    /// An exclusive write needs the sequencer: with the hub unreachable it fails instead of spooling.
    /// It also waits for the spool: overtaking a spooled release would earn a false 409.
    pub async fn write_exclusive(&self, e: &Envelope<Known>) -> Result<bool> {
        let raw = self.check(e)?;
        let f = self.flush_spool().await?;
        if f.left > 0 {
            bail!(
                "{} earlier writes are still spooled ({}); {} waits for them",
                f.left,
                f.stuck
                    .unwrap_or_else(|| "another process is replaying".into()),
                e.body.type_name()
            );
        }
        match self.post(&raw).await {
            Post::Ok { duplicate } => Ok(duplicate),
            Post::Refused(r) => Err(r.into()),
            Post::Transient(why) => {
                bail!(
                    "hub unreachable ({why}); {} is exclusive, so it is refused, not spooled",
                    e.body.type_name()
                )
            }
        }
    }

    /// The hub's own write rules, applied locally.
    fn check(&self, e: &Envelope<Known>) -> Result<Value> {
        let raw = serde_json::to_value(e)?;
        if let Err(r) = crate::event::parse_strict(&raw) {
            bail!("invalid event, not sent: {r:?}");
        }
        Ok(raw)
    }

    /// Runs `f` holding the spool lock. Held only for local file work, never across a request.
    fn locked<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let lock = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.spool.with_extension("lock"))?;
        flock(&lock, FlockOperation::LockExclusive)?;
        let _held = Held(lock);
        f()
    }

    fn spool_lines(&self) -> Result<Vec<String>> {
        match std::fs::read_to_string(&self.spool) {
            Ok(t) => Ok(t
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(str::to_string)
                .collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    fn spool_append(&self, raw: &Value) -> Result<()> {
        let line = serde_json::to_string(raw)?;
        self.locked(|| append_line(&self.spool, &line))
    }

    fn reject(&self, line: &str, why: &str) -> Result<()> {
        eprintln!("agent-fleet: moving a spooled event to the rejected file: {why}");
        let mut rej = OpenOptions::new()
            .append(true)
            .create(true)
            .open(self.spool.with_extension("rejected.jsonl"))?;
        writeln!(rej, "{line}")?;
        Ok(())
    }

    /// Every refusal recorded so far. A line torn by a full disk or a kill is skipped: its event
    /// was still spooled, so a later replay recorded it again on a fresh line.
    pub fn verdicts(&self) -> Result<Vec<Verdict>> {
        let path = self.spool.with_extension("verdicts.jsonl");
        match std::fs::read(&path) {
            Ok(t) => Ok(t
                .split(|&b| b == b'\n')
                .filter_map(|l| serde_json::from_slice(l).ok())
                .collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
        }
    }

    /// Marks every refused event in `replica`, whichever process replayed it. Returns the ones
    /// that changed.
    pub fn apply_verdicts(&self, replica: &Store) -> Result<Vec<Verdict>> {
        let mut changed = Vec::new();
        for v in self.verdicts()? {
            let to = Standing::Refused {
                status: v.status,
                why: v.why.clone(),
            };
            if replica.advance(&v.id, to)? {
                changed.push(v);
            }
        }
        Ok(changed)
    }

    /// Replays the spool in order. Stops at the first transient failure and keeps the rest.
    /// Replay is safe to repeat: the hub ignores ids it already has.
    pub async fn flush_spool(&self) -> Result<Flushed> {
        let pending = self.locked(|| self.spool_lines())?.len();
        if pending == 0 {
            return Ok(Flushed::default());
        }
        // One replay at a time. While another runs, report everything as left so that new
        // writes queue behind it and keep their order.
        let flusher = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.spool.with_extension("flush"))?;
        match flock(&flusher, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => {}
            Err(e) if e == rustix::io::Errno::WOULDBLOCK => {
                return Ok(Flushed {
                    left: pending,
                    ..Flushed::default()
                });
            }
            Err(e) => return Err(e.into()),
        }
        let _held = Held(flusher);
        let lines = self.locked(|| self.spool_lines())?;
        let mut out = Flushed::default();
        let mut done = 0;
        // Recorded only as the lines leave the spool: a replay cut short judges them again.
        let mut refused = Vec::new();
        for line in &lines {
            match serde_json::from_str::<Value>(line) {
                Err(e) => {
                    self.reject(line, &format!("unreadable line: {e}"))?;
                    out.rejected += 1;
                }
                Ok(raw) => match self.post(&raw).await {
                    Post::Ok { .. } => out.sent += 1,
                    Post::Refused(r) => {
                        if let Some(id) = raw["id"].as_str() {
                            refused.push(serde_json::to_string(&Verdict {
                                id: id.into(),
                                status: r.status.as_u16(),
                                why: r.message.clone(),
                            })?);
                        }
                        self.reject(line, &format!("{} {r}", raw["id"]))?;
                        out.rejected += 1;
                    }
                    Post::Transient(why) => {
                        out.stuck = Some(why);
                        break;
                    }
                },
            }
            done += 1;
        }
        // Drop the replayed head and keep whatever was appended meanwhile. Write, then rename:
        // a crash at any point leaves a whole spool, and replaying it again is harmless.
        out.left = self.locked(|| {
            let verdicts = self.spool.with_extension("verdicts.jsonl");
            for v in &refused {
                append_line(&verdicts, v)
                    .with_context(|| format!("write {}", verdicts.display()))?;
            }
            let now = self.spool_lines()?;
            let tmp = self.spool.with_extension("tmp");
            let mut f = File::create(&tmp)?;
            for l in &now[done..] {
                writeln!(f, "{l}")?;
            }
            f.sync_all()?;
            std::fs::rename(&tmp, &self.spool)?;
            Ok(now.len() - done)
        })?;
        Ok(out)
    }

    async fn get(&self, path: &str) -> Result<reqwest::Response> {
        let res = self
            .http
            .get(self.url(path))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(10))
            .send()
            .await?;
        if !res.status().is_success() {
            let status = res.status();
            let body: Value = res.json().await.unwrap_or_default();
            return Err(Refused {
                status,
                message: body["error"].as_str().unwrap_or("").to_string(),
            }
            .into());
        }
        Ok(res)
    }

    pub async fn state(&self) -> Result<State> {
        let mut state: State = self.get("/state").await?.json().await?;
        state.read_starts();
        Ok(state)
    }

    /// Answers an Inbox ask as the board does (`POST /board/answer`, the shared token only).
    /// Returns the `ask.answered` id.
    pub async fn answer(&self, ask: &str, answer: &str, approve: bool) -> Result<String> {
        let res = self
            .http
            .post(self.url("/board/answer"))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(10))
            .json(&serde_json::json!({ "ask": ask, "answer": answer, "approve": approve }))
            .send()
            .await?;
        let status = res.status();
        let body: Value = res.json().await.unwrap_or_default();
        if !status.is_success() {
            return Err(Refused {
                status,
                message: body["error"].as_str().unwrap_or("").to_string(),
            }
            .into());
        }
        Ok(body["id"].as_str().unwrap_or("").to_string())
    }

    pub async fn stats(&self, since_s: i64) -> Result<Value> {
        Ok(self
            .get(&format!("/stats?since={since_s}"))
            .await?
            .json()
            .await?)
    }

    pub async fn events_after(&self, after: Option<&str>) -> Result<Vec<Event>> {
        let path = match after {
            Some(id) => format!("/events?after={id}"),
            None => "/events".into(),
        };
        Ok(self.get(&path).await?.json().await?)
    }

    /// The whole log, oldest first: `GET /events` pages (1000 at a time), so keep asking after the
    /// last id until a page comes back empty.
    pub async fn all_events(&self) -> Result<Vec<Event>> {
        let mut all: Vec<Event> = Vec::new();
        loop {
            let page = self.events_after(all.last().map(|e| e.id.as_str())).await?;
            if page.is_empty() {
                return Ok(all);
            }
            all.extend(page);
        }
    }

    /// Follows `GET /events/stream` from `after`, calling `f` for each event until the stream ends.
    pub async fn follow(
        &self,
        after: Option<&str>,
        mut f: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        let mut req = self
            .http
            .get(self.url("/events/stream"))
            .bearer_auth(&self.token);
        if let Some(id) = after {
            req = req.query(&[("after", id)]);
        }
        let res = req.send().await?.error_for_status()?;
        let mut bytes = res.bytes_stream();
        let mut buf = Vec::new();
        while let Some(chunk) = bytes.next().await {
            buf.extend_from_slice(&chunk?);
            for data in take_frames(&mut buf)? {
                f(serde_json::from_str(&data)?)?;
            }
        }
        Ok(())
    }
}

/// Removes every complete SSE frame from `buf` and returns its `data`. Works on bytes, so a
/// UTF-8 character split across network chunks is decoded whole.
fn take_frames(buf: &mut Vec<u8>) -> Result<Vec<String>> {
    let mut out = Vec::new();
    while let Some(end) = buf.windows(2).position(|w| w == b"\n\n") {
        let frame: Vec<u8> = buf.drain(..end + 2).collect();
        let data: Vec<&str> = std::str::from_utf8(&frame)?
            .lines()
            .filter_map(|l| l.strip_prefix("data:"))
            .map(str::trim_start)
            .collect();
        if !data.is_empty() {
            out.push(data.join("\n"));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;
    use crate::hub::{Hub, router};

    #[test]
    fn session_environment_uses_effective_client_and_protects_identity() {
        let client = Client::new(
            "https://fleet.example.invalid/alternate/",
            "host-secret".into(),
            PathBuf::from("spool"),
        );
        let mut profile = std::collections::BTreeMap::new();
        for key in [
            "AGENT_FLEET_CONFIG_DIR",
            "AGENT_FLEET_HUB",
            "AGENT_FLEET_HOME",
            "AGENT_FLEET_HOST",
            "AGENT_FLEET_PROJECT",
            "AGENT_FLEET_INSTANCE",
            "AGENT_FLEET_AGENT",
            "AGENT_FLEET_SERVER",
            "AGENT_FLEET_SESSION_ID",
            "AGENT_FLEET_TOKEN",
            "AGENT_FLEET_TOKEN_FILE",
            "AGENT_FLEET_OPENCODE_PASSWORD_FILE",
            "OPENCODE_SERVER_PASSWORD",
            "OPENCODE_SERVER_USERNAME",
        ] {
            profile.insert(key.to_string(), "profile-override".into());
        }
        profile.insert("CUSTOM_PROFILE_SETTING".into(), "unchanged".into());
        let env = client
            .session_environment(
                profile,
                SessionIdentity {
                    agent: "agent:worker-name/remote-server/builder",
                    session: "ses_123",
                    server: "remote-server",
                    host: "worker-name",
                    instance: "custom-instance",
                    project: "repo-name",
                    data_dir: Path::new("/fleet/custom"),
                    config_dir: Some(Path::new("/config/custom")),
                },
            )
            .unwrap();
        for (key, value) in [
            ("AGENT_FLEET_HUB", "https://fleet.example.invalid/alternate"),
            ("AGENT_FLEET_CONFIG_DIR", "/config/custom"),
            ("AGENT_FLEET_HOME", "/fleet/custom"),
            ("AGENT_FLEET_HOST", "worker-name"),
            ("AGENT_FLEET_PROJECT", "repo-name"),
            ("AGENT_FLEET_INSTANCE", "custom-instance"),
            (
                "AGENT_FLEET_AGENT",
                "agent:worker-name/remote-server/builder",
            ),
            ("AGENT_FLEET_SERVER", "remote-server"),
            ("AGENT_FLEET_SESSION_ID", "ses_123"),
            ("CUSTOM_PROFILE_SETTING", "unchanged"),
        ] {
            assert_eq!(env[key], value, "{key}");
        }
        for key in [
            "AGENT_FLEET_TOKEN",
            "AGENT_FLEET_TOKEN_FILE",
            "AGENT_FLEET_OPENCODE_PASSWORD_FILE",
            "OPENCODE_SERVER_PASSWORD",
            "OPENCODE_SERVER_USERNAME",
        ] {
            assert!(!env.contains_key(key));
        }
        assert!(!env.values().any(|v| v.contains("host-secret")));
    }

    #[test]
    fn named_instance_uses_its_real_hub_and_data_directory() {
        let base = tempfile::tempdir().unwrap();
        let path = instance_dir(base.path(), "staging");
        std::fs::create_dir_all(&path).unwrap();
        let paths = Paths { dir: path.clone() };
        std::fs::write(paths.hub_file(), "http://127.0.0.1:9123\n").unwrap();
        let client = Client::new(&paths.hub_url(), "secret".into(), paths.spool());
        let env = client
            .session_environment(
                Default::default(),
                SessionIdentity {
                    agent: "agent:custom-host/staging-server/build",
                    session: "ses_named",
                    server: "staging-server",
                    host: "custom-host",
                    instance: "staging",
                    project: "repo",
                    data_dir: &path,
                    config_dir: None,
                },
            )
            .unwrap();
        assert_eq!(env["AGENT_FLEET_HUB"], "http://127.0.0.1:9123");
        assert_eq!(env["AGENT_FLEET_INSTANCE"], "staging");
        assert_eq!(env["AGENT_FLEET_HOST"], "custom-host");
        assert_eq!(env["AGENT_FLEET_HOME"], path.to_str().unwrap());
        assert!(!env.values().any(|v| v == "secret"));
    }

    #[test]
    fn session_hub_rejects_secrets_without_echoing_them_and_rejects_wrong_identity() {
        for url in [
            "https://user:private@example.invalid",
            "http://example.invalid/?token=private",
            "http://example.invalid/#private",
            "http://example.invalid\\private",
        ] {
            let error = session_hub_url(url).unwrap_err().to_string();
            assert!(
                !error.contains("private"),
                "error must not reveal URL contents"
            );
        }
        let client = Client::new(
            "http://127.0.0.1:7710",
            "token".into(),
            PathBuf::from("spool"),
        );
        let bad = SessionIdentity {
            agent: "agent:other/local/a",
            session: "ses_1",
            server: "local",
            host: "host",
            instance: "custom",
            project: "repo",
            data_dir: Path::new("/fleet"),
            config_dir: None,
        };
        assert!(client.session_environment(Default::default(), bad).is_err());
    }

    #[test]
    fn named_instances_live_under_instances() {
        let base = Path::new("/base");
        assert_eq!(instance_dir(base, DEFAULT_INSTANCE), base);
        assert_eq!(instance_dir(base, "web"), base.join("instances/web"));
    }

    async fn start_hub(
        listener: tokio::net::TcpListener,
        db: &Path,
    ) -> tokio::task::JoinHandle<()> {
        let app = router(Hub::new(Store::open(db).unwrap()).unwrap(), "tok".into());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() })
    }

    fn block(n: u32) -> Envelope<Known> {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::BlockerRaised(BlockerRaised {
                what: format!("b{n}"),
                owner: None,
                unblocks_when: None,
                pid: None,
                started: None,
            }),
        )
        .task("task:p/1")
    }

    #[tokio::test]
    async fn stats_count_outcomes_and_render() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), dir.path().join("spool.jsonl"));
        let e = block(1);
        c.write(&e).await.unwrap();
        c.write(&e).await.unwrap();
        let v = c.stats(3600).await.unwrap();
        assert_eq!(
            v["hub"]["outcomes"],
            serde_json::json!({ "accepted": 1, "duplicate": 1 })
        );
        assert_eq!(v["hub"]["post_us"]["n"], 2);
        assert_eq!(v["log"]["by_type"]["blocker.raised"], 1);
        let lag = &v["log"]["ingest_lag_ms"];
        assert_eq!(lag["n"], 1, "the hub stamps arrival: {lag}");
        let text = crate::ui::stats(&v).unwrap();
        assert!(text.contains("blocker.raised 1"), "{text}");
        assert!(text.contains("accepted 1, duplicate 1"), "{text}");
    }

    #[test]
    fn sse_frames_survive_a_utf8_split_across_chunks() {
        let frame = "id: 1\ndata: {\"text\":\"a→б\"}\n\n".as_bytes();
        let cut = frame.iter().position(|&b| b == 0xE2).unwrap() + 1; // inside '→'
        let mut buf = frame[..cut].to_vec();
        assert!(take_frames(&mut buf).unwrap().is_empty());
        buf.extend_from_slice(&frame[cut..]);
        assert_eq!(take_frames(&mut buf).unwrap(), vec!["{\"text\":\"a→б\"}"]);
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn spool_keeps_events_the_hub_did_not_judge_and_skips_garbage() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let spool = dir.path().join("spool.jsonl");

        // A wrong token is a 401: not a verdict on the event, so it is spooled, not dropped.
        let wrong = Client::new(&base, "wrong".into(), spool.clone());
        let b1 = block(1);
        assert!(
            matches!(wrong.write(&b1).await.unwrap(), Sent::Spooled(why) if why.contains("401"))
        );
        let f = wrong.flush_spool().await.unwrap();
        assert_eq!((f.sent, f.rejected, f.left), (0, 0, 1));
        assert!(f.stuck.unwrap().contains("401"), "the reason is kept");

        // A torn tail (a writer killed mid-line, no newline) goes to the rejected file on its
        // own; the next append starts a fresh line instead of being glued onto it.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&spool)
            .unwrap()
            .write_all(b"{\"id\":")
            .unwrap();
        let mut human = block(2);
        human.actor.kind = ActorKind::Human;
        wrong
            .spool_append(&serde_json::to_value(&human).unwrap())
            .unwrap();
        let c = Client::new(&base, "tok".into(), spool.clone());
        let f = c.flush_spool().await.unwrap();
        assert_eq!((f.sent, f.rejected, f.left), (1, 2, 0));
        let rejected = std::fs::read_to_string(spool.with_extension("rejected.jsonl")).unwrap();
        assert_eq!(
            rejected.lines().count(),
            2,
            "the torn line and the 403 are kept for a human"
        );
        let ids: Vec<_> = c
            .events_after(None)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        assert_eq!(ids, vec![b1.id]);
        hub.abort();
    }

    #[tokio::test]
    async fn a_spooled_tell_drained_by_anyone_keeps_its_sender_and_time_and_expires() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool.jsonl");
        let mut tell = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/batch".into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: "coordinator".into(),
                kind: "REPORT".into(),
                reference: "x".into(),
                text: "old news".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        tell.ts -= chrono::Duration::days(6);
        let down = Client::new("http://127.0.0.1:1", "tok".into(), spool.clone());
        assert!(matches!(down.write(&tell).await.unwrap(), Sent::Spooled(_)));

        // Days later another agent's call on the same machine drains the shared spool.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), spool);
        let mut other = block(1);
        other.actor.id = "agent:h/s/o-3196".into();
        c.write(&other).await.unwrap();
        let events = c.events_after(None).await.unwrap();
        let got = events.iter().find(|e| e.id == tell.id).expect("replayed");
        assert_eq!(
            got.actor.id, "agent:h/s/batch",
            "never relabelled as the drainer"
        );
        assert_eq!(got.ts, tell.ts, "the original time");
        let s = crate::state::State::fold(&events);
        assert!(
            s.msgs()[&tell.id].expired(chrono::Utc::now()),
            "never rung: a dead letter"
        );
        hub.abort();
    }

    #[tokio::test]
    async fn spool_replays_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool.jsonl");
        // Hub down: a port nothing listens on (binding it needs root), not a freed ephemeral
        // port that another test could take before the hub binds it again.
        let c = Client::new("http://127.0.0.1:1", "tok".into(), spool.clone());

        let err = c.write_unspooled(&block(0)).await.unwrap_err();
        assert!(err.to_string().contains("refused, not spooled"), "{err}");
        assert!(!spool.exists(), "nothing goes into the spool");

        let (b1, b2) = (block(1), block(2));
        assert!(matches!(c.write(&b1).await.unwrap(), Sent::Spooled(_)));
        assert!(matches!(c.write(&b2).await.unwrap(), Sent::Spooled(_)));
        let assign = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: "agent:h/s/a".into(),
                lead: None,
            }),
        )
        .task("task:p/1");
        let err = c.write_exclusive(&assign).await.unwrap_err();
        assert!(err.to_string().contains("still spooled"), "{err}");
        assert!(
            c.write(&assign).await.is_err(),
            "task.assigned never goes to the spool"
        );
        for body in [
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        ] {
            let ownership = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/a".into(),
                },
                "p",
                body,
            )
            .task("task:p/1");
            assert!(
                c.write(&ownership).await.is_err(),
                "{} never goes to the spool",
                ownership.body.type_name()
            );
            assert!(
                c.queue(&ownership).is_err(),
                "{} is never queued",
                ownership.body.type_name()
            );
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), spool);
        let f = c.flush_spool().await.unwrap();
        assert_eq!((f.sent, f.rejected, f.left), (2, 0, 0));
        assert_eq!(
            c.flush_spool().await.unwrap(),
            Flushed::default(),
            "spool is empty after replay"
        );

        // A second replay of the same lines (e.g. a crash before truncating) adds nothing.
        c.spool_append(&serde_json::to_value(&b1).unwrap()).unwrap();
        assert_eq!(c.flush_spool().await.unwrap().sent, 1);

        let events = c.events_after(None).await.unwrap();
        let ids: Vec<_> = events.iter().map(|e| e.id.clone()).collect();
        assert_eq!(
            ids,
            vec![b1.id.clone(), b2.id.clone()],
            "each spooled event exactly once, in order"
        );
        assert_eq!(c.state().await.unwrap().blockers.len(), 2);
        hub.abort();
    }

    #[tokio::test]
    async fn a_child_forked_meanwhile_does_not_hold_the_replay_lock() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), dir.path().join("spool.jsonl"));
        // Another thread spawning processes, as the host and the test harness do: each fork
        // briefly shares every open file, the replay lock's included.
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let forker = std::thread::spawn({
            let stop = stop.clone();
            move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    std::process::Command::new("true").status().unwrap();
                }
            }
        });
        let mut missed = 0;
        for n in 0..300 {
            c.spool_append(&serde_json::to_value(block(n)).unwrap())
                .unwrap();
            if c.flush_spool().await.unwrap().sent != 1 {
                missed += 1;
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        forker.join().unwrap();
        assert_eq!(
            missed, 0,
            "no flush may find the lock still held by a child"
        );
        hub.abort();
    }

    /// A hub that answers the first post with a 409, then hangs once, then accepts.
    async fn flaky_judge() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let posts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/events",
            axum::routing::post(move || async move {
                let n = posts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if n == 1 {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                let status = if n == 0 { 409 } else { 200 };
                (
                    StatusCode::from_u16(status).unwrap(),
                    axum::Json(serde_json::json!({ "error": "not yet" })),
                )
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        base
    }

    /// A refusal counts only once its line leaves the spool: a replay cut short judges the
    /// line again, and that answer may differ.
    #[tokio::test]
    async fn a_replay_cut_short_records_no_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool.jsonl");
        let c = Client::new(&flaky_judge().await, "tok".into(), spool);
        c.queue(&block(1)).unwrap();
        c.queue(&block(2)).unwrap();
        let cut = tokio::time::timeout(Duration::from_secs(1), c.flush_spool()).await;
        assert!(cut.is_err(), "cancelled mid-replay");
        assert!(c.verdicts().unwrap().is_empty());
        assert_eq!(c.flush_spool().await.unwrap().sent, 2);
        assert!(c.verdicts().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_torn_verdict_line_does_not_swallow_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool.jsonl");
        // Torn inside a multi-byte character, as a full disk would leave it.
        std::fs::write(
            spool.with_extension("verdicts.jsonl"),
            b"{\"id\":\"x\",\"why\":\"\xd0",
        )
        .unwrap();
        let c = Client::new(&flaky_judge().await, "tok".into(), spool);
        let e = block(1);
        c.queue(&e).unwrap();
        assert_eq!(c.flush_spool().await.unwrap().rejected, 1);
        let ids: Vec<_> = c.verdicts().unwrap().into_iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![e.id]);
    }

    #[tokio::test]
    async fn all_events_reads_past_the_first_page() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let _hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), dir.path().join("spool"));
        for i in 0..1003 {
            c.write(&block(i)).await.unwrap();
        }
        assert_eq!(c.events_after(None).await.unwrap().len(), 1000);
        assert_eq!(c.all_events().await.unwrap().len(), 1003);
    }

    #[tokio::test]
    async fn http_status_codes() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hub = start_hub(listener, &dir.path().join("hub.db")).await;
        let c = Client::new(&base, "tok".into(), dir.path().join("spool.jsonl"));
        let status = |r: Result<bool>| r.unwrap_err().downcast::<Refused>().unwrap().status;

        let assign = |who: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: who.into(),
                },
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: who.into(),
                    lead: None,
                }),
            )
            .task("task:p/1")
        };
        assert!(!c.write_exclusive(&assign("agent:h/s/a")).await.unwrap());
        assert_eq!(
            status(c.write_exclusive(&assign("agent:h/s/b")).await),
            StatusCode::CONFLICT
        );

        // Invalid events are refused locally, never sent or spooled.
        let mut human = block(1);
        human.actor.kind = ActorKind::Human;
        let err = c.write(&human).await.unwrap_err().to_string();
        assert!(err.contains("Forbidden"), "{err}");
        let mut big = block(4);
        if let Known::BlockerRaised(b) = &mut big.body {
            b.what = "x".repeat(MAX_EVENT_BYTES);
        }
        assert!(c.write(&big).await.is_err());
        assert!(
            !dir.path().join("spool.jsonl").exists(),
            "nothing was spooled"
        );

        let bad = Client::new(&base, "wrong".into(), dir.path().join("spool2.jsonl"));
        let err = bad
            .write_exclusive(&block(2))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("401"), "{err}");

        // The feed: backlog first, then live. The live write waits until the backlog event has
        // arrived, so the stream is subscribed and the event must come from the broadcast.
        let mut seen = Vec::new();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut tx = Some(tx);
        let follow = c.follow(None, |e| {
            seen.push(e.id);
            if let Some(tx) = tx.take() {
                let _ = tx.send(());
            }
            if seen.len() == 2 {
                Err(anyhow!("enough"))
            } else {
                Ok(())
            }
        });
        let live = block(3);
        let (r, _) = tokio::join!(follow, async {
            rx.await.unwrap();
            c.write(&live).await.unwrap()
        });
        assert!(r.is_err());
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[1], live.id);
        hub.abort();
    }
}
