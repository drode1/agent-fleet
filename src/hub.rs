//! `agent-fleet hub`: the log, the fold, and the one sequencer for exclusive writes, over HTTP + SSE.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use axum::extract::{Extension, Query, Request, State as AxState};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

use crate::event::{self, ActorKind, Known, Reject};
use crate::state::State;
use crate::stats::{self, Dist};
use crate::store::{Store, UnknownCursor};

/// How many recent `POST /events` timings the hub keeps for its percentiles.
const TIMINGS: usize = 1000;

pub struct Hub {
    store: Store,
    state: State,
    tx: broadcast::Sender<(String, String)>,
    started: Instant,
    /// Lock wait + validation + append of recent posts, µs.
    post_us: VecDeque<u64>,
    /// Posts by outcome since start: `accepted`, `duplicate`, or the status code.
    outcomes: BTreeMap<&'static str, u64>,
}

#[derive(Debug, PartialEq)]
pub struct Accepted {
    pub id: String,
    pub duplicate: bool,
}

/// Folds the whole log. The hub only ever appends events it validated: one it cannot fold now
/// means the binary and the log drifted apart, and a skipped `task.assigned` would let a task be
/// granted twice.
fn fold_log(store: &Store) -> Result<State> {
    let state = State::fold(&store.all()?);
    if state.unknown > 0 {
        bail!(
            "the log holds {} events this hub cannot read; run the build that wrote them",
            state.unknown
        );
    }
    Ok(state)
}

/// `agent-fleet hub --check`: whether this binary can start a hub on the log at `db` and the
/// token table at `tokens`, reading both and writing neither: the checks `serve` makes before it
/// listens. Returns how many events the log holds.
pub fn check(db: &Path, tokens: &Path) -> Result<u64> {
    let store = Store::open_readonly(db)?;
    fold_log(&store)?;
    // The shared token is read (or made) by the real start; its table is parsed by this binary.
    Tokens::load(String::new(), tokens)?;
    store.len()
}

impl Hub {
    pub fn new(store: Store) -> Result<Self> {
        let state = fold_log(&store)?;
        Ok(Self {
            store,
            state,
            tx: broadcast::channel(4096).0,
            started: Instant::now(),
            post_us: VecDeque::with_capacity(TIMINGS),
            outcomes: BTreeMap::new(),
        })
    }

    fn record(&mut self, outcome: &'static str, started: Instant) {
        if self.post_us.len() == TIMINGS {
            self.post_us.pop_front();
        }
        self.post_us.push_back(started.elapsed().as_micros() as u64);
        *self.outcomes.entry(outcome).or_default() += 1;
    }

    /// The hub's own vitals plus `stats::compute` over the last `window`.
    pub fn stats(&self, window: chrono::Duration) -> anyhow::Result<Value> {
        let (max_rss_kb, cpu_ms) = stats::self_usage();
        let log = stats::compute(&self.store.all_with_arrival()?, chrono::Utc::now(), window);
        Ok(json!({
            "hub": {
                "uptime_s": self.started.elapsed().as_secs(),
                "max_rss_kb": max_rss_kb,
                "cpu_ms": cpu_ms,
                "events": self.store.len()?,
                "db_bytes": self.store.bytes()?,
                "followers": self.tx.receiver_count(),
                "post_us": Dist::of(self.post_us.iter().copied().collect()),
                "outcomes": self.outcomes,
            },
            "log": log,
        }))
    }

    /// Validates and appends one event posted with a token of `scope`. Runs under the hub lock,
    /// so the 409 check and the append are one step: this is the sequencer.
    pub fn submit_as(&mut self, raw: &Value, scope: &Scope) -> Result<Accepted, Reject> {
        let internal = |err: anyhow::Error| Reject::Internal(err.to_string());
        // A known id is acknowledged before anything else, so replaying an event this hub
        // already accepted never fails, even if the rules have tightened since.
        if let Some(id) = raw["id"].as_str()
            && self.store.contains(id).map_err(internal)?
        {
            return Ok(Accepted {
                id: id.to_string(),
                duplicate: true,
            });
        }
        let mut e = event::parse_strict(raw)?;
        if !scope.may_post(&e.actor) {
            return Err(Reject::Forbidden(format!(
                "this token may not post as {}",
                e.actor.id
            )));
        }
        if matches!(e.body, Known::SpawnFollowup(_)) {
            let spawn =
                e.re.as_deref()
                    .ok_or_else(|| Reject::BadRequest("spawn followup needs re".into()))?;
            let history = self
                .store
                .after(Some(spawn), usize::MAX >> 1)
                .map_err(internal)?;
            e = crate::spawn::spawn_recovery::materialize(&self.state, &history, e)?;
        }
        // This destructive operator operation is not available to host/agent-scoped
        // credentials: those scopes identify a machine, not an individual operator.
        match &e.body {
            Known::WorktreePathRetireRequested(d) => {
                if !matches!(scope, Scope::Shared(_)) {
                    return Err(Reject::Forbidden(
                        "path retirement requires the operator token".into(),
                    ));
                }
                if e.actor.id != "human:operator" {
                    return Err(Reject::Forbidden(
                        "path retirement is authored only by the authenticated operator".into(),
                    ));
                }
                let p = Path::new(&d.path);
                if d.host.is_empty()
                    || d.server.is_empty()
                    || d.host.contains('/')
                    || d.server.contains('/')
                    || !p.is_absolute()
                    || p.components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                    || !matches!(
                        d.decide.as_deref(),
                        None | Some("delete") | Some("stash") | Some("keep")
                    )
                {
                    return Err(Reject::BadRequest("invalid path retirement request".into()));
                }
                let skew = chrono::Utc::now() - e.ts;
                if skew < chrono::Duration::minutes(-1) || skew > chrono::Duration::minutes(15) {
                    return Err(Reject::Conflict("path retirement request is stale".into()));
                }
            }
            Known::WorktreeRetiring(d)
                if e.re
                    .as_ref()
                    .is_some_and(|id| self.state.path_retires.contains_key(id)) =>
            {
                let request = &self.state.path_retires[e.re.as_ref().expect("checked")];
                if e.actor.id != format!("host:{}", request.request.host)
                    || d.host != request.request.host
                    || d.by != d.host
                    || d.path != request.request.path
                    || !matches!(request.phase, crate::state::PathRetirePhase::Requested)
                    || self
                        .state
                        .retiring
                        .contains_key(&crate::state::worktree_key(&d.host, &d.path))
                    || chrono::Utc::now() - request.since > chrono::Duration::minutes(15)
                    || chrono::Utc::now() < request.since - chrono::Duration::minutes(1)
                    || d.at < request.since - chrono::Duration::minutes(1)
                    || (chrono::Utc::now() - d.at).num_seconds().abs() > 60
                {
                    return Err(Reject::Conflict(
                        "path retirement attempt is not available".into(),
                    ));
                }
            }
            Known::WorktreePathRetireResult(d) => {
                let request = e
                    .re
                    .as_ref()
                    .and_then(|id| self.state.path_retires.get(id))
                    .ok_or_else(|| Reject::Conflict("unknown path retirement request".into()))?;
                if e.actor.id != format!("host:{}", request.request.host)
                    || d.host != request.request.host
                    || d.path != request.request.path
                    || !(matches!(request.phase, crate::state::PathRetirePhase::Running { at } if d.attempt == Some(at))
                        || matches!(request.phase, crate::state::PathRetirePhase::Requested)
                            && d.attempt.is_none()
                            && (!d.ok || request.request.decide.as_deref() == Some("keep")))
                {
                    return Err(Reject::Conflict(
                        "path retirement result does not match its attempt".into(),
                    ));
                }
            }
            _ => {}
        }
        // Assignment, release and every task-state write move through the same ownership table
        // the fold uses: the sequencer refuses what the table does not list.
        if let Some(why) = self.state.refuses_task_event(&e.clone().into_event()) {
            return Err(Reject::Conflict(why));
        }
        // A handoff request is sequenced through its target incarnation's one table too: a
        // second initiator's request is refused here, not merely ignored after it logged (#640).
        if let Some(why) = self.state.refuses_handoff_request(&e.clone().into_event()) {
            return Err(Reject::Conflict(why));
        }
        // A withdrawal decides nothing, but it still closes someone's ask: only the asker, an
        // agent on its lead chain or the root coordinator may write it, and only while the ask
        // is undecided.
        if let (Known::AskWithdrawn(_), Some(ask)) = (&e.body, &e.re) {
            if self.state.answers.contains_key(ask) {
                return Err(Reject::Conflict(format!("{ask} is already answered")));
            }
            if self.state.withdrawn.contains_key(ask) {
                return Err(Reject::Conflict(format!("{ask} is already withdrawn")));
            }
            match self.state.asks.get(ask) {
                None => return Err(Reject::BadRequest(format!("no open ask {ask}"))),
                Some(a) if !self.state.may_withdraw(&e.actor.id, a) => {
                    return Err(Reject::Forbidden(format!(
                        "{} is not the asker, on its lead chain or the root coordinator (a host's escalation: a host or the root coordinator)",
                        e.actor.id
                    )));
                }
                _ => {}
            }
        }
        self.append(e.into_event())
    }

    fn append(&mut self, e: event::Event) -> Result<Accepted, Reject> {
        let internal = |err: anyhow::Error| Reject::Internal(err.to_string());
        self.store.append(&e).map_err(internal)?;
        self.state.apply(&e);
        let json = serde_json::to_string(&e).map_err(|err| internal(err.into()))?;
        let _ = self.tx.send((e.id.clone(), json));
        Ok(Accepted {
            id: e.id,
            duplicate: false,
        })
    }

    /// The board's human channel: the operator answers an open Inbox question. Appends the
    /// doorbell to the asker (`msg.sent`) and then `ask.answered` naming it, under one lock, so
    /// the answer is never recorded without its message. `approve` makes it an approval of the
    /// exact question text. Only an ask in the Inbox (a lead's or the coordinator's) can be answered.
    pub fn answer(&mut self, ask: &str, answer: &str, approve: bool) -> Result<Accepted, Reject> {
        if self.state.answers.contains_key(ask) {
            return Err(Reject::Conflict(format!("{ask} is already answered")));
        }
        let Some(open) = self.state.asks.get(ask).cloned() else {
            return Err(Reject::BadRequest(format!("no open ask {ask}")));
        };
        if !self.state.inbox().iter().any(|i| i.id == ask) {
            return Err(Reject::Forbidden(format!(
                "{} is not a lead; its lead answers for it",
                open.by
            )));
        }
        let answer = answer.trim();
        if answer.is_empty() {
            return Err(Reject::BadRequest("the answer is empty".into()));
        }
        let operator = event::Actor {
            kind: event::ActorKind::Human,
            id: "human:board".into(),
        };
        let msg = event::Envelope::new(
            operator.clone(),
            open.project.clone(),
            Known::MsgSent(event::MsgSent {
                to: open.by.clone(),
                kind: if approve { "APPROVED" } else { "ANSWER" }.into(),
                reference: ask.into(),
                text: if approve {
                    format!("{answer} (approves: {})", open.question)
                } else {
                    answer.into()
                },
                closes: Vec::new(),
                group: None,
            }),
        );
        let mut answered = event::Envelope::new(
            operator,
            open.project.clone(),
            Known::AskAnswered(event::AskAnswered {
                answer: answer.into(),
                approve,
                approves: approve.then(|| open.question.clone()),
                msg: msg.id.clone(),
            }),
        )
        .re(ask);
        answered.task = open.task.clone();
        // Through the same parser as every write, with the human channel open.
        for e in [msg.clone(), answered.clone()] {
            let raw = serde_json::to_value(&e).map_err(|err| Reject::Internal(err.to_string()))?;
            event::parse_human(&raw)?;
        }
        self.append(msg.into_event())?;
        self.append(answered.into_event())
    }
}

/// Which actors a bearer token may post as.
#[derive(Clone, Debug, PartialEq)]
pub enum Scope {
    /// The shared token file: every actor, except a host that has a token of its own (named here).
    Shared(Arc<BTreeSet<String>>),
    /// `host:<name>` in the token table: that host and the agents on it.
    Host(String),
    /// `agent:<name>` in the token table: the agents on that host.
    Agents(String),
}

impl Scope {
    fn may_post(&self, a: &event::Actor) -> bool {
        let host = a.id.strip_prefix("host:");
        let agent_host =
            a.id.strip_prefix("agent:")
                .and_then(|r| r.split('/').next());
        match (self, &a.kind) {
            (Scope::Shared(own), ActorKind::Host) => !host.is_some_and(|h| own.contains(h)),
            (Scope::Shared(_), _) => true,
            (Scope::Host(h), ActorKind::Host) => host == Some(h),
            (Scope::Host(h) | Scope::Agents(h), ActorKind::Agent) => agent_host == Some(h),
            _ => false,
        }
    }
}

fn parse_scope(s: &str) -> Result<Scope> {
    let (kind, name) = s.split_once(':').unwrap_or_default();
    if name.is_empty() || name.contains(|c: char| c == '/' || c.is_whitespace()) {
        bail!("scope {s:?}: expected host:<name> or agent:<name>");
    }
    match kind {
        "host" => Ok(Scope::Host(name.into())),
        "agent" => Ok(Scope::Agents(name.into())),
        _ => bail!("scope {s:?}: expected host:<name> or agent:<name>"),
    }
}

/// The hub's bearer tokens: the shared token file, and the scoped ones in the token table.
pub struct Tokens {
    shared: String,
    scoped: Vec<(String, Scope)>,
    /// Hosts with a `host:` token, which the shared token may no longer post as.
    own: Arc<BTreeSet<String>>,
}

impl Tokens {
    pub fn new(shared: String) -> Self {
        Self {
            shared,
            scoped: Vec::new(),
            own: Arc::default(),
        }
    }

    /// The shared token plus the table's `<scope> <token>` lines; no table is an empty one.
    pub fn load(shared: String, table: &Path) -> Result<Self> {
        let text = match std::fs::read_to_string(table) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(e).with_context(|| format!("read {}", table.display())),
        };
        let mut t = Self::new(shared);
        let mut own = BTreeSet::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // Never echo the line: it holds a token.
            let mut words = line.split_whitespace();
            let (Some(scope), Some(token), None) = (words.next(), words.next(), words.next())
            else {
                bail!("{}:{}: expected `<scope> <token>`", table.display(), n + 1);
            };
            let scope =
                parse_scope(scope).with_context(|| format!("{}:{}", table.display(), n + 1))?;
            if let Scope::Host(h) = &scope {
                own.insert(h.clone());
            }
            t.scoped.push((token.into(), scope));
        }
        t.own = Arc::new(own);
        Ok(t)
    }

    /// Compares against every token, so timing does not tell which one matched.
    fn scope_of(&self, presented: &str) -> Option<Scope> {
        let p = presented.as_bytes();
        let mut found = same(p, self.shared.as_bytes()).then(|| Scope::Shared(self.own.clone()));
        for (t, s) in &self.scoped {
            if same(p, t.as_bytes()) {
                found = Some(s.clone());
            }
        }
        found
    }
}

/// `agent-fleet mint-token`: a new token for `scope` in `out` (mode 0600, never overwritten),
/// and its line in the hub's token table. The hub reads the table when it starts.
pub fn mint(table: &Path, scope: &str, out: &Path) -> Result<()> {
    parse_scope(scope)?;
    let token = crate::client::write_new_token(out)?;
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(table)
        .with_context(|| format!("open {}", table.display()))?;
    writeln!(f, "{scope} {token}")?;
    Ok(())
}

type Shared = Arc<Mutex<Hub>>;

/// How often the hub looks whether its binary was replaced.
const BINARY_POLL: Duration = Duration::from_secs(5);

/// A file's identity (device, inode): a rename over the path gives it a new one.
fn file_id(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).ok()?;
    Some((m.dev(), m.ino()))
}

/// The command that starts this same hub again: the same arguments and environment.
fn restart_command(exe: &Path) -> std::process::Command {
    let mut c = std::process::Command::new(exe);
    c.args(std::env::args_os().skip(1));
    c
}

/// Replaces this process with the new binary: same pid, so a supervisor sees no exit, and with
/// none nothing is lost. Its sockets are close-on-exec, so the new hub binds them again. If the
/// exec fails, exit 75 and let a supervisor start it.
fn restart_in_place(exe: &Path) -> ! {
    use std::os::unix::process::CommandExt;
    let err = restart_command(exe).exec();
    eprintln!(
        "agent-fleet hub: cannot start {}: {err}; exiting",
        exe.display()
    );
    std::process::exit(crate::update::RESTART_STATUS)
}

/// Watches a file's identity. A replacement counts once the same new identity is seen on two
/// polls in a row: a copy still being written (`cargo install` over a running binary, a hand
/// `cp`) changes it more than once.
struct Settle {
    start: Option<(u64, u64)>,
    pending: Option<(u64, u64)>,
}

#[derive(Debug, PartialEq)]
enum Seen {
    Quiet,
    Settling,
    /// A new file that has stayed the same for two polls.
    Replaced((u64, u64)),
}

impl Settle {
    fn new(start: Option<(u64, u64)>) -> Self {
        Settle {
            start,
            pending: None,
        }
    }

    /// `now`: the file's identity this poll; none when it is briefly missing.
    fn step(&mut self, now: Option<(u64, u64)>) -> Seen {
        match now {
            Some(id) if Some(id) != self.start => {
                if self.pending == Some(id) {
                    Seen::Replaced(id)
                } else {
                    self.pending = Some(id);
                    Seen::Settling
                }
            }
            _ => {
                self.pending = None;
                Seen::Quiet
            }
        }
    }
}

/// Calls `changed` once when the file at `path` has been replaced by one that `verify` accepts
/// (a host's self-update renames a new binary over the installed one, and a hub still running the
/// old one would stay on the old code and protocol). Settled but refused (a binary that does not
/// run, a rollback): the hub keeps running, says why once, and looks again only when the file is
/// replaced again. A file that is briefly missing is not a change.
async fn follow_binary<V, Fut>(
    path: PathBuf,
    start: Option<(u64, u64)>,
    poll: Duration,
    retry: Duration,
    verify: V,
    changed: impl FnOnce(),
) where
    V: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<(), crate::update::Refusal>>,
{
    use crate::update::Refusal;
    let mut settle = Settle::new(start);
    // A definite refusal stands until the file is replaced again; one that proved nothing (a
    // timeout, git unavailable) is asked again after `retry`, logged when its reason changes.
    let mut refused: Option<(u64, u64)> = None;
    let mut retry_at: Option<tokio::time::Instant> = None;
    let mut said = String::new();
    loop {
        tokio::time::sleep(poll).await;
        let Seen::Replaced(id) = settle.step(file_id(&path)) else {
            retry_at = None;
            said.clear();
            continue;
        };
        if refused == Some(id) || retry_at.is_some_and(|t| tokio::time::Instant::now() < t) {
            continue;
        }
        let verdict = verify().await;
        let (why, definite) = match &verdict {
            Ok(()) => {
                // The checks took a while: if the file was replaced again meanwhile, what passed
                // is not what would be run. Look at the new one (the settle state sees it).
                if file_id(&path) != Some(id) {
                    continue;
                }
                changed();
                return;
            }
            Err(r) => (r.why().to_string(), matches!(r, Refusal::Definite(_))),
        };
        if said != why {
            eprintln!(
                "agent-fleet hub: {} was replaced but is not followed{}: {why}",
                path.display(),
                if definite { "" } else { " yet" }
            );
            said = why;
        }
        if definite {
            refused = Some(id);
        } else {
            retry_at = Some(tokio::time::Instant::now() + retry);
        }
    }
}

/// How long the new binary may take to read the whole log.
const CHECK_LIMIT: Duration = Duration::from_secs(120);
/// How soon a follow check that proved nothing is run again.
const RETRY: Duration = Duration::from_secs(60);

/// The real check before the exec: the new binary runs and names itself, it is the same commit
/// as this one or built on it (not a rollback; unknown refuses), and it can run this hub's log
/// (`hub --check`, read-only, with this hub's own arguments): replacing the only hub with a
/// binary that cannot start would leave no hub.
async fn followable(exe: &Path) -> Result<(), crate::update::Refusal> {
    followable_with(
        exe,
        Path::new(crate::update::CLONE),
        crate::update::COMMIT,
        CHECK_LIMIT,
    )
    .await
}

async fn followable_with(
    exe: &Path,
    clone: &Path,
    running: Option<&str>,
    limit: Duration,
) -> Result<(), crate::update::Refusal> {
    use crate::update::Refusal;
    // It did not run, or not in time: nothing is proved either way.
    let says = crate::update::binary_says(exe)
        .await
        .map_err(|e| Refusal::Retry(format!("{e:#}")))?;
    crate::update::can_follow(clone, running, &says).await?;
    let mut check = tokio::process::Command::from(restart_command(exe));
    check.arg("--check");
    crate::update::probe(check, limit)
        .await
        .map_err(|e| match e {
            Refusal::Definite(w) => Refusal::Definite(format!("it cannot run this hub's log: {w}")),
            Refusal::Retry(w) => {
                Refusal::Retry(format!("could not run {} hub --check: {w}", exe.display()))
            }
        })
}

/// Serves the hub on every address in `listen`. Once bound, writes one URL to `hub_file`, where
/// this instance's clients look: the loopback one when given, so a client on this host does not
/// depend on the network the other addresses ride (3 Nov: a Tailscale blip cut the hub off from
/// its own host).
pub async fn serve(
    listen: &[SocketAddr],
    db: &Path,
    hub_file: &Path,
    tokens: Tokens,
) -> Result<()> {
    if let Some(a) = listen.iter().find(|a| a.ip().is_unspecified()) {
        bail!("refusing to listen on {a}: bind a specific address (default 127.0.0.1)");
    }
    // Taken before the log loads, which can take a while: a replacement meanwhile is noticed.
    let exe = crate::update::this_exe();
    let started_as = exe.as_ref().ok().and_then(|e| file_id(e));
    let hub = Hub::new(Store::open(db)?)?;
    // With a loopback address to fall back on, an address that will not bind yet (a Tailscale IP
    // before Tailscale is up, 3 Nov) is retried in the background instead of taking the hub down.
    let has_loopback = listen.iter().any(|a| a.ip().is_loopback());
    let mut listeners = Vec::new();
    let mut late = Vec::new();
    for a in listen {
        match tokio::net::TcpListener::bind(a).await {
            Ok(l) => listeners.push(l),
            Err(e)
                if has_loopback
                    && !a.ip().is_loopback()
                    && e.kind() == std::io::ErrorKind::AddrNotAvailable =>
            {
                eprintln!("agent-fleet hub: bind {a}: {e}; retrying every {LATE_BIND_RETRY:?}");
                late.push(*a);
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("bind {a}; if another instance's hub holds it, pass --listen")
                });
            }
        }
    }
    let bound = listeners
        .iter()
        .map(|l| l.local_addr())
        .collect::<std::io::Result<Vec<_>>>()?;
    let shown: Vec<String> = bound.iter().map(|a| format!("http://{a}")).collect();
    eprintln!(
        "agent-fleet hub: {} events in {}, listening on {}",
        hub.store.len()?,
        db.display(),
        shown.join(", ")
    );
    std::fs::write(hub_file, format!("http://{}\n", hub_file_addr(&bound)?))?;
    let shared: Shared = Arc::new(Mutex::new(hub));
    let app = router_shared(shared.clone(), tokens);
    match exe {
        Ok(exe) => {
            let at = exe.clone();
            let check = exe.clone();
            tokio::spawn(follow_binary(
                exe,
                started_as,
                BINARY_POLL,
                RETRY,
                move || {
                    let exe = check.clone();
                    async move { followable(&exe).await }
                },
                move || {
                    // Between requests: one that writes twice (an answer) is not cut in half.
                    let _held = shared.lock().unwrap_or_else(|e| e.into_inner());
                    eprintln!("agent-fleet hub: binary replaced; starting the new one");
                    restart_in_place(&at)
                },
            ));
        }
        Err(e) => eprintln!("agent-fleet hub: cannot follow its binary: {e:#}"),
    }
    let mut set = tokio::task::JoinSet::new();
    for l in listeners {
        let app = app.clone();
        set.spawn(async move { axum::serve(l, app).await });
    }
    for a in late {
        let app = app.clone();
        set.spawn(async move {
            loop {
                tokio::time::sleep(LATE_BIND_RETRY).await;
                if let Ok(l) = tokio::net::TcpListener::bind(a).await {
                    eprintln!("agent-fleet hub: now also listening on http://{a}");
                    return axum::serve(l, app).await;
                }
            }
        });
    }
    if let Some(r) = set.join_next().await {
        r??;
    }
    Ok(())
}

const LATE_BIND_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

/// The address the hub file names: the first loopback one, else the first.
fn hub_file_addr(listen: &[SocketAddr]) -> Result<SocketAddr> {
    listen
        .iter()
        .find(|a| a.ip().is_loopback())
        .or_else(|| listen.first())
        .copied()
        .context("--listen: no address")
}

/// A router whose one token may post as anyone the hub accepts.
pub fn router(hub: Hub, token: String) -> Router {
    scoped_router(hub, Tokens::new(token))
}

pub fn scoped_router(hub: Hub, tokens: Tokens) -> Router {
    router_shared(Arc::new(Mutex::new(hub)), tokens)
}

fn router_shared(hub: Shared, tokens: Tokens) -> Router {
    let api = Router::new()
        .route("/events", post(post_event).get(get_events))
        .route("/events/stream", get(stream))
        .route("/state", get(get_state))
        .route("/stats", get(get_stats))
        .route("/board", get(get_board))
        .route("/board/answer", post(post_answer))
        .route("/schema", get(|| async { Json(event::api_schema()) }))
        .layer(middleware::from_fn_with_state(Arc::new(tokens), auth));
    // The board page holds no data: it asks for the token and reads `/board` with it.
    Router::new()
        .route("/", get(board_page))
        .merge(api)
        .with_state(hub)
}

async fn board_page() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        BOARD,
    )
        .into_response()
}

/// What the board shows: the state, `doctor`'s findings, and which worktree each agent is in.
async fn get_board(AxState(hub): AxState<Shared>) -> Response {
    let hub = hub.lock().unwrap();
    let (s, now) = (&hub.state, chrono::Utc::now());
    let worktree_of: BTreeMap<&String, &String> = s
        .agents
        .iter()
        .filter_map(|(id, a)| Some((id, crate::doctor::worktree_of(s, a)?.0)))
        .collect();
    Json(json!({
        "now": now,
        "state": s,
        "findings": crate::doctor::findings(s, now),
        "worktree_of": worktree_of,
        "inbox": s.inbox(),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct AnswerBody {
    ask: String,
    answer: String,
    #[serde(default)]
    approve: bool,
}

/// The one way a human writes: the holder of the shared token answers an Inbox question from
/// the board. A scoped token is a host's or an agent's, never the operator's.
async fn post_answer(
    AxState(hub): AxState<Shared>,
    Extension(scope): Extension<Scope>,
    Json(b): Json<AnswerBody>,
) -> Response {
    if !matches!(scope, Scope::Shared(_)) {
        return error(
            StatusCode::FORBIDDEN,
            "only the shared token answers the board",
        );
    }
    let result = hub.lock().unwrap().answer(&b.ask, &b.answer, b.approve);
    match result {
        Ok(a) => Json(json!({ "id": a.id })).into_response(),
        Err(Reject::BadRequest(m)) => error(StatusCode::BAD_REQUEST, &m),
        Err(Reject::Forbidden(m)) => error(StatusCode::FORBIDDEN, &m),
        Err(Reject::Conflict(m)) => error(StatusCode::CONFLICT, &m),
        Err(Reject::Internal(m)) => error(StatusCode::INTERNAL_SERVER_ERROR, &m),
    }
}

async fn auth(AxState(tokens): AxState<Arc<Tokens>>, mut req: Request, next: Next) -> Response {
    let scope = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .and_then(|t| tokens.scope_of(t));
    let Some(scope) = scope else {
        return error(StatusCode::UNAUTHORIZED, "missing or wrong bearer token");
    };
    req.extensions_mut().insert(scope);
    next.run(req).await
}

/// Constant-time comparison, so response timing does not leak how much of a guess was right.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn error(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

/// 410 for a cursor this log does not have (the follower should start over), 500 otherwise.
fn read_error(e: anyhow::Error) -> Response {
    let status = if e.is::<UnknownCursor>() {
        StatusCode::GONE
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    error(status, &e.to_string())
}

/// A `review.verdict`'s `at_head` is the hub's own observation of the PR: whatever the writer
/// claimed is dropped, so a stale or forged claim cannot outrank a kept verdict (#627). Err: the
/// head could not be read, so the verdict cannot be ranked.
async fn stamp_at_head(gh: &str, raw: &mut Value) -> Result<(), String> {
    if raw["type"].as_str() != Some("review.verdict") {
        return Ok(());
    }
    let Some(data) = raw.get_mut("data").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    data.remove("at_head");
    let (Some(repo), Some(pr), Some(sha)) = (
        data.get("repo").and_then(Value::as_str),
        data.get("pr").and_then(Value::as_u64),
        data.get("sha").and_then(Value::as_str),
    ) else {
        return Ok(());
    };
    let at_head = crate::merge::is_live_head(gh, repo, pr, sha)
        .await
        .map_err(|why| format!("hub could not read the PR head: {why}"))?;
    data.insert("at_head".into(), at_head.into());
    Ok(())
}

/// Stamp, then sequence. The stamp runs before the lock: `gh` is a network call.
async fn take(hub: &Shared, gh: &str, mut raw: Value, scope: &Scope) -> Result<Accepted, Reject> {
    let stamped = stamp_at_head(gh, &mut raw).await;
    let mut h = hub.lock().unwrap();
    if let Err(why) = stamped {
        // A replay of an event already in the log is still acknowledged.
        let known = match raw["id"].as_str() {
            Some(id) => h
                .store
                .contains(id)
                .map_err(|e| Reject::Internal(e.to_string()))?,
            None => false,
        };
        if !known {
            return Err(Reject::Conflict(why));
        }
    }
    h.submit_as(&raw, scope)
}

async fn post_event(
    AxState(hub): AxState<Shared>,
    Extension(scope): Extension<Scope>,
    Json(raw): Json<Value>,
) -> Response {
    let started = Instant::now();
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    let result = take(&hub, &gh, raw, &scope).await;
    let mut h = hub.lock().unwrap();
    let outcome = match &result {
        Ok(a) if a.duplicate => "duplicate",
        Ok(_) => "accepted",
        Err(Reject::BadRequest(_)) => "400",
        Err(Reject::Forbidden(_)) => "403",
        Err(Reject::Conflict(_)) => "409",
        Err(Reject::Internal(_)) => "500",
    };
    h.record(outcome, started);
    drop(h);
    match result {
        Ok(a) => Json(json!({ "id": a.id, "duplicate": a.duplicate })).into_response(),
        Err(Reject::BadRequest(m)) => error(StatusCode::BAD_REQUEST, &m),
        Err(Reject::Forbidden(m)) => error(StatusCode::FORBIDDEN, &m),
        Err(Reject::Conflict(m)) => error(StatusCode::CONFLICT, &m),
        Err(Reject::Internal(m)) => error(StatusCode::INTERNAL_SERVER_ERROR, &m),
    }
}

#[derive(Deserialize)]
struct Cursor {
    after: Option<String>,
    limit: Option<usize>,
}

async fn get_events(AxState(hub): AxState<Shared>, Query(q): Query<Cursor>) -> Response {
    let events = hub
        .lock()
        .unwrap()
        .store
        .after(q.after.as_deref(), q.limit.unwrap_or(1000));
    match events {
        Ok(v) => Json(v).into_response(),
        Err(e) => read_error(e),
    }
}

async fn get_state(AxState(hub): AxState<Shared>) -> Response {
    Json(hub.lock().unwrap().state.clone()).into_response()
}

#[derive(Deserialize)]
struct Window {
    /// Seconds back from now; a day by default.
    since: Option<i64>,
}

async fn get_stats(AxState(hub): AxState<Shared>, Query(q): Query<Window>) -> Response {
    let window = chrono::Duration::seconds(q.since.unwrap_or(86_400));
    match hub.lock().unwrap().stats(window) {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// The backlog after the cursor, then live events. Subscribing and reading the backlog happen
/// under the hub lock, so nothing is missed or sent twice between the two.
async fn stream(AxState(hub): AxState<Shared>, Query(q): Query<Cursor>) -> Response {
    let (backlog, rx) = {
        let hub = hub.lock().unwrap();
        let rx = hub.tx.subscribe();
        match hub.store.after(q.after.as_deref(), usize::MAX >> 1) {
            Ok(backlog) => (backlog, rx),
            Err(e) => return read_error(e),
        }
    };
    let backlog = backlog
        .into_iter()
        .map(|e| (e.id.clone(), serde_json::to_string(&e).unwrap_or_default()));
    // A lagging subscriber ends its stream instead of skipping events; it reconnects with its cursor.
    let live = BroadcastStream::new(rx)
        .take_while(|r| std::future::ready(r.is_ok()))
        .filter_map(|r| std::future::ready(r.ok()));
    let events = tokio_stream::iter(backlog)
        .chain(live)
        .map(|(id, json)| Ok::<_, Infallible>(SseEvent::default().id(id).data(json)));
    Sse::new(events)
        .keep_alive(KeepAlive::default())
        .into_response()
}

const BOARD: &str = include_str!("board.html");

#[cfg(test)]
mod tests {
    /// #504: the board reads the maps `/state` serves; a removed one throws on every render.
    #[test]
    fn the_board_reads_tells_from_the_mail_map() {
        let state = serde_json::to_value(crate::state::State::default()).unwrap();
        assert!(state.get("mail").is_some());
        for gone in ["s.msgs", "s.unread", "s.digested", "s.read["] {
            assert!(!super::BOARD.contains(gone), "{gone}");
        }
        assert!(super::BOARD.contains("s.mail"));
    }

    #[tokio::test]
    async fn a_file_replaced_again_while_it_was_being_checked_is_checked_again_before_the_exec() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("agent-fleet");
        std::fs::write(&exe, "old").unwrap();
        std::fs::hard_link(&exe, dir.path().join("held")).unwrap();
        let (changed, asked) = (
            std::sync::Arc::new(AtomicBool::new(false)),
            std::sync::Arc::new(AtomicUsize::new(0)),
        );
        let (flag, count, path) = (changed.clone(), asked.clone(), exe.clone());
        let dir_path = dir.path().to_path_buf();
        let task = tokio::spawn(follow_binary(
            exe.clone(),
            file_id(&exe),
            Duration::from_millis(10),
            Duration::from_millis(10),
            move || {
                let n = count.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // A second rename lands while the first is being checked.
                    let again = dir_path.join(".again");
                    std::fs::write(&again, "again").unwrap();
                    std::fs::rename(&again, &path).unwrap();
                }
                async { Ok(()) }
            },
            move || flag.store(true, Ordering::SeqCst),
        ));
        let first = dir.path().join(".first");
        std::fs::write(&first, "first").unwrap();
        std::fs::rename(&first, &exe).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("followed the one that was in place after the checks")
            .unwrap();
        assert!(changed.load(Ordering::SeqCst));
        assert_eq!(
            asked.load(Ordering::SeqCst),
            2,
            "checked twice: once per file"
        );
    }

    #[test]
    fn the_check_reads_the_token_table_this_binary_would_start_with() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        drop(Store::open(&db).unwrap());
        let table = dir.path().join("hub-tokens");
        assert_eq!(check(&db, &table).unwrap(), 0, "no table is an empty one");
        std::fs::write(&table, "# tokens\nhost:mac s3cret\n").unwrap();
        assert_eq!(check(&db, &table).unwrap(), 0);
        std::fs::write(&table, "bogus:scope tok\n").unwrap();
        let e = check(&db, &table).unwrap_err();
        assert!(format!("{e:#}").contains("bogus"), "{e:#}");
    }

    /// A clone with two commits and a fake binary: `--version` says `says`; anything else is the
    /// check, which records its arguments and exits `code` (after `sleep` seconds).
    struct Follow {
        _dir: tempfile::TempDir,
        clone: PathBuf,
        exe: PathBuf,
        argv: PathBuf,
        old: String,
        new: String,
    }

    fn follow_fx() -> Follow {
        let dir = tempfile::tempdir().unwrap();
        let clone = dir.path().join("clone");
        std::fs::create_dir(&clone).unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&clone)
                .args(["-c", "commit.gpgsign=false"])
                .args(args)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@t")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@t")
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["commit", "-q", "--allow-empty", "-m", "one"]);
        let old = git(&["rev-parse", "HEAD"]);
        git(&["commit", "-q", "--allow-empty", "-m", "two"]);
        let new = git(&["rev-parse", "HEAD"]);
        let (exe, argv) = (dir.path().join("agent-fleet"), dir.path().join("argv"));
        Follow {
            _dir: dir,
            clone,
            exe,
            argv,
            old,
            new,
        }
    }

    fn script(f: &Follow, says: &str, code: i32, sleep: u32) {
        let body = format!(
            "#!/bin/sh\ncase \"$1\" in --version) echo 'agent-fleet 0.1.0 {says}'; exit 0;; esac\n\
             echo \"$@\" > {}\nsleep {sleep}\necho boom >&2\nexit {code}\n",
            f.argv.display()
        );
        crate::write_script(&f.exe, &body);
    }

    #[tokio::test]
    async fn the_new_binary_must_pass_the_check_with_the_hubs_own_arguments_to_be_followed() {
        use crate::update::Refusal;
        let f = follow_fx();
        let limit = Duration::from_secs(5);
        script(&f, &f.new, 0, 0);
        followable_with(&f.exe, &f.clone, Some(&f.old), limit)
            .await
            .unwrap();
        let said = std::fs::read_to_string(&f.argv).unwrap();
        assert!(
            said.trim_end().ends_with("--check"),
            "ran the check: {said:?}"
        );
        // The check fails: definite, and it says why.
        script(&f, &f.new, 1, 0);
        let e = followable_with(&f.exe, &f.clone, Some(&f.old), limit)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Refusal::Definite(w) if w.contains("cannot run this hub's log") && w.contains("boom")),
            "{e:?}"
        );
        // It does not finish in time: nothing proved, ask again.
        script(&f, &f.new, 0, 30);
        let e = followable_with(&f.exe, &f.clone, Some(&f.old), Duration::from_millis(300))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Refusal::Retry(w) if w.contains("hub --check")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn an_older_build_is_refused_before_it_is_ever_asked_to_check_the_log() {
        use crate::update::Refusal;
        let f = follow_fx();
        script(&f, &f.old, 0, 0);
        let e = followable_with(&f.exe, &f.clone, Some(&f.new), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(matches!(e, Refusal::Definite(_)), "{e:?}");
        assert!(!f.argv.exists(), "the check was not run");
    }

    #[tokio::test]
    async fn a_check_that_proved_nothing_is_asked_again_and_a_definite_refusal_is_not() {
        use crate::update::Refusal;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("agent-fleet");
        std::fs::write(&exe, "old").unwrap();
        std::fs::hard_link(&exe, dir.path().join("held")).unwrap();
        let (changed, asked) = (
            std::sync::Arc::new(AtomicBool::new(false)),
            std::sync::Arc::new(AtomicUsize::new(0)),
        );
        let (flag, count) = (changed.clone(), asked.clone());
        let task = tokio::spawn(follow_binary(
            exe.clone(),
            file_id(&exe),
            Duration::from_millis(10),
            Duration::from_millis(50),
            move || {
                let n = count.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 2 {
                        Err(Refusal::Retry("git timed out".into()))
                    } else {
                        Ok(())
                    }
                }
            },
            move || flag.store(true, Ordering::SeqCst),
        ));
        let new = dir.path().join(".new");
        std::fs::write(&new, "new").unwrap();
        std::fs::rename(&new, &exe).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("retried until it could tell")
            .unwrap();
        assert!(changed.load(Ordering::SeqCst));
        assert_eq!(
            asked.load(Ordering::SeqCst),
            3,
            "twice nothing proved, then yes"
        );
    }

    #[test]
    fn a_replacement_counts_only_once_the_same_new_file_stays_for_two_polls() {
        let (old, a, b) = (Some((1, 1)), Some((1, 2)), Some((1, 3)));
        let mut w = Settle::new(old);
        assert_eq!(w.step(old), Seen::Quiet);
        assert_eq!(w.step(a), Seen::Settling, "first sight of a new file");
        assert_eq!(
            w.step(b),
            Seen::Settling,
            "it changed again: still being written"
        );
        assert_eq!(w.step(b), Seen::Replaced((1, 3)));
        // Missing or back to the old one in between: start over.
        let mut w = Settle::new(old);
        assert_eq!(w.step(a), Seen::Settling);
        assert_eq!(w.step(None), Seen::Quiet);
        assert_eq!(w.step(a), Seen::Settling);
        assert_eq!(w.step(old), Seen::Quiet);
        assert_eq!(w.step(a), Seen::Settling);
    }

    #[tokio::test]
    async fn a_replacement_that_is_refused_is_kept_out_once_and_a_later_good_one_is_followed() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("agent-fleet");
        std::fs::write(&exe, "old").unwrap();
        std::fs::hard_link(&exe, dir.path().join("held")).unwrap();
        let (changed, asked) = (
            std::sync::Arc::new(AtomicBool::new(false)),
            std::sync::Arc::new(AtomicUsize::new(0)),
        );
        let (flag, count) = (changed.clone(), asked.clone());
        let task = tokio::spawn(follow_binary(
            exe.clone(),
            file_id(&exe),
            Duration::from_millis(10),
            Duration::from_millis(10),
            move || {
                let n = count.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Err(crate::update::Refusal::Definite("half written".to_string()))
                    } else {
                        Ok(())
                    }
                }
            },
            move || flag.store(true, Ordering::SeqCst),
        ));
        let put = |name: &str, body: &str| {
            let new = dir.path().join(name);
            std::fs::write(&new, body).unwrap();
            std::fs::rename(&new, &exe).unwrap();
        };
        put(".a", "a");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!changed.load(Ordering::SeqCst), "refused: keeps running");
        assert_eq!(
            asked.load(Ordering::SeqCst),
            1,
            "asked once, not every poll"
        );
        std::fs::hard_link(&exe, dir.path().join("held-a")).unwrap();
        put(".b", "b");
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("followed the next one")
            .unwrap();
        assert!(changed.load(Ordering::SeqCst));
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn the_hub_restarts_as_the_same_command() {
        let c = restart_command(Path::new("/opt/agent-fleet"));
        assert_eq!(c.get_program(), "/opt/agent-fleet");
        let args: Vec<_> = c.get_args().collect();
        let mine: Vec<_> = std::env::args_os().skip(1).collect();
        assert_eq!(args, mine.iter().map(|a| a.as_os_str()).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn the_hub_follows_its_binary_and_ignores_a_file_that_is_briefly_missing() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("agent-fleet");
        std::fs::write(&exe, "old").unwrap();
        // Keep the old file's inode taken, as the running hub does: a filesystem reuses a freed
        // one for the next file.
        std::fs::hard_link(&exe, dir.path().join("held")).unwrap();
        let changed = std::sync::Arc::new(AtomicBool::new(false));
        let flag = changed.clone();
        let task = tokio::spawn(follow_binary(
            exe.clone(),
            file_id(&exe),
            Duration::from_millis(10),
            Duration::from_millis(10),
            || async { Ok(()) },
            move || flag.store(true, Ordering::SeqCst),
        ));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!changed.load(Ordering::SeqCst), "untouched: no change");
        std::fs::remove_file(&exe).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!changed.load(Ordering::SeqCst), "missing is not replaced");
        // A self-update writes the new binary beside it and renames it over.
        let new = dir.path().join(".new");
        std::fs::write(&new, "new").unwrap();
        std::fs::rename(&new, &exe).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("noticed")
            .unwrap();
        assert!(changed.load(Ordering::SeqCst));
    }

    use super::*;
    use crate::event::*;

    fn hub() -> Hub {
        Hub::new(Store::memory().unwrap()).unwrap()
    }

    impl Hub {
        /// Posted with the shared token and no host holding its own.
        fn submit(&mut self, raw: &Value) -> Result<Accepted, Reject> {
            self.submit_as(raw, &Scope::Shared(Arc::default()))
        }
    }

    #[test]
    fn path_retire_requests_cannot_share_a_claim_or_impersonate_a_host() {
        use std::sync::{Barrier, Mutex};
        let shared = Scope::Shared(Arc::default());
        let agent_scope = Scope::Agents("h".into());
        let actor = Actor {
            kind: ActorKind::Human,
            id: "human:operator".into(),
        };
        let mk_request = || {
            Envelope::new(
                actor.clone(),
                "p",
                Known::WorktreePathRetireRequested(WorktreePathRetireRequested {
                    host: "h".into(),
                    server: "s".into(),
                    path: "/work/tree".into(),
                    decide: None,
                }),
            )
        };
        let first = mk_request();
        let second = mk_request();
        let mut hub = hub();
        let raw = serde_json::to_value(&first).unwrap();
        assert!(matches!(
            hub.submit_as(&raw, &agent_scope),
            Err(Reject::Forbidden(_))
        ));
        hub.submit_as(&raw, &shared).unwrap();
        hub.submit_as(&serde_json::to_value(&second).unwrap(), &shared)
            .unwrap();
        let hub = Arc::new(Mutex::new(hub));
        let barrier = Arc::new(Barrier::new(2));
        let ids = [first.id.clone(), second.id.clone()];
        let results = std::thread::scope(|scope| {
            ids.iter()
                .map(|id| {
                    let hub = hub.clone();
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        let event = Envelope::new(
                            Actor {
                                kind: ActorKind::Host,
                                id: "host:h".into(),
                            },
                            "p",
                            Known::WorktreeRetiring(WorktreeRetiring {
                                host: "h".into(),
                                path: "/work/tree".into(),
                                by: "h".into(),
                                at: chrono::Utc::now(),
                                agent: None,
                            }),
                        )
                        .re(id);
                        barrier.wait();
                        hub.lock()
                            .unwrap()
                            .submit_as(
                                &serde_json::to_value(event).unwrap(),
                                &Scope::Host("h".into()),
                            )
                            .is_ok()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|j| j.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(results.iter().filter(|x| **x).count(), 1);
        let mut hub = hub.lock().unwrap();
        let winner = ids
            .iter()
            .find(|id| {
                matches!(
                    hub.state.path_retires[*id].phase,
                    crate::state::PathRetirePhase::Running { .. }
                )
            })
            .unwrap();
        let forged = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:other".into(),
            },
            "p",
            Known::WorktreePathRetireResult(WorktreePathRetireResult {
                host: "h".into(),
                path: "/work/tree".into(),
                ok: false,
                text: "x".into(),
                attempt: None,
            }),
        )
        .re(winner);
        assert!(
            hub.submit_as(
                &serde_json::to_value(forged).unwrap(),
                &Scope::Host("other".into())
            )
            .is_err()
        );
    }

    #[test]
    fn path_retire_refuses_stale_forged_and_premature_results() {
        let mut hub = hub();
        let shared = Scope::Shared(Arc::default());
        let make = |host: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Human,
                    id: "human:operator".into(),
                },
                "p",
                Known::WorktreePathRetireRequested(WorktreePathRetireRequested {
                    host: host.into(),
                    server: "s".into(),
                    path: "/w/t".into(),
                    decide: None,
                }),
            )
        };
        let mut forged = make("h");
        forged.actor.id = "human:other".into();
        assert!(matches!(
            hub.submit_as(&serde_json::to_value(forged).unwrap(), &shared),
            Err(Reject::Forbidden(_))
        ));
        let mut stale = make("h");
        stale.ts -= chrono::Duration::minutes(16);
        assert!(matches!(
            hub.submit_as(&serde_json::to_value(stale).unwrap(), &shared),
            Err(Reject::Conflict(_))
        ));
        let request = make("h");
        hub.submit_as(&serde_json::to_value(&request).unwrap(), &shared)
            .unwrap();
        let result = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::WorktreePathRetireResult(WorktreePathRetireResult {
                host: "h".into(),
                path: "/w/t".into(),
                ok: true,
                text: "done".into(),
                attempt: None,
            }),
        )
        .re(&request.id);
        assert!(matches!(
            hub.submit_as(
                &serde_json::to_value(result).unwrap(),
                &Scope::Host("h".into())
            ),
            Err(Reject::Conflict(_))
        ));
        let old_attempt = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::WorktreeRetiring(WorktreeRetiring {
                host: "h".into(),
                path: "/w/t".into(),
                by: "h".into(),
                at: chrono::Utc::now() - chrono::Duration::minutes(2),
                agent: None,
            }),
        )
        .re(&request.id);
        assert!(matches!(
            hub.submit_as(
                &serde_json::to_value(old_attempt).unwrap(),
                &Scope::Host("h".into())
            ),
            Err(Reject::Conflict(_))
        ));
        hub.state.path_retires.get_mut(&request.id).unwrap().since -= chrono::Duration::minutes(16);
        let late = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::WorktreeRetiring(WorktreeRetiring {
                host: "h".into(),
                path: "/w/t".into(),
                by: "h".into(),
                at: chrono::Utc::now(),
                agent: None,
            }),
        )
        .re(&request.id);
        assert!(matches!(
            hub.submit_as(
                &serde_json::to_value(late).unwrap(),
                &Scope::Host("h".into())
            ),
            Err(Reject::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn a_clients_at_head_claim_is_replaced_by_the_hubs_observation() {
        let dir = tempfile::tempdir().unwrap();
        let gh = dir.path().join("gh");
        crate::write_script(&gh, "#!/bin/sh\necho abc123\n");
        let gh = gh.to_str().unwrap();
        let claim = |sha: &str| {
            json!({"type": "review.verdict",
                "data": {"repo": "o/r", "pr": 7, "sha": sha, "at_head": true}})
        };
        let mut stale = claim("def456");
        stamp_at_head(gh, &mut stale).await.unwrap();
        assert_eq!(stale["data"]["at_head"], false);
        let mut live = claim("abc123");
        stamp_at_head(gh, &mut live).await.unwrap();
        assert_eq!(live["data"]["at_head"], true);
    }

    #[tokio::test]
    async fn a_verdict_the_hub_cannot_rank_is_refused_with_the_cause() {
        let shared: Shared = Arc::new(std::sync::Mutex::new(hub()));
        let scope = Scope::Shared(Arc::default());
        let mut raw = note("agent:h/s/lead");
        raw["type"] = "review.verdict".into();
        raw["data"] = json!({"repo": "o/r", "pr": 7, "sha": "abc1234", "verdict": "ready"});
        let Err(Reject::Conflict(why)) =
            take(&shared, "/nonexistent/gh", raw.clone(), &scope).await
        else {
            panic!("accepted or refused otherwise")
        };
        assert!(why.starts_with("hub could not read the PR head: "), "{why}");
        // Already in the log: its replay is acknowledged, gh or no gh.
        shared.lock().unwrap().submit(&raw).unwrap();
        let again = take(&shared, "/nonexistent/gh", raw, &scope).await;
        assert!(again.is_ok_and(|a| a.duplicate));
    }

    /// A note from `actor` (`host:<h>` or `agent:<h>/…`): both kinds may write `msg.sent`.
    fn note(actor: &str) -> Value {
        let kind = if actor.starts_with("host:") {
            ActorKind::Host
        } else {
            ActorKind::Agent
        };
        let e = Envelope::new(
            Actor {
                kind,
                id: actor.into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: "agent:a/s/x".into(),
                kind: "NOTE".into(),
                reference: "r".into(),
                text: "hi".into(),
                closes: Vec::new(),
                group: None,
            }),
        );
        serde_json::to_value(e).unwrap()
    }

    #[test]
    fn a_token_posts_only_the_actors_its_scope_names() {
        let mut h = hub();
        let host_a = Scope::Host("a".into());
        let agents_a = Scope::Agents("a".into());
        let shared = Scope::Shared(Arc::new(BTreeSet::from(["a".to_string()])));
        for (scope, actor, ok) in [
            (&host_a, "host:a", true),
            (&host_a, "agent:a/s/x", true),
            (&host_a, "host:b", false),
            (&host_a, "host:ab", false),
            (&host_a, "agent:b/s/x", false),
            (&agents_a, "agent:a/s/x", true),
            (&agents_a, "host:a", false),
            (&agents_a, "agent:b/s/x", false),
            // The shared token keeps every host that has no token of its own.
            (&shared, "host:b", true),
            (&shared, "agent:a/s/x", true),
            (&shared, "host:a", false),
        ] {
            let got = h.submit_as(&note(actor), scope);
            assert_eq!(got.is_ok(), ok, "{scope:?} posting as {actor}: {got:?}");
            if !ok {
                assert!(matches!(got, Err(Reject::Forbidden(_))), "{got:?}");
            }
        }
    }

    #[test]
    fn a_bad_token_table_is_refused_without_echoing_it() {
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path().join("hub-tokens");
        for bad in [
            "host:a",
            "human:x s3cret",
            "host: s3cret",
            "host:a/b s3cret",
            "host:a s3cret x",
        ] {
            std::fs::write(&table, bad).unwrap();
            let err = format!("{:#}", Tokens::load("t".into(), &table).err().unwrap());
            assert!(!err.contains("s3cret"), "{err}");
        }
        assert!(Tokens::load("t".into(), &dir.path().join("none")).is_ok());
        assert!(mint(&table, "operator", &dir.path().join("x")).is_err());
        assert!(!dir.path().join("x").exists(), "no token for a bad scope");
    }

    #[tokio::test]
    async fn minted_tokens_bind_the_actor_over_http() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (table, host_a, agent_a) = (
            dir.path().join("hub-tokens"),
            dir.path().join("host-a"),
            dir.path().join("agent-a"),
        );
        mint(&table, "host:a", &host_a).unwrap();
        mint(&table, "agent:a", &agent_a).unwrap();
        assert!(mint(&table, "host:a", &host_a).is_err(), "never overwrites");
        for f in [&table, &host_a] {
            let mode = std::fs::metadata(f).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", f.display());
        }
        let read = |p: &Path| std::fs::read_to_string(p).unwrap();
        let (host_a, agent_a) = (read(&host_a), read(&agent_a));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = scoped_router(hub(), Tokens::load("shared".into(), &table).unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        let post = |token: &str, actor: &str| {
            http.post(format!("{base}/events"))
                .bearer_auth(token)
                .json(&note(actor))
                .send()
        };
        for (token, actor, status) in [
            (host_a.as_str(), "host:a", 200),
            (host_a.as_str(), "agent:a/s/x", 200),
            (host_a.as_str(), "host:b", 403),
            (agent_a.as_str(), "host:a", 403),
            (agent_a.as_str(), "agent:a/s/x", 200),
            ("shared", "host:a", 403),
            ("shared", "host:b", 200),
            ("shared", "agent:b/s/x", 200),
            ("wrong", "agent:a/s/x", 401),
        ] {
            let got = post(token, actor).await.unwrap().status();
            assert_eq!(got, status, "posting as {actor}");
        }
        // Reads stay open to every valid token; the board's human channel does not.
        let state = http.get(format!("{base}/state")).bearer_auth(&agent_a);
        assert_eq!(state.send().await.unwrap().status(), 200);
        let answer = http
            .post(format!("{base}/board/answer"))
            .bearer_auth(&host_a)
            .json(&json!({ "ask": "x", "answer": "y" }));
        assert_eq!(answer.send().await.unwrap().status(), 403);
    }

    fn assign(agent: &str) -> Value {
        let e = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: agent.into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: agent.into(),
                lead: None,
            }),
        )
        .task("task:p/1");
        serde_json::to_value(e).unwrap()
    }

    /// #457, one implementer, one PR, the lead's call (qaf456): an implementer that sent a READY
    /// in this incarnation claims no other task and is given none by another agent; its lead
    /// chain and the root coordinator may still give it more. A task done or a tell sent
    /// without a READY binds nothing, a non-implementer is not bound, an owned task may be
    /// assigned again, and a new incarnation starts clean. The sequencer and the fold use the
    /// same table.
    #[test]
    fn an_implementer_that_delivered_gets_no_second_task_but_from_its_lead() {
        let ev = |kind, id: &str, body, task: Option<&str>| {
            let e = Envelope::new(
                Actor {
                    kind,
                    id: id.into(),
                },
                "p",
                body,
            );
            serde_json::to_value(match task {
                Some(t) => e.task(t),
                None => e,
            })
            .unwrap()
        };
        let up = |a: &str| {
            ev(
                ActorKind::Host,
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: a.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: None,
                }),
                None,
            )
        };
        let role = |a: &str, level, lead: Option<&str>| {
            ev(
                ActorKind::Agent,
                a,
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: a.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
                None,
            )
        };
        // `by` assigns `task` to `to`.
        let assign = |by: &str, to: &str, task: &str| {
            ev(
                ActorKind::Agent,
                by,
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: to.into(),
                    lead: None,
                }),
                Some(task),
            )
        };
        let done = |a: &str, task: &str| {
            ev(
                ActorKind::Agent,
                a,
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
                Some(task),
            )
        };
        let tell = |from: &str, kind: &str| {
            ev(
                ActorKind::Agent,
                from,
                Known::MsgSent(MsgSent {
                    to: "agent:h/s/lead".into(),
                    kind: kind.into(),
                    reference: "o/r#12".into(),
                    text: "t".into(),
                    closes: vec![],
                    group: None,
                }),
                None,
            )
        };
        let (a, b, lead, root) = (
            "agent:h/s/a",
            "agent:h/s/b",
            "agent:h/s/lead",
            "agent:h/s/root",
        );
        let mut h = hub();
        let post = |h: &mut Hub, v: Value| h.submit(&v);
        let with_attempt = |h: &Hub, task: &str, mut e: Value| {
            e["re"] = h.state.tasks[task].attempt().unwrap().into();
            e
        };
        for v in [
            up(a),
            role(a, Level::Implementer, Some(lead)),
            up(b),
            role(b, Level::Implementer, None),
            up(lead),
            role(lead, Level::DomainLead, Some(root)),
            up(root),
            role(root, Level::RootCoordinator, None),
        ] {
            post(&mut h, v).unwrap();
        }
        post(&mut h, assign(a, a, "task:p/1")).unwrap();
        post(&mut h, assign(a, a, "task:p/2")).unwrap(); // an issue and its PR: before delivery
        // A task done, or a tell that is not a READY, delivers nothing.
        let finished = with_attempt(&h, "task:p/1", done(a, "task:p/1"));
        let close = finished["id"].clone();
        post(&mut h, finished).unwrap();
        post(&mut h, tell(a, "DONE")).unwrap();
        post(&mut h, assign(a, a, "task:p/3")).unwrap();
        // After a READY: reclaiming the task it finished is still its own work, but no claim of
        // a new one is its own to make, and another agent may not give it one either.
        post(&mut h, tell(a, "READY")).unwrap();
        let mut reopen = assign(a, a, "task:p/1");
        reopen["re"] = close;
        post(&mut h, reopen).unwrap();
        let refused = post(&mut h, assign(a, a, "task:p/4"));
        assert!(
            matches!(&refused, Err(Reject::Conflict(m)) if m.contains("one implementer, one PR") && m.contains("READY o/r#12")),
            "{refused:?}"
        );
        assert!(matches!(
            post(&mut h, assign(b, a, "task:p/4")),
            Err(Reject::Conflict(_))
        ));
        // Its lead chain decides: one PR or several is the lead's call.
        post(&mut h, assign(lead, a, "task:p/4")).unwrap();
        post(&mut h, assign(root, a, "task:p/5")).unwrap();
        // A pre-attempt log folds as it was written: the same self-claim, if an older hub
        // already accepted it, is not dropped retroactively. The sequencer above still refuses
        // its modern counterpart.
        let mut events = h.store.all().unwrap();
        events.push(serde_json::from_value(assign(a, a, "task:p/6")).unwrap());
        let folded = crate::state::State::fold(&events);
        assert_eq!(folded.owner_of("task:p/6"), Some(a));
        // The one-PR rule itself does not bind a task it already owns, nor one it owned last.
        assert!(h.state.refuses_assignment(a, "task:p/2", a).is_none());
        let release = ev(
            ActorKind::Agent,
            a,
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
            Some("task:p/2"),
        );
        let release = with_attempt(&h, "task:p/2", release);
        post(&mut h, release).unwrap();
        post(&mut h, assign(a, a, "task:p/2")).unwrap();
        // b has not delivered; a domain-lead that sent a READY is not bound.
        post(&mut h, assign(b, b, "task:p/7")).unwrap();
        // b has no lead, so no chain: after its READY the root coordinator may still assign it.
        post(&mut h, tell(b, "READY")).unwrap();
        assert!(matches!(
            post(&mut h, assign(lead, b, "task:p/10")),
            Err(Reject::Conflict(_))
        ));
        post(&mut h, assign(root, b, "task:p/10")).unwrap();
        post(&mut h, tell(lead, "READY")).unwrap();
        post(&mut h, assign(lead, lead, "task:p/8")).unwrap();
        // A new incarnation starts clean.
        let down = ev(
            ActorKind::Host,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: a.into(),
                reason: None,
                session: None,
            }),
            None,
        );
        post(&mut h, down).unwrap();
        post(&mut h, up(a)).unwrap();
        post(&mut h, assign(a, a, "task:p/9")).unwrap();
    }

    #[test]
    fn second_assignment_is_a_conflict() {
        let mut h = hub();
        assert!(!h.submit(&assign("agent:h/s/a")).unwrap().duplicate);
        let err = h.submit(&assign("agent:h/s/b")).unwrap_err();
        assert!(
            matches!(err, Reject::Conflict(ref m) if m.contains("agent:h/s/a")),
            "{err:?}"
        );
        assert!(
            matches!(h.submit(&assign("agent:h/s/a")), Err(Reject::Conflict(_))),
            "even for the owner"
        );
        assert_eq!(h.store.len().unwrap(), 1);
    }

    #[test]
    fn foreign_task_state_and_release_writes_are_conflicts() {
        let mut h = hub();
        let first = assign("agent:h/s/a");
        let attempt = first["id"].as_str().unwrap().to_string();
        h.submit(&first).unwrap();
        let write = |actor: &str, body: Known| {
            let e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .task("task:p/1");
            serde_json::to_value(e).unwrap()
        };
        let done = write(
            "agent:h/s/b",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        );
        let release = write(
            "agent:h/s/b",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        );
        let mut foreign_done = done;
        foreign_done["re"] = attempt.clone().into();
        let mut foreign_release = release;
        foreign_release["re"] = attempt.into();
        assert!(matches!(h.submit(&foreign_done), Err(Reject::Conflict(_))));
        assert!(matches!(
            h.submit(&foreign_release),
            Err(Reject::Conflict(_))
        ));
        assert_eq!(h.state.owner_of("task:p/1"), Some("agent:h/s/a"));
        assert_eq!(h.state.tasks["task:p/1"].state(), TaskState::Working);
    }

    #[test]
    fn stale_and_unknown_task_writes_are_conflicts() {
        let mut h = hub();
        let owner = "agent:h/s/a";
        let first = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: owner.into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: owner.into(),
                lead: None,
            }),
        )
        .task("task:p/1");
        let first_id = first.id.clone();
        h.submit(&serde_json::to_value(first).unwrap()).unwrap();
        let write = |actor: &str, task: &str, body: Known, re: Option<&str>| {
            let mut e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .task(task);
            if let Some(re) = re {
                e = e.re(re);
            }
            serde_json::to_value(e).unwrap()
        };
        for (body, what) in [
            (
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
                "state",
            ),
            (
                Known::TaskUnassigned(TaskUnassigned { reason: None }),
                "release",
            ),
        ] {
            let e = write(owner, "task:p/1", body, None);
            assert!(
                matches!(h.submit(&e), Err(Reject::Conflict(ref m)) if m.contains("must name the current assignment")),
                "a {what} without its assignment attempt is refused"
            );
        }
        assert_eq!(h.state.tasks["task:p/1"].state(), TaskState::Working);
        h.submit(&write(
            owner,
            "task:p/1",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
            Some(&first_id),
        ))
        .unwrap();
        h.submit(&assign(owner)).unwrap();
        let stale_state = write(
            owner,
            "task:p/1",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
            Some(&first_id),
        );
        let stale_release = write(
            owner,
            "task:p/1",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
            Some(&first_id),
        );
        for (e, what) in [(stale_state, "state"), (stale_release, "release")] {
            assert!(
                matches!(h.submit(&e), Err(Reject::Conflict(ref m)) if m.contains("names an older assignment")),
                "stale {what}"
            );
        }
        for body in [
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
            Known::DepAdded(Dep {
                on: "task:p/0".into(),
            }),
            Known::DepRemoved(Dep {
                on: "task:p/0".into(),
            }),
            Known::Handoff(Handoff {
                to: "agent:h/s/b".into(),
                next: "continue".into(),
                done: None,
                evidence: Vec::new(),
                learned: None,
            }),
        ] {
            let e = write(owner, "task:p/never-created", body, None);
            assert!(
                matches!(h.submit(&e), Err(Reject::Conflict(ref m)) if m.contains("no task task:p/never-created"))
            );
        }
    }

    /// #474: a handoff's replacement takes the replaced agent's task over: its host may assign
    /// it to the new agent while the old one still owns it. Nobody else may, and not for an
    /// agent whose spawn replaces someone else.
    #[test]
    fn a_handoffs_host_moves_the_replaced_agents_task_to_the_new_agent() {
        let mut h = hub();
        let first = assign("agent:h/s/a");
        let first_id = first["id"].as_str().unwrap().to_string();
        h.submit(&first).unwrap();
        let spawn = |agent: &str, replaces: &str| {
            let req: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "x", "agent": agent, "host": "h", "session": "s", "repo": "o/r",
                "branch": "b", "profile": "p", "brief": "x", "why": "t", "replaces": replaces
            }))
            .unwrap();
            let e = Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/lead".into(),
                },
                "p",
                Known::SpawnRequested(Box::new(req)),
            );
            serde_json::to_value(e).unwrap()
        };
        // The replaced agents were spawned by the fleet: a handoff names their spawn.
        for old in ["agent:h/s/a", "agent:h/s/c"] {
            let mut e = spawn(old, old);
            e["data"].as_object_mut().unwrap().remove("replaces");
            h.submit(&e).unwrap();
        }
        h.submit(&spawn("agent:h/s/a-2", "agent:h/s/a")).unwrap();
        h.submit(&spawn("agent:h/s/c-2", "agent:h/s/c")).unwrap();
        let by = |actor: &str, kind, to: &str| {
            let e = Envelope::new(
                Actor {
                    kind,
                    id: actor.into(),
                },
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: to.into(),
                    lead: None,
                }),
            )
            .task("task:p/1");
            serde_json::to_value(e).unwrap()
        };
        for (actor, kind, to) in [
            ("host:h2", ActorKind::Host, "agent:h/s/a-2"),
            ("agent:h/s/lead", ActorKind::Agent, "agent:h/s/a-2"),
            ("host:h", ActorKind::Host, "agent:h/s/c-2"),
            ("host:h", ActorKind::Host, "agent:h/s/b"),
        ] {
            assert!(
                matches!(h.submit(&by(actor, kind, to)), Err(Reject::Conflict(_))),
                "{actor} → {to}"
            );
        }
        assert!(
            matches!(
                h.submit(&by("host:h", ActorKind::Host, "agent:h/s/a-2")),
                Err(Reject::Conflict(ref m)) if m.contains("takeover must name")
            ),
            "a new takeover without its assignment attempt is refused"
        );
        let mut takeover = by("host:h", ActorKind::Host, "agent:h/s/a-2");
        takeover["re"] = first_id.into();
        let takeover_id = takeover["id"].as_str().unwrap().to_string();
        h.submit(&takeover).unwrap();
        assert_eq!(h.state.owner_of("task:p/1"), Some("agent:h/s/a-2"));
        // The replaced agent's down leaves the task with the new one.
        let down = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentDown(crate::event::AgentDown {
                agent: "agent:h/s/a".into(),
                reason: None,
                session: None,
            }),
        );
        h.submit(&serde_json::to_value(down).unwrap()).unwrap();
        assert_eq!(h.state.owner_of("task:p/1"), Some("agent:h/s/a-2"));
        // #477: a takeover never reopens a finished task, however late its view was.
        let done = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a-2".into(),
            },
            "p",
            Known::TaskState(crate::event::TaskStateChanged {
                state: crate::event::TaskState::Completed,
            }),
        )
        .task("task:p/1");
        let mut done = serde_json::to_value(done).unwrap();
        done["re"] = takeover_id.into();
        h.submit(&done).unwrap();
        assert!(matches!(
            h.submit(&by("host:h", ActorKind::Host, "agent:h/s/a-2")),
            Err(Reject::Conflict(_))
        ));
        let mut reopen = by("agent:h/s/lead", ActorKind::Agent, "agent:h/s/a-2");
        reopen["re"] = done["id"].clone();
        h.submit(&reopen).unwrap();
        assert_eq!(
            h.state.owner_of("task:p/1"),
            Some("agent:h/s/a-2"),
            "the lead may still reopen it"
        );
    }

    #[test]
    fn replaying_an_accepted_assignment_is_not_a_conflict() {
        let mut h = hub();
        let a = assign("agent:h/s/a");
        h.submit(&a).unwrap();
        assert!(h.submit(&a).unwrap().duplicate);
        assert_eq!(h.store.len().unwrap(), 1);
    }

    #[test]
    fn released_or_finished_tasks_can_be_assigned_again() {
        let mut h = hub();
        let first = assign("agent:h/s/a");
        let attempt = first["id"].as_str().unwrap().to_string();
        h.submit(&first).unwrap();
        let release = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        )
        .task("task:p/1")
        .re(attempt);
        h.submit(&serde_json::to_value(release).unwrap()).unwrap();
        h.submit(&assign("agent:h/s/b")).unwrap();
        assert_eq!(h.state.owner_of("task:p/1"), Some("agent:h/s/b"));
    }

    #[test]
    fn a_reclaimed_finished_task_is_exclusive_again() {
        let mut h = hub();
        let first = assign("agent:h/s/a");
        let attempt = first["id"].as_str().unwrap().to_string();
        h.submit(&first).unwrap();
        let done = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .task("task:p/1")
        .re(attempt);
        let done = serde_json::to_value(done).unwrap();
        let close = done["id"].as_str().unwrap().to_string();
        h.submit(&done).unwrap();
        let mut reopen = assign("agent:h/s/b");
        reopen["re"] = close.into();
        h.submit(&reopen).unwrap();
        assert!(matches!(
            h.submit(&assign("agent:h/s/c")),
            Err(Reject::Conflict(_))
        ));
    }

    #[test]
    fn a_known_id_is_a_duplicate_before_any_validation() {
        let mut h = hub();
        let mut a = assign("agent:h/s/a");
        h.submit(&a).unwrap();
        a["v"] = 2.into(); // would now be a 400
        assert!(h.submit(&a).unwrap().duplicate);
    }

    #[test]
    fn refuses_to_start_on_a_log_it_cannot_read() {
        let store = Store::memory().unwrap();
        let mut v = assign("agent:h/s/a");
        v["type"] = "task.assigned.v9".into();
        store.append(&serde_json::from_value(v).unwrap()).unwrap();
        let err = Hub::new(store).err().unwrap();
        assert!(err.to_string().contains("cannot read"), "{err}");
    }

    #[tokio::test]
    async fn the_board_page_is_open_and_its_data_is_not() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = router(hub(), "tok".into());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        let page = http.get(format!("{base}/")).send().await.unwrap();
        assert_eq!(page.status(), 200);
        assert!(page.text().await.unwrap().contains("agent-fleet board"));
        let anon = http.get(format!("{base}/board")).send().await.unwrap();
        assert_eq!(anon.status(), 401);
        let board: Value = http
            .get(format!("{base}/board"))
            .bearer_auth("tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(board["state"]["agents"].is_object() && board["findings"].is_array());
    }

    fn agent(id: &str) -> Actor {
        Actor {
            kind: ActorKind::Agent,
            id: id.into(),
        }
    }

    /// Declares `who` at `level`, then has it raise a 3-option ask; returns the ask's id.
    fn lead_asks(h: &mut Hub, who: &str, level: Level) -> String {
        let role = Envelope::new(
            agent(who),
            "p",
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: who.into(),
                level: Some(level),
                lead: None,
                domain: None,
            }),
        );
        h.submit(&serde_json::to_value(role).unwrap()).unwrap();
        let ask = Envelope::new(
            agent(who),
            "p",
            Known::AskRaised(AskRaised {
                question: "which one?".into(),
                options: vec!["a".into(), "b".into(), "c".into()],
                recommendation: None,
                context: None,
                cause: None,
            }),
        )
        .task("task:p/1");
        let id = ask.id.clone();
        h.submit(&serde_json::to_value(ask).unwrap()).unwrap();
        id
    }

    #[test]
    fn a_board_answer_reaches_the_lead_and_the_ack_flips_it() {
        let mut h = hub();
        let lead = "agent:h/s/lead";
        let ask = lead_asks(&mut h, lead, Level::DomainLead);
        assert_eq!(h.state.inbox().len(), 1);

        h.answer(&ask, "b", false).unwrap();
        assert!(h.state.asks.is_empty());
        let msgs = h.state.msgs();
        let (mid, m) = msgs.iter().next().expect("a doorbell is queued");
        assert_eq!(
            (m.to.as_str(), m.kind.as_str(), m.text.as_str()),
            (lead, "ANSWER", "b")
        );
        assert_eq!(m.reference, ask);
        assert_eq!(h.state.answers[&ask].msg, *mid);
        assert_eq!(h.state.answers[&ask].acked, None, "sent");

        let ack = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::MsgDelivered(MsgDelivered {
                to: lead.into(),
                observed: AgentState::Working,
                rung: None,
                attempts: None,
                ack: false,
                session: None,
            }),
        )
        .re(mid.clone());
        h.submit(&serde_json::to_value(ack).unwrap()).unwrap();
        assert!(h.state.answers[&ask].acked.is_some(), "acked");
        // Both board events are in the log, with a human actor on the answer.
        let log = h.store.after(None, 100).unwrap();
        assert!(log.iter().any(|e| e.actor.kind == ActorKind::Human
            && matches!(&e.body, Body::Known(Known::AskAnswered(_)))));
    }

    #[test]
    fn approve_is_explicit_and_records_what_it_applies_to() {
        let mut h = hub();
        let ask = lead_asks(&mut h, "agent:h/s/lead", Level::RootCoordinator);
        h.answer(&ask, "yes", true).unwrap();
        let a = &h.state.answers[&ask];
        assert!(a.approve);
        assert_eq!(a.approves.as_deref(), Some("which one?"));
        let msgs = h.state.msgs();
        let m = msgs.values().next().unwrap();
        assert_eq!(m.kind, "APPROVED");
    }

    #[test]
    fn the_board_does_not_answer_for_implementers_or_twice() {
        let mut h = hub();
        let ask = lead_asks(&mut h, "agent:h/s/impl", Level::Implementer);
        assert!(matches!(
            h.answer(&ask, "a", false),
            Err(Reject::Forbidden(_))
        ));
        assert!(h.state.msgs().is_empty() && h.state.answers.is_empty());

        let ask = lead_asks(&mut h, "agent:h/s/lead", Level::ImplementationLead);
        assert!(matches!(
            h.answer(&ask, "  ", false),
            Err(Reject::BadRequest(_))
        ));
        assert!(matches!(
            h.answer("nope", "a", false),
            Err(Reject::BadRequest(_))
        ));
        h.answer(&ask, "a", false).unwrap();
        assert!(matches!(
            h.answer(&ask, "b", false),
            Err(Reject::Conflict(_))
        ));
    }

    /// An `ask.withdrawn` of `ask` written by `actor`.
    fn withdraw(h: &mut Hub, actor: &str, ask: &str) -> Result<Accepted, Reject> {
        let e = Envelope::new(
            agent(actor),
            "p",
            Known::AskWithdrawn(AskWithdrawn {
                reason: "stale".into(),
            }),
        )
        .re(ask);
        h.submit(&serde_json::to_value(e).unwrap())
    }

    #[test]
    fn a_withdrawal_decides_nothing_but_not_anyones_to_write() {
        let mut h = hub();
        let worker = "agent:h/s/worker";
        let role = |who: &str, level: Level, lead: Option<&str>| {
            Envelope::new(
                agent(who),
                "p",
                Known::AgentRole(AgentRole {
                    model_role: None,
                    agent: who.into(),
                    level: Some(level),
                    lead: lead.map(str::to_string),
                    domain: None,
                }),
            )
        };
        h.submit(
            &serde_json::to_value(role("agent:h/s/root", Level::RootCoordinator, None)).unwrap(),
        )
        .unwrap();
        h.submit(
            &serde_json::to_value(role(
                "agent:h/s/lead",
                Level::DomainLead,
                Some("agent:h/s/root"),
            ))
            .unwrap(),
        )
        .unwrap();
        h.submit(
            &serde_json::to_value(role(worker, Level::Implementer, Some("agent:h/s/lead")))
                .unwrap(),
        )
        .unwrap();
        let ask = Envelope::new(
            agent(worker),
            "p",
            Known::AskRaised(AskRaised {
                question: "which one?".into(),
                options: vec![],
                recommendation: None,
                context: None,
                cause: None,
            }),
        )
        .task("task:p/1");
        let aid = ask.id.clone();
        h.submit(&serde_json::to_value(ask).unwrap()).unwrap();

        // A stranger is refused; the ask stays open.
        assert!(matches!(
            withdraw(&mut h, "agent:h/s/other", &aid),
            Err(Reject::Forbidden(_))
        ));
        assert!(h.state.asks.contains_key(&aid));
        assert!(matches!(
            withdraw(&mut h, "agent:h/s/other", "nope"),
            Err(Reject::BadRequest(_))
        ));

        // The asker, its lead chain and the root coordinator may.
        for actor in [worker, "agent:h/s/lead", "agent:h/s/root"] {
            let mut h2 = hub();
            for e in [
                role("agent:h/s/root", Level::RootCoordinator, None),
                role("agent:h/s/lead", Level::DomainLead, Some("agent:h/s/root")),
                role(worker, Level::Implementer, Some("agent:h/s/lead")),
                Envelope::new(
                    agent(worker),
                    "p",
                    Known::AskRaised(AskRaised {
                        question: "which one?".into(),
                        options: vec![],
                        recommendation: None,
                        context: None,
                        cause: None,
                    }),
                )
                .task("task:p/1"),
            ] {
                h2.submit(&serde_json::to_value(e).unwrap()).unwrap();
            }
            let aid2 = h2.state.asks.keys().next().unwrap().clone();
            withdraw(&mut h2, actor, &aid2).unwrap_or_else(|e| panic!("{actor}: {e:?}"));
            assert!(h2.state.asks.is_empty());
            assert!(h2.state.withdrawn[&aid2].by == actor);
        }

        // The lead withdraws the original ask; a second withdrawal is a conflict.
        withdraw(&mut h, "agent:h/s/lead", &aid).unwrap();
        assert!(matches!(
            withdraw(&mut h, worker, &aid),
            Err(Reject::Conflict(_))
        ));
        assert_eq!(h.state.withdrawn[&aid].reason, "stale");
    }

    #[test]
    fn an_answered_ask_cannot_be_withdrawn() {
        let mut h = hub();
        let ask = lead_asks(&mut h, "agent:h/s/lead", Level::DomainLead);
        h.answer(&ask, "a", false).unwrap();
        assert!(matches!(
            withdraw(&mut h, "agent:h/s/lead", &ask),
            Err(Reject::Conflict(_))
        ));
        assert!(h.state.asks.is_empty() && h.state.withdrawn.is_empty());
    }

    #[tokio::test]
    async fn answering_needs_the_token_and_the_board_shows_the_inbox() {
        let mut h = hub();
        let ask = lead_asks(&mut h, "agent:h/s/lead", Level::DomainLead);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = router(h, "tok".into());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        let body = json!({ "ask": ask, "answer": "c" });
        let anon = http
            .post(format!("{base}/board/answer"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(anon.status(), 401);
        let board =
            |http: &reqwest::Client| http.get(format!("{base}/board")).bearer_auth("tok").send();
        let b: Value = board(&http).await.unwrap().json().await.unwrap();
        assert_eq!(b["inbox"][0]["ask"]["options"], json!(["a", "b", "c"]));
        let ok = http
            .post(format!("{base}/board/answer"))
            .bearer_auth("tok")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), 200);
        let b: Value = board(&http).await.unwrap().json().await.unwrap();
        assert_eq!(b["inbox"][0]["answer"]["answer"], "c");
        let again = http
            .post(format!("{base}/board/answer"))
            .bearer_auth("tok")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(again.status(), 409);
    }

    #[test]
    fn token_check() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"", b"abc"));
    }

    #[test]
    fn human_actor_is_forbidden() {
        let mut h = hub();
        let mut v = assign("agent:h/s/a");
        v["actor"] = json!({ "kind": "human", "id": "human:x" });
        assert!(matches!(h.submit(&v), Err(Reject::Forbidden(_))));
        v["actor"]["kind"] = "hub".into();
        assert!(matches!(h.submit(&v), Err(Reject::Forbidden(_))));
        assert_eq!(h.store.len().unwrap(), 0);
    }

    #[test]
    fn hub_state_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        Hub::new(Store::open(&db).unwrap())
            .unwrap()
            .submit(&assign("agent:h/s/a"))
            .unwrap();
        let mut h = Hub::new(Store::open(&db).unwrap()).unwrap();
        assert!(matches!(
            h.submit(&assign("agent:h/s/b")),
            Err(Reject::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn an_unbindable_address_beside_loopback_does_not_stop_the_hub() {
        let dir = tempfile::tempdir().unwrap();
        let hub_file = dir.path().join("hub");
        // 192.0.2.1 is TEST-NET-1: never assigned to this host, so its bind fails.
        let addrs: Vec<SocketAddr> = ["127.0.0.1:0", "192.0.2.1:7710"]
            .iter()
            .map(|a| a.parse().unwrap())
            .collect();
        let (db, hf) = (dir.path().join("h.db"), hub_file.clone());
        let task =
            tokio::spawn(async move { serve(&addrs, &db, &hf, Tokens::new("t".into())).await });
        for _ in 0..100 {
            if std::fs::read_to_string(&hub_file).is_ok_and(|s| s.ends_with('\n')) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let url = std::fs::read_to_string(&hub_file).unwrap();
        assert!(url.starts_with("http://127.0.0.1:"), "{url}");
        assert!(!task.is_finished(), "hub exited: {:?}", task.await);
        task.abort();
    }

    #[test]
    fn hub_file_names_the_loopback_address() {
        let tail: SocketAddr = "100.94.83.110:7710".parse().unwrap();
        let lo: SocketAddr = "127.0.0.1:7710".parse().unwrap();
        assert_eq!(hub_file_addr(&[tail, lo]).unwrap(), lo);
        assert_eq!(hub_file_addr(&[tail]).unwrap(), tail);
        assert!(hub_file_addr(&[]).is_err());
    }

    #[tokio::test]
    async fn refuses_unspecified_listen_address() {
        let dir = tempfile::tempdir().unwrap();
        for addrs in [
            vec!["0.0.0.0:7710"],
            vec!["[::]:7710"],
            vec!["127.0.0.1:0", "0.0.0.0:7711"],
        ] {
            let addrs: Vec<SocketAddr> = addrs.iter().map(|a| a.parse().unwrap()).collect();
            let err = serve(
                &addrs,
                &dir.path().join("h.db"),
                &dir.path().join("hub"),
                Tokens::new("t".into()),
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains("refusing"), "{err}");
        }
    }
}
