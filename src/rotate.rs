//! Coordinator rotation: establish and prove a replacement OpenCode session before
//! switching the Fleet generation or archiving the old one. The Fleet identity, role,
//! unread tells and task ownership remain the same across the switch.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::event::{COORDINATOR, Level, MsgSent};
use crate::state::State;

/// The handover the running coordinator writes before `coordinator rotate`, in the config dir.
pub const HANDOVER: &str = "coordinator-handover.md";
/// The kind of the host's nudge to rotate. The session that rotates acks it: it is that
/// session's, and the next one, under the same name, must never be rung with it (#414).
pub const NUDGE_KIND: &str = "ROTATE";
/// A handover older than this is a previous rotation's, not this one's.
const FRESH: Duration = Duration::from_secs(30 * 60);

/// The nudge gate and legacy rotation states read from the coordinator rotation file.
/// New rotations use the independent durable V2 journal below. Legacy in-flight
/// states remain readable and block nudges rather than being treated as completed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Rotation {
    /// No rotation is in flight. `last_attempt` makes a retried rotation a new attempt even
    /// after a failure reset.
    Idle { last_attempt: u32 },
    /// The host asked the current incarnation to rotate. The nudge belongs to that
    /// incarnation, never to the next one under the same agent id.
    Nudged {
        last_attempt: u32,
        session: String,
        at: DateTime<Utc>,
        why: String,
    },
    /// A detached finish process owns the swap. `pid_started` pins the pid against reuse.
    Rotating {
        attempt: u32,
        session: String,
        /// The agent id whose rotation this is. The session alone cannot identify it once the
        /// role has moved or the old incarnation is down. Empty only in files written before
        /// this field existed.
        #[serde(default)]
        agent: String,
        pid: u32,
        pid_started: Option<DateTime<Utc>>,
        started: DateTime<Utc>,
        step: Step,
        handover: String,
        pane: String,
    },
    /// The fresh session is up.
    Done {
        attempt: u32,
        /// The session this attempt rotated away from. It is never a valid nudge or start
        /// session again: it is gone by definition of `Done`.
        session: String,
        new_session: Option<String>,
    },
    /// This attempt failed. A retry is allowed only as the next attempt.
    Failed {
        attempt: u32,
        session: String,
        reason: String,
        at_shell: bool,
        at: DateTime<Utc>,
    },
}

impl Rotation {
    pub(crate) fn last_attempt(&self) -> u32 {
        match self {
            Self::Idle { last_attempt } | Self::Nudged { last_attempt, .. } => *last_attempt,
            Self::Rotating { attempt, .. }
            | Self::Done { attempt, .. }
            | Self::Failed { attempt, .. } => *attempt,
        }
    }
}

/// Where the detached finish process is in the swap. Data of a step lives on that step.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum Step {
    WaitingRest,
    ExitSent { dialog_answered: bool },
    Stalled { since: DateTime<Utc> },
    OldGone,
    Starting { tries: u32 },
}

/// An input to the rotation transition table. This is not a fleet event type: it is the local
/// file state machine's verb, applied under the rotation file lock.
#[derive(Debug, Clone, PartialEq)]
pub enum RotationEvent {
    Nudge {
        session: String,
        at: DateTime<Utc>,
        why: String,
    },
    /// Reset the previous incarnation's nudge or failure gate, or record the
    /// successor of a legacy completed rotation. This never proves a rotation.
    NewIncarnation { session: String },
}

/// A transition the table does not list.
#[derive(Debug, Clone, PartialEq)]
pub struct RotationRefused(pub String);

impl std::fmt::Display for RotationRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RotationRefused {}

fn refuse(from: &Rotation, event: &RotationEvent, why: &str) -> RotationRefused {
    RotationRefused(format!("{event:?} refused in {from:?}: {why}"))
}

/// The one rotation transition table. Pure: callers write the returned state first and perform
/// its process, file or message effects after that.
pub fn next_rotation(from: &Rotation, event: &RotationEvent) -> Result<Rotation, RotationRefused> {
    match (from, event) {
        (Rotation::Idle { .. }, RotationEvent::Nudge { session, at, why }) => {
            Ok(Rotation::Nudged {
                last_attempt: from.last_attempt(),
                session: session.clone(),
                at: *at,
                why: why.clone(),
            })
        }
        (
            Rotation::Nudged {
                session: current, ..
            }
            | Rotation::Failed {
                session: current, ..
            },
            RotationEvent::Nudge { session, at, why },
        ) if session == current => Ok(Rotation::Nudged {
            last_attempt: from.last_attempt(),
            session: session.clone(),
            at: *at,
            why: why.clone(),
        }),
        (
            Rotation::Done {
                session: rotated, ..
            },
            RotationEvent::Nudge { session, at, why },
        ) if session != rotated => Ok(Rotation::Nudged {
            last_attempt: from.last_attempt(),
            session: session.clone(),
            at: *at,
            why: why.clone(),
        }),
        (
            Rotation::Done {
                attempt,
                session: rotated,
                new_session: None,
            },
            RotationEvent::NewIncarnation { session },
        ) if session != rotated => Ok(Rotation::Done {
            attempt: *attempt,
            session: rotated.clone(),
            new_session: Some(session.clone()),
        }),
        (
            Rotation::Nudged {
                last_attempt,
                session: old,
                ..
            }
            | Rotation::Failed {
                attempt: last_attempt,
                session: old,
                ..
            },
            RotationEvent::NewIncarnation { session },
        ) if session != old => Ok(Rotation::Idle {
            last_attempt: *last_attempt,
        }),
        _ => Err(refuse(from, event, "not a listed transition")),
    }
}

/// The one authority for coordinator rotation on this machine, replaced whole on every move.
pub const ROTATION_FILE: &str = "coordinator-rotation.json";

pub fn rotation_path(cfg_dir: &Path) -> PathBuf {
    cfg_dir.join(ROTATION_FILE)
}

fn rotation_lock_path(cfg_dir: &Path) -> PathBuf {
    cfg_dir.join(format!("{ROTATION_FILE}.lock"))
}

/// An exclusive flock for one read-table-write turn. No process holds it across the swap: the
/// `pid` in `Rotating` is the long-lived ownership proof, this lock only makes each write atomic.
pub(crate) async fn rotation_lock(cfg_dir: &Path) -> Result<crate::client::Held> {
    lock_at(rotation_lock_path(cfg_dir)).await
}

async fn lock_at(path: PathBuf) -> Result<crate::client::Held> {
    use rustix::fs::{FlockOperation, flock};
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match flock(&f, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(crate::client::Held(f)),
            Err(e) if e == rustix::io::Errno::WOULDBLOCK => {
                if tokio::time::Instant::now() >= deadline {
                    bail!("another rotation writer holds {}", path.display());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => bail!("lock {}: {e}", path.display()),
        }
    }
}

fn read_rotation_now(cfg_dir: &Path) -> Result<Rotation> {
    let path = rotation_path(cfg_dir);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Rotation::Idle { last_attempt: 0 });
        }
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

/// The machine's current rotation state. Missing means no rotation has ever started; a corrupt
/// file is loud rather than silently reset.
pub async fn read_rotation(cfg_dir: &Path) -> Result<Rotation> {
    let path = cfg_dir.to_path_buf();
    tokio::task::spawn_blocking(move || read_rotation_now(&path))
        .await
        .context("read the rotation state")?
}

fn write_rotation_now(cfg_dir: &Path, rotation: &Rotation) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let path = rotation_path(cfg_dir);
    let tmp = path.with_extension("tmp");
    let body = serde_json::to_vec_pretty(rotation)?;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)
        .with_context(|| format!("open {}", tmp.display()))?;
    f.write_all(&body)
        .with_context(|| format!("write {}", tmp.display()))?;
    f.sync_all()
        .with_context(|| format!("sync {}", tmp.display()))?;
    drop(f);
    std::fs::rename(&tmp, &path).with_context(|| format!("replace {}", path.display()))?;
    std::fs::File::open(cfg_dir)
        .and_then(|dir| dir.sync_all())
        .with_context(|| format!("sync {}", cfg_dir.display()))?;
    Ok(())
}

/// Apply one verb through the one transition table, atomically. A refusal writes nothing.
pub async fn update_rotation(cfg_dir: &Path, event: &RotationEvent) -> Result<Rotation> {
    let _held = rotation_lock(cfg_dir).await?;
    let from = read_rotation_now(cfg_dir)?;
    let to = next_rotation(&from, event).map_err(anyhow::Error::new)?;
    write_rotation_now(cfg_dir, &to)?;
    Ok(to)
}

pub fn handover_path(cfg_dir: &Path) -> PathBuf {
    cfg_dir.join(HANDOVER)
}

/// The handover for this rotation: present, not blank, written in the last 30 minutes.
pub fn read_handover(cfg_dir: &Path, now: SystemTime) -> Result<String> {
    let p = handover_path(cfg_dir);
    let what = "open asks, in-flight work, decisions pending, standing leads";
    let text = match std::fs::read_to_string(&p) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            bail!("write the handover first ({what}) to {}", p.display())
        }
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    if text.trim().is_empty() {
        bail!("{} is empty: write the handover ({what})", p.display());
    }
    let written = std::fs::metadata(&p)?.modified()?;
    if now.duration_since(written).unwrap_or_default() > FRESH {
        bail!(
            "{} is over 30 minutes old: write this rotation's handover ({what})",
            p.display()
        );
    }
    Ok(text)
}

/// Only the current coordinator may start its own replacement.
pub fn refuse_unless_coordinator(s: &State, me: &str) -> Result<()> {
    match s.coordinator() {
        Some(holder) if holder != me => bail!("{holder} holds the coordinator role, not {me}"),
        Some(_) => Ok(()),
        None => bail!(
            "nobody holds the coordinator role: no agent that is up declared root-coordinator"
        ),
    }
}

/// The new session's system prompt: the coordinator prompt, then the old session's handover.
pub fn rotated_prompt(prompt: &str, handover: &str) -> String {
    format!("{prompt}\n\n## Handover from the previous coordinator session\n\n{handover}")
}

/// The standing leads, who hear of a rotation that left no coordinator: every domain-lead that
/// is up.
pub fn standing_leads(s: &State) -> Vec<String> {
    s.roles
        .iter()
        .filter(|(id, r)| r.level == Level::DomainLead && s.agents.contains_key(id))
        .map(|(id, _)| id.clone())
        .collect()
}

/// Who hears that a rotation failed. While the old session stays, the coordinator channel is
/// that session. Once the pane is at its shell the standing leads can act now, and the
/// coordinator copy waits for the role's next holder so the restart instructions are not lost.
pub fn failure_recipients(s: &State, at_shell: bool) -> Vec<String> {
    if !at_shell {
        return vec![COORDINATOR.into()];
    }
    let mut out = standing_leads(s);
    if !out.iter().any(|to| to == COORDINATOR) {
        out.push(COORDINATOR.into());
    }
    out
}

/// Durable phases of a V2 rotation. No transition archives the previous session
/// until the replacement input is proven and ownership is confirmed by the hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum V2Phase {
    Reserved,
    Created,
    Configured,
    Submitting,
    Enqueued,
    Proven,
    Activated,
    Archived,
}

impl V2Phase {
    fn advance(self, next: Self) -> Result<Self> {
        use V2Phase::*;
        if matches!(
            (self, next),
            (Reserved, Created)
                | (Created, Configured)
                | (Configured, Submitting)
                | (Submitting, Enqueued)
                | (Enqueued, Proven)
                | (Proven, Activated)
                | (Activated, Archived)
        ) {
            Ok(next)
        } else {
            bail!("invalid V2 rotation transition: {self:?} → {next:?}")
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct V2Journal {
    attempt: u32,
    server: String,
    instance: String,
    agent: String,
    old_session: String,
    old_generation: String,
    old_fleet: crate::opencode::FleetMeta,
    directory: PathBuf,
    oc_agent: Option<String>,
    model: Option<crate::opencode::ModelRef>,
    permissions: Option<Value>,
    replacement: String,
    message: String,
    brief: String,
    up: crate::event::Envelope<crate::event::Known>,
    phase: V2Phase,
}

/// Durable request read and executed by the host, never by the session being replaced.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RotationJob {
    pub attempt: u32,
    pub agent: String,
    pub host: String,
    pub server: String,
    pub old_session: String,
    pub old_generation: String,
    pub project: String,
    pub spawn: crate::event::SpawnRequested,
    pub brief: String,
    pub completed: bool,
}
fn job_path(dir: &Path) -> PathBuf {
    dir.join("coordinator-rotation-request.json")
}
fn write_job(dir: &Path, job: &RotationJob) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let path = job_path(dir);
    let temp = path.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&temp)?;
    f.write_all(&serde_json::to_vec(job)?)?;
    f.sync_all()?;
    std::fs::rename(temp, path)?;
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}
pub fn read_job(dir: &Path) -> Result<Option<RotationJob>> {
    match std::fs::read(job_path(dir)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
pub async fn queue_job(dir: &Path, job: &RotationJob) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let _lock = rotation_lock(dir).await?;
    if let Some(old) = read_job(dir)?
        && !old.completed
    {
        if old.attempt == job.attempt
            && old.agent == job.agent
            && old.host == job.host
            && old.server == job.server
            && old.old_session == job.old_session
            && old.old_generation == job.old_generation
            && old.project == job.project
            && old.spawn == job.spawn
            && old.brief == job.brief
        {
            return Ok(());
        }
        bail!("another coordinator rotation is pending");
    }
    write_job(dir, job)
}
pub async fn complete_job(dir: &Path, job: &RotationJob) -> Result<()> {
    let _lock = rotation_lock(dir).await?;
    let Some(mut current) = read_job(dir)? else {
        bail!("rotation request disappeared")
    };
    if current.attempt != job.attempt
        || current.old_generation != job.old_generation
        || current.old_session != job.old_session
    {
        bail!("rotation request changed");
    }
    current.completed = true;
    write_job(dir, &current)
}

/// Inputs that must remain identical across retries. `environment` is the complete
/// profile environment, not a delta: V2 replaces the entire environment on PUT.
pub struct V2RotationRequest<'a> {
    pub oc: &'a crate::opencode::Oc,
    pub client: &'a crate::client::Client,
    pub actor: crate::event::Actor,
    pub project: &'a str,
    /// Default project for task commands in the replacement session.
    pub session_project: &'a str,
    pub data_dir: &'a Path,
    pub config_dir: &'a Path,
    pub attempt: u32,
    pub agent: &'a str,
    pub old_session: &'a str,
    /// The `agent.up` ID of the old incarnation, not the OpenCode session ID.
    pub old_generation: &'a str,
    pub environment: std::collections::BTreeMap<String, String>,
    pub profile_model: Option<crate::opencode::ModelRef>,
    pub brief: &'a str,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2RotationResult {
    pub session: String,
    pub generation: String,
}

fn v2_journal_path(dir: &Path, attempt: u32) -> PathBuf {
    dir.join(format!("coordinator-rotation-v2-{attempt}.json"))
}

/// Reuse an unfinished attempt for the same session; allocate a fresh number only
/// after a completed rotation. Call while starting/resuming from the host, and pass
/// the result unchanged to `rotate_v2`.
pub fn next_v2_attempt(dir: &Path, old_session: &str) -> Result<u32> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(1),
        Err(e) => return Err(e.into()),
    };
    let mut latest = 0_u32;
    let mut pending = None;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(number) = name
            .strip_prefix("coordinator-rotation-v2-")
            .and_then(|s| s.strip_suffix(".json"))
        else {
            continue;
        };
        let attempt: u32 = number.parse().context("invalid V2 rotation journal name")?;
        let journal: V2Journal = serde_json::from_slice(&std::fs::read(entry.path())?)?;
        if journal.attempt != attempt {
            bail!("V2 rotation journal attempt mismatch");
        }
        latest = latest.max(attempt);
        if journal.phase != V2Phase::Archived
            && (journal.old_session != old_session || pending.replace(attempt).is_some())
        {
            bail!("another V2 rotation is unfinished; reconcile it before starting another");
        }
    }
    match pending {
        Some(attempt) => Ok(attempt),
        None => latest.checked_add(1).context("rotation attempt overflow"),
    }
}

/// Called under `rotation_lock` immediately before publishing presence. Hub state
/// is authoritative; journal tombstones prevent resurrection after a restart.
pub(crate) async fn presence_allowed(
    dir: &Path,
    client: &crate::client::Client,
    oc: &crate::opencode::Oc,
    agent: &str,
    session: &str,
) -> Result<bool> {
    let hub = client.state().await?;
    let current = hub.agents.get(agent);
    let mut pending = false;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with("coordinator-rotation-v2-") || !name.ends_with(".json") {
            continue;
        }
        let j: V2Journal = serde_json::from_slice(&std::fs::read(entry.path())?)?;
        if j.instance != oc.instance || j.server != oc.server || j.agent != agent {
            continue;
        }
        if j.old_session == session && matches!(j.phase, V2Phase::Activated | V2Phase::Archived) {
            return Ok(false);
        }
        if j.replacement == session
            && !matches!(
                j.phase,
                V2Phase::Proven | V2Phase::Activated | V2Phase::Archived
            )
        {
            return Ok(false);
        }
        if j.phase != V2Phase::Archived && (j.old_session == session || j.replacement == session) {
            pending = true;
        }
    }
    if let Some(live) = current {
        return Ok(live.pane.as_deref() == Some(session));
    }
    if pending {
        return Ok(false);
    }
    let Some(info) = oc.get(session).await? else {
        return Ok(false);
    };
    let Some(meta) = info.fleet.as_ref() else {
        return Ok(false);
    };
    if info.archived
        || meta.instance != oc.instance
        || meta.server != oc.server
        || meta.agent != agent
    {
        return Ok(false);
    }
    let Some(spawn) = meta.spawn.as_deref() else {
        return Ok(false);
    };
    let Some(record) = hub.spawns.get(spawn) else {
        return Ok(false);
    };
    let same_attempt = record
        .start()
        .is_some_and(|start| meta.run.as_deref() == Some(start.run.as_str()))
        || record
            .result()
            .is_some_and(|result| result.ok && result.pane.as_deref() == Some(session));
    if !same_attempt
        || crate::spawn::session_id(spawn) != session
        || record.request.agent != agent
        || record.request.host != meta.host
        || record.request.session != oc.server
        || record.request.name != meta.name
    {
        return Ok(false);
    }
    Ok(oc
        .turn_proven(session, &crate::spawn::brief_id(spawn))
        .await?)
}

/// Resolve a replacement through the host's journals, not through a role name
/// or the latest spawn of an agent that may have been reused.
pub(crate) fn original_spawn(
    dir: &Path,
    session: &crate::opencode::SessionInfo,
    life: &str,
) -> Result<(String, String)> {
    let mut id = session.id.clone();
    let mut meta = session.fleet.clone().context("missing rotation metadata")?;
    let mut seen = std::collections::HashSet::new();
    while let Some(old) = &meta.rotated_from {
        let label = meta.spawn.as_deref().context("missing rotation id")?;
        let (attempt, generation) = label
            .strip_prefix("rotate-")
            .and_then(|s| s.split_once('-'))
            .context("invalid rotation id")?;
        let attempt: u32 = attempt.parse()?;
        if !seen.insert(attempt) {
            bail!("cyclic rotation journal");
        }
        let j: V2Journal = serde_json::from_slice(&std::fs::read(v2_journal_path(dir, attempt))?)?;
        if j.attempt != attempt
            || j.old_generation != generation
            || j.old_session != *old
            || j.replacement != id
            || j.agent != meta.agent
            || j.instance != meta.instance
            || j.server != meta.server
            || j.directory != session.directory
            || j.oc_agent != session.agent
            || j.permissions != session.permissions
            || j.old_fleet.agent != meta.agent
            || j.old_fleet.run != meta.run
            || j.old_fleet.instance != meta.instance
            || j.old_fleet.host != meta.host
            || j.old_fleet.server != meta.server
            || j.old_fleet.name != meta.name
            || (id == session.id && j.up.id != life)
            || !matches!(
                j.phase,
                V2Phase::Proven | V2Phase::Activated | V2Phase::Archived
            )
        {
            bail!("rotation journal does not prove this session");
        }
        id = j.old_session;
        meta = j.old_fleet;
    }
    Ok((meta.spawn.context("missing original spawn")?, id))
}

fn save_v2(path: &Path, journal: &V2Journal) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(&serde_json::to_vec(journal)?)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    std::fs::File::open(path.parent().context("journal has no directory")?)?.sync_all()?;
    Ok(())
}

fn journal_matches(j: &V2Journal, r: &V2RotationRequest<'_>) -> bool {
    j.attempt == r.attempt
        && j.server == r.oc.server
        && j.instance == r.oc.instance
        && j.agent == r.agent
        && j.old_session == r.old_session
        && j.old_generation == r.old_generation
        && j.brief == r.brief
        && j.up.actor == r.actor
        && j.up.project == r.project
}

fn owned_session<'a>(
    session: &'a crate::opencode::SessionInfo,
    oc: &crate::opencode::Oc,
    agent: &str,
) -> Result<&'a crate::opencode::FleetMeta> {
    let meta = session
        .fleet
        .as_ref()
        .context("session has no Fleet metadata")?;
    if meta.instance != oc.instance || meta.server != oc.server || meta.agent != agent {
        bail!("session is not owned by the expected Fleet agent and server");
    }
    Ok(meta)
}

fn check_old_session(
    session: &crate::opencode::SessionInfo,
    journal: &V2Journal,
    oc: &crate::opencode::Oc,
    agent: &str,
) -> Result<()> {
    if session.id != journal.old_session
        || owned_session(session, oc, agent)? != &journal.old_fleet
        || session.directory != journal.directory
        || session.agent != journal.oc_agent
        || session.model != journal.model
        || session.permissions != journal.permissions
    {
        bail!("old session identity, policy, or location changed during rotation");
    }
    Ok(())
}

/// Run or resume a V2 coordinator rotation. The attempt journal is committed before
/// create, enqueue, or generation switch; the same IDs are reused after lost replies.
/// The hub must accept and apply the new `agent.up` before the old session is archived.
pub async fn rotate_v2(r: V2RotationRequest<'_>) -> Result<V2RotationResult> {
    use crate::event::{AgentState, AgentUp, Envelope, Known};
    use crate::opencode::{CreateSession, MsgState, RoleOutcome};
    if r.attempt == 0 || !r.old_session.starts_with("ses_") {
        bail!("rotation requires a nonzero attempt and an OpenCode session ID");
    }
    std::fs::create_dir_all(r.config_dir)?;
    // Held for the whole operation: a second caller may not issue concurrent effects.
    let _lock = lock_at(r.config_dir.join("coordinator-rotation-v2-execution.lock")).await?;
    let path = v2_journal_path(r.config_dir, r.attempt);
    let old =
        r.oc.get(r.old_session)
            .await?
            .context("old session not found")?;
    let meta = owned_session(&old, r.oc, r.agent)?.clone();
    let mut j = match std::fs::read(&path) {
        Ok(bytes) => {
            let saved: V2Journal =
                serde_json::from_slice(&bytes).context("invalid rotation journal")?;
            if !journal_matches(&saved, &r) {
                bail!("rotation attempt conflicts with its saved identity or brief");
            }
            saved
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if old.archived {
                bail!("old session is already archived");
            }
            let state = r.client.state().await?;
            refuse_unless_coordinator(&state, r.agent)?;
            let live = state.agents.get(r.agent).context("coordinator is not up")?;
            if live.session != r.old_generation || live.pane.as_deref() != Some(r.old_session) {
                bail!("coordinator generation or session changed");
            }
            let replacement = crate::opencode::Oc::new_session_id();
            let mut up = Envelope::new(
                r.actor.clone(),
                r.project,
                Known::AgentUp(AgentUp {
                    agent: r.agent.to_string(),
                    host: meta.host.clone(),
                    kind: live.kind.clone(),
                    state: AgentState::Working,
                    pane: Some(replacement.clone()),
                }),
            );
            if up.id.as_str() <= r.old_generation {
                let previous = ulid::Ulid::from_string(r.old_generation)
                    .map_err(|_| anyhow::anyhow!("invalid old generation ID"))?;
                up.id = previous
                    .increment()
                    .context("cannot advance generation ID")?
                    .to_string();
            }
            let j = V2Journal {
                attempt: r.attempt,
                server: r.oc.server.clone(),
                instance: r.oc.instance.clone(),
                agent: r.agent.to_string(),
                old_session: r.old_session.to_string(),
                old_generation: r.old_generation.to_string(),
                old_fleet: meta.clone(),
                directory: old.directory.clone(),
                oc_agent: old.agent.clone(),
                model: old.model.clone(),
                // The host has already validated the profile, rejecting browser = false.
                // Reuse the exact explicit session rules rather than profile defaults.
                permissions: crate::spawn::v2_permissions(true, old.permissions.clone())?,
                message: format!("fleet-rotate-{}-{}", r.old_generation, r.attempt),
                replacement,
                brief: r.brief.to_string(),
                up,
                phase: V2Phase::Reserved,
            };
            save_v2(&path, &j)?;
            j
        }
        Err(e) => return Err(e).context("read rotation journal"),
    };
    check_old_session(&old, &j, r.oc, r.agent)?;
    if j.phase == V2Phase::Archived {
        return Ok(V2RotationResult {
            session: j.replacement,
            generation: j.up.id,
        });
    }
    if old.archived && j.phase != V2Phase::Activated {
        bail!("old session was archived before this rotation finished");
    }
    if matches!(
        j.phase,
        V2Phase::Reserved
            | V2Phase::Created
            | V2Phase::Configured
            | V2Phase::Submitting
            | V2Phase::Enqueued
    ) {
        let state = r.client.state().await?;
        refuse_unless_coordinator(&state, r.agent)?;
        let live = state
            .agents
            .get(r.agent)
            .context("coordinator disappeared during rotation")?;
        let old_is_current =
            live.session == r.old_generation && live.pane.as_deref() == Some(r.old_session);
        let replacement_is_current =
            live.pane.as_deref() == Some(j.replacement.as_str()) && !live.session.is_empty();
        if !old_is_current && !replacement_is_current {
            bail!("coordinator generation changed before replacement was ready");
        }
    }
    let mut fleet = j.old_fleet.clone();
    // A coordinator cannot inherit a stale lead from an older session's metadata.
    fleet.lead = None;
    fleet.rotated_from = Some(r.old_session.to_owned());
    fleet.spawn = Some(format!("rotate-{}-{}", r.attempt, r.old_generation));
    let create = CreateSession {
        id: j.replacement.clone(),
        title: old.title.clone(),
        directory: j.directory.clone(),
        agent: j.oc_agent.clone(),
        model: None,
        fleet,
        permissions: j.permissions.clone(),
    };
    let env = r.client.session_environment(
        crate::spawn::v2_environment(r.environment.clone(), &j.directory, r.agent)?,
        crate::client::SessionIdentity {
            agent: r.agent,
            session: &j.replacement,
            server: &r.oc.server,
            host: &meta.host,
            instance: &r.oc.instance,
            project: r.session_project,
            data_dir: r.data_dir,
            config_dir: Some(r.config_dir),
        },
    )?;
    if j.phase == V2Phase::Reserved {
        r.oc.create(create.clone()).await?;
        j.phase = j.phase.advance(V2Phase::Created)?;
        save_v2(&path, &j)?;
    }
    // Reconcile a prior create against the durable expected identity on every resume.
    if j.phase != V2Phase::Reserved {
        let replacement =
            r.oc.get(&j.replacement)
                .await?
                .context("replacement session missing")?;
        if replacement.archived
            || replacement.directory != create.directory
            || replacement.agent != create.agent
            || replacement.fleet.as_ref() != Some(&create.fleet)
            || replacement.permissions != create.permissions
        {
            bail!("replacement identity, policy, or location changed during rotation");
        }
    }
    let mut configured_here = false;
    // A persisted Configured/Enqueued phase is not proof the Rune process
    // still has the environment. Reapply it without resubmitting the brief.
    if !matches!(j.phase, V2Phase::Activated | V2Phase::Archived) {
        r.oc.set_env(&j.replacement, env).await?;
    }
    if j.phase == V2Phase::Created {
        if let Some(role) = &meta.role {
            match r.oc.select_role(&j.replacement, role, &old.directory).await {
                Ok(RoleOutcome::Applied { .. }) => {}
                Ok(RoleOutcome::Unavailable(reason)) => {
                    let model = r
                        .profile_model
                        .as_ref()
                        .context("role unavailable and profile.model is not configured")?;
                    r.oc.set_model(&j.replacement, model).await?;
                    eprintln!("agent-fleet: rotate: role_fallback: {reason}");
                }
                Err(error) => {
                    let model = r
                        .profile_model
                        .as_ref()
                        .context("role failed and profile.model is not configured")?;
                    r.oc.set_model(&j.replacement, model).await?;
                    eprintln!("agent-fleet: rotate: role_fallback: {error}");
                }
            }
        }
        if meta.role.is_none()
            && let Some(model) = r.profile_model.as_ref()
        {
            r.oc.set_model(&j.replacement, model).await?;
        }
        j.phase = j.phase.advance(V2Phase::Configured)?;
        save_v2(&path, &j)?;
        configured_here = true;
    }
    if j.phase == V2Phase::Configured {
        if configured_here {
            j.phase = j.phase.advance(V2Phase::Submitting)?;
            save_v2(&path, &j)?;
            match r.oc.prompt(&j.replacement, &j.message, r.brief).await {
                Ok(_) => {
                    j.phase = j.phase.advance(V2Phase::Enqueued)?;
                    save_v2(&path, &j)?;
                }
                Err(e) => return Err(e.into()),
            }
        } else {
            // A pre-upgrade Configured journal may already have sent the input.
            // The server can forget cancelled IDs, so absence is not a retry permit.
            match r.oc.find_message(&j.replacement, &j.message).await? {
                Some(MsgState::Queued | MsgState::Delivered) => {
                    j.phase = j.phase.advance(V2Phase::Submitting)?;
                    save_v2(&path, &j)?;
                }
                _ => bail!("replacement input outcome unknown; old session remains open"),
            }
        }
    }
    if j.phase == V2Phase::Submitting {
        match r.oc.find_message(&j.replacement, &j.message).await? {
            Some(MsgState::Queued | MsgState::Delivered) => {}
            Some(MsgState::Cancelled) => {
                bail!("replacement input was cancelled; old session remains open")
            }
            None => bail!("replacement input outcome unknown; old session remains open"),
        }
        j.phase = j.phase.advance(V2Phase::Enqueued)?;
        save_v2(&path, &j)?;
    }
    if j.phase == V2Phase::Enqueued {
        let deadline = tokio::time::Instant::now() + r.timeout;
        loop {
            if r.oc.turn_proven(&j.replacement, &j.message).await? {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                bail!("replacement input has no proven turn; old session remains open");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        j.phase = j.phase.advance(V2Phase::Proven)?;
        save_v2(&path, &j)?;
    }
    if j.phase == V2Phase::Proven {
        // Shared with inventory only for the generation switch, never for model execution.
        let _presence = rotation_lock(r.config_dir).await?;
        // Same Fleet identity: tasks and role remain assigned to it, so no task
        // assignment can be lost by switching the session generation.
        let state = r.client.state().await?;
        let live = state
            .agents
            .get(r.agent)
            .context("coordinator disappeared")?;
        if live.session == r.old_generation && live.pane.as_deref() == Some(r.old_session) {
            r.client.write_unspooled(&j.up).await?;
        } else if live.pane.as_deref() == Some(j.replacement.as_str())
            && !live.session.is_empty()
            && live.session != r.old_generation
        {
            // The host may have inventoried this exact replacement first. It is safe
            // to adopt that generation only after its brief's turn was proven above.
            j.up.id = live.session.clone();
        } else {
            bail!("coordinator generation changed during rotation; old session remains open");
        }
        let state = r.client.state().await?;
        let live = state
            .agents
            .get(r.agent)
            .context("replacement not present in hub")?;
        if live.session != j.up.id || live.pane.as_deref() != Some(j.replacement.as_str()) {
            bail!("hub did not apply replacement generation; old session remains open");
        }
        j.phase = j.phase.advance(V2Phase::Activated)?;
        save_v2(&path, &j)?;
    }
    if j.phase == V2Phase::Activated {
        let state = r.client.state().await?;
        let live = state
            .agents
            .get(r.agent)
            .context("replacement not present in hub")?;
        if live.session != j.up.id || live.pane.as_deref() != Some(j.replacement.as_str()) {
            bail!("replacement generation changed; old session remains open");
        }
        let replacement =
            r.oc.get(&j.replacement)
                .await?
                .context("replacement session disappeared")?;
        owned_session(&replacement, r.oc, r.agent)?;
        if replacement.archived || !r.oc.turn_proven(&j.replacement, &j.message).await? {
            bail!("replacement is archived or its turn is not proven");
        }
        // Re-read ownership immediately before touching the old session.
        let current =
            r.oc.get(r.old_session)
                .await?
                .context("old session disappeared")?;
        check_old_session(&current, &j, r.oc, r.agent)?;
        if !current.archived {
            r.oc.interrupt(r.old_session).await?;
            r.oc.wait_stopped(r.old_session).await?;
            let stopped =
                r.oc.get(r.old_session)
                    .await?
                    .context("old session disappeared after interrupt")?;
            check_old_session(&stopped, &j, r.oc, r.agent)?;
            if stopped.archived {
                bail!("old session was archived during interrupt");
            }
            let state = r.client.state().await?;
            let live = state
                .agents
                .get(r.agent)
                .context("replacement not present in hub")?;
            if live.session != j.up.id || live.pane.as_deref() != Some(j.replacement.as_str()) {
                bail!("replacement generation changed before archive");
            }
            r.oc.archive(r.old_session).await?;
        }
        let archived =
            r.oc.get(r.old_session)
                .await?
                .context("old session disappeared after archive")?;
        check_old_session(&archived, &j, r.oc, r.agent)?;
        if !archived.archived || !r.oc.status(r.old_session).await?.stopped() {
            bail!("old session archive or stop is not confirmed");
        }
        j.phase = j.phase.advance(V2Phase::Archived)?;
        save_v2(&path, &j)?;
    }
    Ok(V2RotationResult {
        session: j.replacement,
        generation: j.up.id,
    })
}

/// `a` as one shell word.
pub(crate) fn sh_quote(a: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-./:@%+,".contains(c);
    if !a.is_empty() && a.chars().all(plain) {
        return a.to_string();
    }
    format!("'{}'", a.replace('\'', r"'\''"))
}

// ---------- the context-driven rotation trigger ----------

/// A rotation the host should nudge: which coordinator, and why.
pub struct Due {
    pub agent: String,
    pub why: String,
}

/// Evidence from the active OpenCode session and its synchronized durable log.
pub struct V2Usage {
    pub session: String,
    pub tokens: u64,
    pub auto_compactions: u64,
    pub last_compaction: Option<DateTime<Utc>>,
}

pub async fn v2_usage(oc: &crate::opencode::Oc, session: &str) -> Result<V2Usage> {
    let usage = oc.context_usage(session).await?;
    let through = usage["throughSeq"]
        .as_u64()
        .context("context usage has no watermark")?;
    let total_compactions = usage["compactionCount"]
        .as_u64()
        .context("context usage has no compaction count")?;
    let tokens = usage
        .pointer("/window/measured")
        .and_then(Value::as_u64)
        .context("context usage has no measured window")?;
    // Some Rune versions do not persist durable events. Occupancy is still useful;
    // a missing log must never be treated as proof of automatic compactions.
    let (auto_compactions, last_compaction) = v2_compactions(oc, session, through)
        .await
        .ok()
        .filter(|(count, _)| *count <= total_compactions)
        .unwrap_or_default();
    let current = oc.context_usage(session).await?;
    if current["throughSeq"].as_u64() != Some(through)
        || current["compactionCount"].as_u64() != Some(total_compactions)
        || current.pointer("/window/measured").and_then(Value::as_u64) != Some(tokens)
    {
        bail!("context changed while checking rotation");
    }
    Ok(V2Usage {
        session: session.into(),
        tokens,
        auto_compactions,
        last_compaction,
    })
}

async fn v2_compactions(
    oc: &crate::opencode::Oc,
    session: &str,
    through: u64,
) -> Result<(u64, Option<DateTime<Utc>>)> {
    use futures_util::StreamExt;
    let mut log = oc.log(session, None, false).await?;
    let mut last = None;
    let mut count = 0u64;
    let mut last_compaction = None;
    let mut synced = false;
    while let Some(item) = log.next().await {
        let event = item?;
        if event["type"] == "log.synced" {
            if event["aggregateID"].as_str() != Some(session)
                || event["seq"].as_u64().is_some_and(|n| Some(n) != last)
                || last.is_none_or(|n| n < through)
            {
                bail!("context log watermark or identity mismatch");
            }
            synced = true;
            break;
        }
        if event
            .pointer("/durable/aggregateID")
            .and_then(Value::as_str)
            != Some(session)
            || event.pointer("/data/sessionID").and_then(Value::as_str) != Some(session)
        {
            bail!("context log session mismatch");
        }
        let seq = event
            .pointer("/durable/seq")
            .and_then(Value::as_u64)
            .context("context log missing sequence")?;
        if seq != last.map_or(0, |n: u64| n.saturating_add(1)) {
            bail!("context log is incomplete or sequence is not increasing");
        }
        last = Some(seq);
        if event["type"] == "session.compaction.ended"
            && seq <= through
            && event.pointer("/data/reason").and_then(Value::as_str) == Some("auto")
        {
            let millis = event["created"]
                .as_i64()
                .context("compaction missing timestamp")?;
            let at =
                DateTime::from_timestamp_millis(millis).context("invalid compaction timestamp")?;
            count = count.checked_add(1).context("compaction count overflow")?;
            last_compaction = Some(last_compaction.map_or(at, |prev: DateTime<Utc>| prev.max(at)));
        }
    }
    if !synced {
        bail!("context log ended before synchronization");
    }
    Ok((count, last_compaction))
}

/// Only current-session evidence may trigger a nudge. A mismatched or unavailable
/// server response never falls back to legacy statusline or signal snapshots.
pub fn due_v2(
    state: &State,
    host: &str,
    rotation: &Rotation,
    threshold: Option<u64>,
    now: DateTime<Utc>,
    usage: &V2Usage,
    idle: bool,
) -> Option<Due> {
    let coord = state.coordinator()?;
    let agent = state.agents.get(coord)?;
    let generation = state.session_of(coord)?;
    if agent.host != host || agent.pane.as_deref() != Some(&usage.session) {
        return None;
    }
    if matches!(rotation, Rotation::Rotating { .. }) {
        return None;
    }
    if let Rotation::Nudged { session, at, .. } | Rotation::Failed { session, at, .. } = rotation
        && session == &generation
        && now - *at < RENUDGE
        && usage
            .last_compaction
            .is_none_or(|last| last <= *at || last > now)
    {
        return None;
    }
    if let Rotation::Done { session, .. } = rotation
        && session == &generation
    {
        return None;
    }
    let by_tokens = threshold
        .filter(|t| usage.tokens > 0 && usage.tokens >= *t)
        .map(|t| {
            format!(
                "your context is at {} tokens, past the fleet.toml threshold of {t}",
                usage.tokens
            )
        });
    let by_compactions = (idle && usage.auto_compactions >= u64::from(crate::stuck::COMPACTIONS))
        .then(|| {
            format!(
                "your context was compacted {} times this session",
                usage.auto_compactions
            )
        });
    Some(Due {
        agent: coord.into(),
        why: by_tokens.or(by_compactions)?,
    })
}

/// #458: a nudge the coordinator did not act on is repeated after this long, or sooner after a
/// later compaction.
pub const RENUDGE: chrono::Duration = chrono::Duration::hours(6);

/// The tell the host sends the coordinator when a rotation is due: write the handover, rotate,
/// end the turn. The kind is not a calm one, so a busy coordinator is rung now rather than
/// after the digest window.
pub fn nudge_tell(due: &Due) -> MsgSent {
    MsgSent {
        to: due.agent.clone(),
        kind: NUDGE_KIND.into(),
        reference: "coordinator-rotate".into(),
        text: format!(
            "Rotate: {}. Write the handover (open asks, in-flight work, decisions pending, \
                standing leads), run `agent-fleet coordinator rotate`, and end the turn.",
            due.why
        ),
        closes: vec![],
        group: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;
    use serde_json::json;

    #[test]
    fn v2_phase_table_refuses_skips_and_replays() {
        use V2Phase::*;
        let phases = [
            Reserved, Created, Configured, Submitting, Enqueued, Proven, Activated, Archived,
        ];
        for pair in phases.windows(2) {
            assert_eq!(pair[0].advance(pair[1]).unwrap(), pair[1]);
        }
        for (i, from) in phases.iter().enumerate() {
            for (j, to) in phases.iter().enumerate() {
                if j != i + 1 {
                    assert!(from.advance(*to).is_err(), "{from:?} -> {to:?}");
                }
            }
        }
    }

    #[test]
    fn v2_attempts_resume_the_same_session_and_refuse_other_unfinished_work() {
        use crate::event::{Actor, ActorKind, AgentState, AgentUp, Envelope, Known};
        use crate::opencode::FleetMeta;
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(next_v2_attempt(dir.path(), "ses_old").unwrap(), 1);
        let up = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(AgentUp {
                agent: "agent:h/local/coordinator".into(),
                host: "h".into(),
                kind: Some("opencode".into()),
                state: AgentState::Working,
                pane: Some("ses_new".into()),
            }),
        );
        let mut j = V2Journal {
            attempt: 1,
            server: "local".into(),
            instance: "default".into(),
            agent: "agent:h/local/coordinator".into(),
            old_session: "ses_old".into(),
            old_generation: ulid::Ulid::new().to_string(),
            old_fleet: FleetMeta {
                rotated_from: None,
                instance: "default".into(),
                host: "h".into(),
                server: "local".into(),
                name: "coordinator".into(),
                agent: "agent:h/local/coordinator".into(),
                spawn: None,
                run: None,
                level: None,
                lead: None,
                role: None,
            },
            directory: "/repo".into(),
            oc_agent: Some("build".into()),
            model: None,
            permissions: None,
            replacement: "ses_new".into(),
            message: "fleet-rotate-1".into(),
            brief: "handover".into(),
            up,
            phase: V2Phase::Enqueued,
        };
        let path = v2_journal_path(dir.path(), 1);
        save_v2(&path, &j).unwrap();
        assert_eq!(next_v2_attempt(dir.path(), "ses_old").unwrap(), 1);
        assert!(next_v2_attempt(dir.path(), "ses_other").is_err());
        j.phase = V2Phase::Archived;
        save_v2(&path, &j).unwrap();
        assert_eq!(next_v2_attempt(dir.path(), "ses_new").unwrap(), 2);
    }

    #[test]
    fn v2_session_ownership_is_scoped_to_instance_server_and_agent() {
        use crate::opencode::{FleetMeta, Oc, SessionInfo};
        let oc = Oc::new("http://127.0.0.1:1", "instance", "local");
        let mut session = SessionInfo {
            id: "ses_old".into(),
            title: "coordinator".into(),
            directory: "/repo".into(),
            agent: Some("build".into()),
            model: None,
            permissions: None,
            archived: false,
            fleet: Some(FleetMeta {
                rotated_from: None,
                instance: "instance".into(),
                host: "h".into(),
                server: "local".into(),
                name: "coordinator".into(),
                agent: "agent:h/local/coordinator".into(),
                spawn: None,
                run: None,
                level: None,
                lead: None,
                role: None,
            }),
        };
        assert!(owned_session(&session, &oc, "agent:h/local/coordinator").is_ok());
        assert!(owned_session(&session, &oc, "agent:h/local/other").is_err());
        session.fleet.as_mut().unwrap().server = "foreign".into();
        assert!(owned_session(&session, &oc, "agent:h/local/coordinator").is_err());
        session.fleet = None;
        assert!(owned_session(&session, &oc, "agent:h/local/coordinator").is_err());
    }

    fn rt(sec: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + sec, 0).unwrap()
    }

    fn idle_rotation() -> Rotation {
        Rotation::Idle { last_attempt: 0 }
    }

    #[tokio::test]
    async fn nudge_gate_persists_and_rejects_another_generation() {
        let dir = tempfile::tempdir().unwrap();
        let event = RotationEvent::Nudge {
            session: "up-1".into(),
            at: rt(1),
            why: "context".into(),
        };
        let saved = update_rotation(dir.path(), &event).await.unwrap();
        assert_eq!(read_rotation(dir.path()).await.unwrap(), saved);
        let before = std::fs::read(rotation_path(dir.path())).unwrap();
        let wrong = RotationEvent::Nudge {
            session: "up-2".into(),
            at: rt(2),
            why: "stale".into(),
        };
        assert!(update_rotation(dir.path(), &wrong).await.is_err());
        assert_eq!(std::fs::read(rotation_path(dir.path())).unwrap(), before);
        let next = update_rotation(
            dir.path(),
            &RotationEvent::NewIncarnation {
                session: "up-2".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(next, idle_rotation());
    }

    /// Files written before an attempt carried its agent id still parse; recovery falls back
    /// only for those legacy files.
    #[test]
    fn a_rotation_file_without_the_attempt_agent_still_reads() {
        let value = serde_json::json!({
            "state": "rotating",
            "attempt": 1,
            "session": "up-1",
            "pid": 4242,
            "pid_started": null,
            "started": rt(10),
            "step": { "step": "waiting_rest" },
            "handover": "open asks: none",
            "pane": "w:1"
        });
        let rotation: Rotation = serde_json::from_value(value).unwrap();
        assert!(matches!(
            rotation,
            Rotation::Rotating { ref agent, .. } if agent.is_empty()
        ));
    }

    /// A finish child is trusted only while its pinned pid lives. Once it is gone, recovery —
    /// not a person moving files — fails the attempt and puts its handover back.
    #[test]
    fn the_handover_must_exist_be_written_and_be_fresh() {
        let d = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let err = read_handover(d.path(), now).unwrap_err().to_string();
        assert!(err.contains(HANDOVER), "names the file to write: {err}");
        std::fs::write(handover_path(d.path()), " \n").unwrap();
        assert!(read_handover(d.path(), now).is_err(), "a blank one is none");
        std::fs::write(handover_path(d.path()), "open asks: none").unwrap();
        assert_eq!(read_handover(d.path(), now).unwrap(), "open asks: none");
        let later = now + Duration::from_secs(31 * 60);
        let err = read_handover(d.path(), later).unwrap_err().to_string();
        assert!(err.contains("old"), "a stale one is refused: {err}");
    }

    #[test]
    fn only_the_role_holder_rotates() {
        let id = |n: &str| format!("agent:h/s/{n}");
        let ev = |body| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: id("x"),
                },
                "p",
                body,
            )
            .into_event()
        };
        let mut s = State::default();
        assert!(refuse_unless_coordinator(&s, &id("coordinator")).is_err());
        for n in ["coordinator", "lead"] {
            s.apply(&ev(Known::AgentUp(AgentUp {
                agent: id(n),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: None,
            })));
        }
        s.apply(&ev(Known::AgentRole(AgentRole {
            model_role: None,
            agent: id("coordinator"),
            level: Some(Level::RootCoordinator),
            lead: None,
            domain: None,
        })));
        assert!(refuse_unless_coordinator(&s, &id("coordinator")).is_ok());
        let err = refuse_unless_coordinator(&s, &id("lead"))
            .unwrap_err()
            .to_string();
        assert!(err.contains(&id("coordinator")), "names the holder: {err}");
    }

    #[test]
    fn the_rotated_prompt_is_the_coordinator_prompt_then_the_handover() {
        let p = rotated_prompt("RULES", "asks: none\n");
        assert!(p.starts_with("RULES"));
        let (rules, rest) = (p.find("RULES").unwrap(), p.find("asks: none").unwrap());
        assert!(rules < rest);
        assert!(p.contains("Handover"), "{p}");
    }

    #[test]
    fn the_standing_leads_are_the_domain_leads_that_are_up() {
        let id = |n: &str| format!("agent:h/s/{n}");
        let ev = |body| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: id("x"),
                },
                "p",
                body,
            )
            .into_event()
        };
        let mut s = State::default();
        for n in ["lead-a", "lead-b", "worker", "coordinator"] {
            s.apply(&ev(Known::AgentUp(AgentUp {
                agent: id(n),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            })));
        }
        let role = |n: &str, level| {
            Known::AgentRole(AgentRole {
                model_role: None,
                agent: id(n),
                level: Some(level),
                lead: None,
                domain: None,
            })
        };
        s.apply(&ev(role("lead-a", Level::DomainLead)));
        s.apply(&ev(role("lead-b", Level::DomainLead)));
        s.apply(&ev(role("coordinator", Level::RootCoordinator)));
        s.apply(&ev(Known::AgentDown(AgentDown {
            agent: id("lead-b"),
            reason: Some("gone".into()),
            session: None,
        })));
        assert_eq!(standing_leads(&s), [id("lead-a")]);
        assert_eq!(
            failure_recipients(&s, true),
            [id("lead-a"), COORDINATOR.to_string()]
        );
        assert_eq!(failure_recipients(&s, false), [COORDINATOR.to_string()]);
    }

    #[test]
    fn a_quoted_command_reads_back_as_the_same_argv() {
        let argv = ["tool", "a b", "it's", "`x` \"y\" $z", "", "plain-1.md"];
        let cmd: Vec<_> = argv.iter().map(|a| sh_quote(a)).collect();
        let out = std::process::Command::new("sh")
            .args(["-c", &format!("printf '%s\\n' {}", cmd.join(" "))])
            .output()
            .unwrap();
        let back = String::from_utf8(out.stdout).unwrap();
        assert_eq!(back.lines().collect::<Vec<_>>(), argv);
    }

    fn coordinator_state(host: &str, kind: Option<&str>) -> State {
        let ev = |body| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: "agent:h/s/coordinator".into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        let mut s = State::default();
        s.apply(&ev(Known::AgentUp(AgentUp {
            agent: "agent:h/s/coordinator".into(),
            host: host.into(),
            kind: kind.map(str::to_string),
            state: AgentState::Working,
            pane: Some("w:1".into()),
        })));
        s.apply(&ev(Known::AgentRole(AgentRole {
            model_role: None,
            agent: "agent:h/s/coordinator".into(),
            level: Some(Level::RootCoordinator),
            lead: None,
            domain: None,
        })));
        s
    }

    #[tokio::test]
    async fn v2_usage_counts_only_complete_automatic_compactions() {
        let fake = crate::opencode_fake::FakeOc::start("test", "s").await;
        fake.set_context_usage(
            "ses_test",
            json!({"sessionID":"ses_test", "throughSeq":3,
            "window":{"measured":150000}, "compactionCount":4}),
        );
        fake.push_compaction("ses_test", 0, "auto");
        fake.push_compaction("ses_test", 1, "manual");
        fake.push_compaction("ses_test", 2, "auto");
        fake.push_compaction("ses_test", 3, "auto");
        fake.push_compaction("ses_test", 4, "auto"); // after the usage watermark
        let evidence = v2_usage(&fake.oc, "ses_test").await.unwrap();
        assert_eq!((evidence.tokens, evidence.auto_compactions), (150000, 3));
        let mut state = coordinator_state("h", Some("opencode"));
        state.agents.get_mut("agent:h/s/coordinator").unwrap().pane = Some("ses_test".into());
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(150000),
                Utc::now(),
                &evidence,
                false
            )
            .is_some()
        );
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(150001),
                Utc::now(),
                &evidence,
                false
            )
            .is_none()
        );
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                None,
                Utc::now(),
                &evidence,
                true
            )
            .is_some()
        );
        assert!(
            due_v2(
                &state,
                "other",
                &idle_rotation(),
                None,
                Utc::now(),
                &evidence,
                true
            )
            .is_none()
        );
        state.agents.get_mut("agent:h/s/coordinator").unwrap().pane = Some("ses_new".into());
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(1),
                Utc::now(),
                &evidence,
                true
            )
            .is_none()
        );
        fake.omit_synced(true);
        let no_log = v2_usage(&fake.oc, "ses_test").await.unwrap();
        assert_eq!(no_log.auto_compactions, 0);
        fake.set_context_usage(
            "ses_test",
            json!({"sessionID":"ses_other", "throughSeq":3,"window":{"measured":150000}}),
        );
        assert!(v2_usage(&fake.oc, "ses_test").await.is_err());
    }

    #[test]
    fn v2_rotation_nudges_only_current_generation_and_rearms_safely() {
        let mut state = coordinator_state("h", Some("opencode"));
        let coord = "agent:h/s/coordinator";
        let generation = state.session_of(coord).unwrap();
        state.agents.get_mut(coord).unwrap().pane = Some("ses_current".into());
        let at = Utc::now();
        let mut usage = V2Usage {
            session: "ses_current".into(),
            tokens: 149_999,
            auto_compactions: 2,
            last_compaction: None,
        };
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(150_000),
                at,
                &usage,
                true
            )
            .is_none()
        );
        usage.auto_compactions = 3;
        assert!(due_v2(&state, "h", &idle_rotation(), None, at, &usage, false).is_none());
        assert!(due_v2(&state, "h", &idle_rotation(), None, at, &usage, true).is_some());
        let nudged = next_rotation(
            &idle_rotation(),
            &RotationEvent::Nudge {
                session: generation.clone(),
                at,
                why: "context".into(),
            },
        )
        .unwrap();
        assert!(
            due_v2(
                &state,
                "h",
                &nudged,
                None,
                at + RENUDGE - chrono::Duration::seconds(1),
                &usage,
                true
            )
            .is_none()
        );
        assert!(due_v2(&state, "h", &nudged, None, at + RENUDGE, &usage, true).is_some());
        usage.last_compaction = Some(at + chrono::Duration::seconds(1));
        assert!(due_v2(&state, "h", &nudged, None, at, &usage, true).is_none());
        assert!(
            due_v2(
                &state,
                "h",
                &nudged,
                None,
                at + chrono::Duration::seconds(2),
                &usage,
                true
            )
            .is_some()
        );
        let failed = Rotation::Failed {
            attempt: 1,
            session: generation.clone(),
            reason: "failed".into(),
            at_shell: false,
            at,
        };
        usage.last_compaction = None;
        usage.tokens = 150_000;
        assert!(due_v2(&state, "h", &failed, Some(150_000), at, &usage, true).is_none());
        assert!(
            due_v2(
                &state,
                "h",
                &failed,
                Some(150_000),
                at + RENUDGE,
                &usage,
                true
            )
            .is_some()
        );
        let rotating: Rotation = serde_json::from_value(json!({
            "state":"rotating", "attempt":1, "session":generation, "agent":coord,
            "pid":1, "pid_started":null, "started":at,
            "step":{"step":"waiting_rest"}, "handover":"handover", "pane":"ses_current"
        }))
        .unwrap();
        assert!(due_v2(&state, "h", &rotating, Some(150_000), at, &usage, true).is_none());
        state.agents.get_mut(coord).unwrap().pane = Some("ses_new".into());
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(150_000),
                at,
                &usage,
                true
            )
            .is_none()
        );
        state.agents.get_mut(coord).unwrap().pane = Some("ses_current".into());
        state.roles.clear();
        assert!(
            due_v2(
                &state,
                "h",
                &idle_rotation(),
                Some(150_000),
                at,
                &usage,
                true
            )
            .is_none()
        );
    }

    #[test]
    fn the_nudge_tell_goes_to_the_coordinator_with_the_rotation_steps() {
        let nudge = nudge_tell(&Due {
            agent: "agent:h/s/coordinator".into(),
            why: "your context is at 151234 tokens".into(),
        });
        assert_eq!(nudge.to, "agent:h/s/coordinator");
        assert!(
            ![
                "ACK",
                "INFO",
                "FYI",
                "REPORT",
                "OPEN",
                "DONE",
                "IDLE",
                "HELD",
                "UNMANAGED",
                "MERGED",
                "RETIRE",
                "FIX",
                "DIGEST",
                "orphan-pr"
            ]
            .contains(&nudge.kind.as_str()),
            "an urgent kind rings a busy coordinator now, not after the digest window"
        );
        assert!(
            nudge.text.contains("agent-fleet coordinator rotate"),
            "{nudge:?}"
        );
        assert!(nudge.text.contains("handover"), "{nudge:?}");
        assert!(nudge.text.contains("151234"), "the token count: {nudge:?}");
    }

    /// #458: a failed rotation stands until a new incarnation of the coordinator comes up; only
    /// its own session-scoped report counts.
    #[test]
    fn a_failed_rotation_stands_until_a_new_session_comes_up() {
        let c = "agent:h/s/coordinator";
        let mut s = coordinator_state("h", Some("claude"));
        let session = s.session_of(c).unwrap();
        let by = |actor: &str, body: Known| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        let started = || RotateStarted {
            agent: c.into(),
            session: session.clone(),
            attempt: 1,
        };
        let failed = || RotateFailed {
            agent: c.into(),
            reason: "the old session did not leave".into(),
            session: Some(session.clone()),
            attempt: Some(1),
            at_shell: Some(false),
        };
        s.apply(&by("agent:h/s/other", Known::RotateStarted(started())));
        s.apply(&by("agent:h/s/other", Known::RotateFailed(failed())));
        assert!(
            matches!(s.rotations[c], crate::state::Rotation::Fresh { .. }),
            "someone else's report"
        );
        s.apply(&by(c, Known::RotateStarted(started())));
        s.apply(&by(c, Known::RotateFailed(failed())));
        assert!(matches!(
            &s.rotations[c],
            crate::state::Rotation::Failed { reason, .. } if reason == "the old session did not leave"
        ));
        let host = |body| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                body,
            )
            .into_event()
        };
        let up = || {
            host(Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }))
        };
        s.apply(&host(Known::AgentDown(AgentDown {
            agent: c.into(),
            reason: Some("agent left the pane".into()),
            session: Some(session.clone()),
        })));
        assert!(
            matches!(s.rotations[c], crate::state::Rotation::Failed { .. }),
            "the pane at its shell"
        );
        s.apply(&up());
        assert!(
            matches!(s.rotations[c], crate::state::Rotation::Fresh { .. }),
            "a new session came up"
        );
    }
}

#[cfg(test)]
mod v2_integration_tests {
    use super::*;
    use crate::event::{Actor, ActorKind, AgentRole, AgentState, AgentUp, Envelope, Known};
    use axum::{
        Json, Router,
        extract::{Path as RoutePath, State as RouteState},
        http::StatusCode,
        routing::{get, post, put},
    };
    use serde_json::json;
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    #[derive(Default)]
    struct Fake {
        fleet: State,
        sessions: HashMap<String, Value>,
        messages: HashMap<String, Vec<Value>>,
        environments: HashMap<String, Value>,
        starts: usize,
        prompts: usize,
        lose_prompt: bool,
        interrupts: usize,
        archives: usize,
        answer: bool,
        lose_archive_response: bool,
        stop_status_error: bool,
        archived_status_error: bool,
        mutate_on_interrupt: bool,
        mutate_on_archive: bool,
        ignore_archive: bool,
        old_active: bool,
    }
    type Shared = Arc<Mutex<Fake>>;
    async fn state(RouteState(fake): RouteState<Shared>) -> Json<State> {
        Json(fake.lock().unwrap().fleet.clone())
    }
    async fn event(RouteState(fake): RouteState<Shared>, Json(value): Json<Value>) -> Json<Value> {
        let e: crate::event::Event = serde_json::from_value(value).unwrap();
        fake.lock().unwrap().fleet.apply(&e);
        Json(json!({"duplicate":false}))
    }
    async fn create(RouteState(fake): RouteState<Shared>, Json(req): Json<Value>) -> Json<Value> {
        let mut f = fake.lock().unwrap();
        let id = req["id"].as_str().unwrap().to_owned();
        if !f.sessions.contains_key(&id) {
            f.starts += 1;
            let mut session = req;
            session["time"] = json!({});
            f.sessions.insert(id.clone(), session);
        }
        Json(json!({"data": f.sessions[&id]}))
    }
    async fn session(
        RouteState(fake): RouteState<Shared>,
        RoutePath(id): RoutePath<String>,
    ) -> Result<Json<Value>, StatusCode> {
        let f = fake.lock().unwrap();
        f.sessions
            .get(&id)
            .map(|v| Json(json!({"data":v})))
            .ok_or(StatusCode::NOT_FOUND)
    }
    async fn archive(
        RouteState(fake): RouteState<Shared>,
        RoutePath(id): RoutePath<String>,
        Json(_): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let mut f = fake.lock().unwrap();
        f.archives += 1;
        if !f.ignore_archive {
            f.sessions.get_mut(&id).unwrap()["time"]["archived"] = json!(1);
        }
        if f.mutate_on_archive {
            f.sessions.get_mut(&id).unwrap()["metadata"]["fleet"]["agent"] = json!("agent:other");
        }
        let status = if std::mem::take(&mut f.lose_archive_response) {
            StatusCode::INTERNAL_SERVER_ERROR
        } else {
            StatusCode::OK
        };
        (status, Json(json!({})))
    }
    async fn environment(
        RouteState(fake): RouteState<Shared>,
        RoutePath(id): RoutePath<String>,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        fake.lock().unwrap().environments.insert(id, body);
        Json(json!({}))
    }
    async fn prompt(
        RouteState(fake): RouteState<Shared>,
        RoutePath(id): RoutePath<String>,
        Json(req): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let mut f = fake.lock().unwrap();
        f.prompts += 1;
        if f.lose_prompt {
            // Rune accepted then cancelled the input and forgot its ID before the
            // response was lost: another POST would start it again.
            f.messages
                .entry(id.clone())
                .or_default()
                .push(json!({"id":req["id"],"type":"user"}));
            f.messages
                .get_mut(&id)
                .unwrap()
                .retain(|m| m["id"] != req["id"]);
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({})));
        }
        let answer = f.answer;
        let messages = f.messages.entry(id.clone()).or_default();
        if !messages.iter().any(|m| m["id"] == req["id"]) {
            messages.push(json!({"id":req["id"],"type":"user"}));
            if answer {
                messages.push(json!({"id":"msg_answer","type":"assistant"}));
            }
        }
        (
            StatusCode::OK,
            Json(json!({"data":{"id":req["id"],"sessionID":id}})),
        )
    }
    async fn inbox() -> Json<Value> {
        Json(json!({"data":[]}))
    }
    async fn message(
        RouteState(fake): RouteState<Shared>,
        RoutePath((id, mid)): RoutePath<(String, String)>,
    ) -> (StatusCode, Json<Value>) {
        let f = fake.lock().unwrap();
        match f
            .messages
            .get(&id)
            .and_then(|items| items.iter().find(|m| m["id"] == mid))
        {
            Some(item) => (StatusCode::OK, Json(json!({"data":item}))),
            None => (
                StatusCode::NOT_FOUND,
                Json(json!({"type":"MessageNotFoundError"})),
            ),
        }
    }
    async fn messages(
        RouteState(fake): RouteState<Shared>,
        RoutePath(id): RoutePath<String>,
    ) -> Json<Value> {
        Json(
            json!({"data":fake.lock().unwrap().messages.get(&id).cloned().unwrap_or_default(), "cursor":{}}),
        )
    }
    async fn log(RoutePath(id): RoutePath<String>) -> impl axum::response::IntoResponse {
        (
            [("content-type", "text/event-stream")],
            format!(
                "data: {}\n\n",
                json!({"type":"log.synced", "aggregateID":id})
            ),
        )
    }
    async fn interrupt(RouteState(fake): RouteState<Shared>) -> Json<Value> {
        let mut f = fake.lock().unwrap();
        f.interrupts += 1;
        if f.mutate_on_interrupt {
            f.sessions.get_mut("ses_old").unwrap()["location"]["directory"] = json!("/changed");
        }
        Json(json!({}))
    }
    async fn status_permission(RouteState(fake): RouteState<Shared>) -> (StatusCode, Json<Value>) {
        let f = fake.lock().unwrap();
        let archived = f.sessions["ses_old"]["time"].get("archived").is_some();
        if f.stop_status_error || (archived && f.archived_status_error) {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({})));
        }
        (StatusCode::OK, Json(json!({"data":[]})))
    }
    async fn no_forms() -> Json<Value> {
        Json(json!({"data":[]}))
    }
    async fn active(RouteState(fake): RouteState<Shared>) -> Json<Value> {
        let f = fake.lock().unwrap();
        Json(if f.old_active {
            json!({"data":{"ses_old":{}}})
        } else {
            json!({"data":{}})
        })
    }
    async fn rig(
        answer: bool,
    ) -> (
        Shared,
        tempfile::TempDir,
        crate::opencode::Oc,
        crate::client::Client,
        Actor,
        String,
        tokio::task::JoinHandle<()>,
    ) {
        let agent = "agent:h/local/coordinator";
        let actor = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let up = Envelope::new(
            actor.clone(),
            "p",
            Known::AgentUp(AgentUp {
                agent: agent.into(),
                host: "h".into(),
                kind: Some("opencode".into()),
                state: AgentState::Idle,
                pane: Some("ses_old".into()),
            }),
        );
        let mut f = Fake {
            answer,
            ..Fake::default()
        };
        f.fleet.apply(&up.clone().into_event());
        f.fleet.apply(
            &Envelope::new(
                actor.clone(),
                "p",
                Known::AgentRole(AgentRole {
                    agent: agent.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                    model_role: None,
                }),
            )
            .into_event(),
        );
        f.sessions.insert("ses_old".into(), json!({"id":"ses_old", "title":"coordinator", "location":{"directory":"/repo"}, "agent":"build", "metadata":{"fleet":{"instance":"default", "server":"local", "host":"h", "name":"coordinator", "agent":agent, "spawn":null,"run":null,"level":null,"lead":null,"role":null}}, "time":{}}));
        let shared = Arc::new(Mutex::new(f));
        let app = Router::new()
            .route("/state", get(state))
            .route("/events", post(event))
            .route("/api/session", post(create))
            .route("/api/session/{id}", get(session).patch(archive))
            .route("/api/session/{id}/environment", put(environment))
            .route("/api/session/{id}/prompt", post(prompt))
            .route("/api/session/{id}/inbox", get(inbox))
            .route("/api/session/{id}/message/{mid}", get(message))
            .route("/api/session/{id}/message", get(messages))
            .route("/api/experimental/session/{id}/log", get(log))
            .route("/api/session/{id}/interrupt", post(interrupt))
            .route("/api/session/{id}/permission", get(status_permission))
            .route("/api/session/{id}/form", get(no_forms))
            .route("/api/session/active", get(active))
            .with_state(shared.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let client = crate::client::Client::new(&base, "tok".into(), dir.path().join("spool"));
        (
            shared,
            dir,
            crate::opencode::Oc::new(base, "default", "local"),
            client,
            actor,
            up.id,
            server,
        )
    }
    async fn run(
        oc: &crate::opencode::Oc,
        client: &crate::client::Client,
        actor: &Actor,
        dir: &Path,
        generation: &str,
    ) -> Result<V2RotationResult> {
        rotate_v2(V2RotationRequest {
            oc,
            client,
            actor: actor.clone(),
            project: "event-project",
            session_project: "p",
            data_dir: dir,
            config_dir: dir,
            attempt: 1,
            agent: "agent:h/local/coordinator",
            old_session: "ses_old",
            old_generation: generation,
            profile_model: None,
            environment: [
                ("AGENT_FLEET_HUB".into(), "http://wrong".into()),
                ("AGENT_FLEET_HOST".into(), "wrong".into()),
                ("AGENT_FLEET_PROJECT".into(), "wrong".into()),
                ("AGENT_FLEET_TOKEN".into(), "do-not-forward".into()),
                ("CUSTOM_PROFILE_SETTING".into(), "unchanged".into()),
                ("FLEET_PATH".into(), "~/rotation-data".into()),
            ]
            .into_iter()
            .collect(),
            brief: "continue",
            timeout: Duration::from_millis(1),
        })
        .await
    }
    #[tokio::test]
    async fn environment_recovery_requires_the_rotated_generation_and_its_original_spawn() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        {
            let mut state = fake.lock().unwrap();
            let meta = &mut state.sessions.get_mut("ses_old").unwrap()["metadata"]["fleet"];
            meta["spawn"] = json!("original");
            meta["run"] = json!("first");
        }
        let result = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        let mut session = oc.get(&result.session).await.unwrap().unwrap();
        assert_eq!(
            original_spawn(dir.path(), &session, &result.generation).unwrap(),
            ("original".into(), "ses_old".into())
        );
        assert!(original_spawn(dir.path(), &session, &generation).is_err());
        session.fleet.as_mut().unwrap().rotated_from = Some("ses_other".into());
        assert!(original_spawn(dir.path(), &session, &result.generation).is_err());
        server.abort();
    }

    #[tokio::test]
    async fn rotation_drops_a_stale_coordinator_lead() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        fake.lock().unwrap().sessions.get_mut("ses_old").unwrap()["metadata"]["fleet"]["lead"] =
            json!("agent:h/local/former-lead");
        let result = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        let f = fake.lock().unwrap();
        assert!(f.sessions[&result.session]["metadata"]["fleet"]["lead"].is_null());
        drop(f);
        server.abort();
    }

    #[tokio::test]
    async fn ambiguous_submission_is_never_replayed_after_restart() {
        let (fake, dir, oc, client, actor, generation, server) = rig(false).await;
        fake.lock().unwrap().lose_prompt = true;
        assert!(
            run(&oc, &client, &actor, dir.path(), &generation)
                .await
                .is_err()
        );
        let journal: V2Journal =
            serde_json::from_slice(&std::fs::read(v2_journal_path(dir.path(), 1)).unwrap())
                .unwrap();
        assert_eq!(journal.phase, V2Phase::Submitting);
        fake.lock().unwrap().lose_prompt = false;
        assert!(
            run(&oc, &client, &actor, dir.path(), &generation)
                .await
                .is_err()
        );
        let f = fake.lock().unwrap();
        assert_eq!((f.prompts, f.interrupts, f.archives), (1, 0, 0));
        assert!(f.sessions["ses_old"]["time"].get("archived").is_none());
        drop(f);
        server.abort();
    }

    #[tokio::test]
    async fn rotation_preserves_existing_session_permissions_exactly() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        let rules = json!([
            {"action":"bash","resource":"*","effect":"deny"},
            {"action":"read","resource":"*.secret","effect":"ask"}
        ]);
        fake.lock().unwrap().sessions.get_mut("ses_old").unwrap()["permissions"] = rules.clone();
        let result = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        assert_eq!(
            fake.lock().unwrap().sessions[&result.session]["permissions"],
            rules
        );
        server.abort();
    }

    #[tokio::test]
    async fn proven_rotation_archives_only_after_new_generation_and_is_idempotent() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        let first = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        let again = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        assert_eq!(first, again);
        let f = fake.lock().unwrap();
        assert_eq!((f.starts, f.interrupts, f.archives), (1, 1, 1));
        let variables = &f.environments[&first.session]["variables"];
        assert!(Path::new(variables["TMPDIR"].as_str().unwrap()).is_dir());
        assert_eq!(variables["TMP"], variables["TMPDIR"]);
        assert_eq!(variables["TEMP"], variables["TMPDIR"]);
        assert!(
            variables["AGENT_FLEET_HUB"]
                .as_str()
                .unwrap()
                .starts_with("http://127.0.0.1:")
        );
        assert_eq!(variables["AGENT_FLEET_HOST"], "h");
        assert_eq!(variables["AGENT_FLEET_PROJECT"], "p");
        assert_eq!(variables["AGENT_FLEET_AGENT"], "agent:h/local/coordinator");
        assert_eq!(variables["AGENT_FLEET_SESSION_ID"], first.session);
        assert_eq!(variables["CUSTOM_PROFILE_SETTING"], "unchanged");
        let home = directories::BaseDirs::new()
            .unwrap()
            .home_dir()
            .join("rotation-data");
        assert_eq!(variables["FLEET_PATH"], home.to_str().unwrap());
        assert!(variables.get("AGENT_FLEET_TOKEN").is_none());
        let live = &f.fleet.agents["agent:h/local/coordinator"];
        assert_eq!(live.session, first.generation);
        assert_eq!(live.pane.as_deref(), Some(first.session.as_str()));
        assert!(f.sessions["ses_old"]["time"]["archived"].is_number());
        drop(f);
        server.abort();
    }
    #[tokio::test]
    async fn lost_archive_response_is_reconciled_without_a_second_interrupt() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        fake.lock().unwrap().lose_archive_response = true;
        assert!(
            run(&oc, &client, &actor, dir.path(), &generation)
                .await
                .is_err()
        );
        let result = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        let f = fake.lock().unwrap();
        assert_eq!((f.starts, f.interrupts, f.archives), (1, 1, 1));
        assert_eq!(
            f.fleet.agents["agent:h/local/coordinator"].pane.as_deref(),
            Some(result.session.as_str())
        );
        drop(f);
        server.abort();
    }

    #[tokio::test]
    async fn rotation_never_archives_without_stop_and_unchanged_ownership() {
        for change_identity in [false, true] {
            let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
            {
                let mut f = fake.lock().unwrap();
                f.stop_status_error = !change_identity;
                f.mutate_on_interrupt = change_identity;
            }
            assert!(
                run(&oc, &client, &actor, dir.path(), &generation)
                    .await
                    .is_err()
            );
            let f = fake.lock().unwrap();
            assert_eq!((f.interrupts, f.archives), (1, 0));
            assert!(f.sessions["ses_old"]["time"].get("archived").is_none());
            drop(f);
            let journal: V2Journal =
                serde_json::from_slice(&std::fs::read(v2_journal_path(dir.path(), 1)).unwrap())
                    .unwrap();
            assert_eq!(journal.phase, V2Phase::Activated);
            server.abort();
        }
    }

    #[tokio::test]
    async fn rotation_waits_for_active_old_session_to_stop() {
        let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
        fake.lock().unwrap().old_active = true;
        let (result, ()) =
            tokio::join!(run(&oc, &client, &actor, dir.path(), &generation), async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let mut f = fake.lock().unwrap();
                assert_eq!(f.archives, 0);
                f.old_active = false;
            });
        result.unwrap();
        assert_eq!(fake.lock().unwrap().archives, 1);
        server.abort();
    }

    #[tokio::test]
    async fn rotation_records_archived_only_after_archive_and_stop_are_verified() {
        for case in 0..3 {
            let (fake, dir, oc, client, actor, generation, server) = rig(true).await;
            {
                let mut f = fake.lock().unwrap();
                f.ignore_archive = case == 0;
                f.archived_status_error = case == 1;
                f.mutate_on_archive = case == 2;
            }
            assert!(
                run(&oc, &client, &actor, dir.path(), &generation)
                    .await
                    .is_err()
            );
            assert_eq!(fake.lock().unwrap().archives, 1);
            let journal: V2Journal =
                serde_json::from_slice(&std::fs::read(v2_journal_path(dir.path(), 1)).unwrap())
                    .unwrap();
            assert_eq!(journal.phase, V2Phase::Activated);
            server.abort();
        }
    }

    #[tokio::test]
    async fn rotation_request_survives_reload_and_rejects_another_generation() {
        let dir = tempfile::tempdir().unwrap();
        let spawn: crate::event::SpawnRequested = serde_json::from_value(json!({
            "name":"coordinator", "agent":"agent:h/local/coordinator", "host":"h", "session":"local",
            "repo":"org/repo", "branch":"main", "profile":"p", "brief":"initial", "why":"test"
        })).unwrap();
        let job = RotationJob {
            attempt: 1,
            agent: spawn.agent.clone(),
            host: "h".into(),
            server: "local".into(),
            old_session: "ses_old".into(),
            old_generation: "generation".into(),
            project: "p".into(),
            spawn,
            brief: "handover".into(),
            completed: false,
        };
        queue_job(dir.path(), &job).await.unwrap();
        queue_job(dir.path(), &job).await.unwrap();
        let loaded = read_job(dir.path()).unwrap().unwrap();
        assert_eq!(loaded.brief, "handover");
        assert_eq!(loaded.old_generation, "generation");
        let mut other = job.clone();
        other.old_generation = "other".into();
        assert!(queue_job(dir.path(), &other).await.is_err());
        complete_job(dir.path(), &job).await.unwrap();
        assert!(read_job(dir.path()).unwrap().unwrap().completed);
    }

    #[tokio::test]
    async fn model_wait_does_not_hold_presence_fence() {
        let (_fake, dir, oc, client, actor, generation, server) = rig(false).await;
        let request = V2RotationRequest {
            oc: &oc,
            client: &client,
            actor: actor.clone(),
            project: "p",
            session_project: "p",
            data_dir: dir.path(),
            config_dir: dir.path(),
            attempt: 1,
            agent: "agent:h/local/coordinator",
            old_session: "ses_old",
            old_generation: &generation,
            environment: [("AGENT_FLEET_HUB".into(), "http://hub".into())]
                .into_iter()
                .collect(),
            profile_model: None,
            brief: "continue",
            timeout: Duration::from_millis(400),
        };
        let (rotation, fence) = tokio::join!(rotate_v2(request), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            tokio::time::timeout(Duration::from_millis(200), rotation_lock(dir.path())).await
        });
        assert!(rotation.is_err(), "no assistant turn is generated");
        assert!(
            matches!(fence, Ok(Ok(_))),
            "model wait must not hold the presence fence"
        );
        server.abort();
    }

    #[tokio::test]
    async fn inventory_fence_rejects_unproven_and_superseded_sessions() {
        let (fake, dir, oc, client, actor, generation, server) = rig(false).await;
        assert!(
            run(&oc, &client, &actor, dir.path(), &generation)
                .await
                .is_err()
        );
        let j: V2Journal =
            serde_json::from_slice(&std::fs::read(v2_journal_path(dir.path(), 1)).unwrap())
                .unwrap();
        let agent = "agent:h/local/coordinator";
        assert!(
            presence_allowed(dir.path(), &client, &oc, agent, "ses_old")
                .await
                .unwrap()
        );
        assert!(
            !presence_allowed(dir.path(), &client, &oc, agent, &j.replacement)
                .await
                .unwrap()
        );
        {
            let mut f = fake.lock().unwrap();
            f.answer = true;
            f.messages
                .get_mut(&j.replacement)
                .unwrap()
                .push(json!({"id":"msg_answer","type":"assistant"}));
        }
        // This inventory snapshot was captured before the generation changed.
        let stale = client.state().await.unwrap();
        assert_eq!(stale.agents[agent].pane.as_deref(), Some("ses_old"));
        let result = run(&oc, &client, &actor, dir.path(), &generation)
            .await
            .unwrap();
        assert_eq!(stale.agents[agent].pane.as_deref(), Some("ses_old"));
        assert!(
            !presence_allowed(dir.path(), &client, &oc, agent, "ses_old")
                .await
                .unwrap()
        );
        assert!(
            presence_allowed(dir.path(), &client, &oc, agent, &result.session)
                .await
                .unwrap()
        );
        server.abort();
    }

    #[tokio::test]
    async fn unproven_turn_leaves_the_old_session_untouched() {
        let (fake, dir, oc, client, actor, generation, server) = rig(false).await;
        assert!(
            run(&oc, &client, &actor, dir.path(), &generation)
                .await
                .is_err()
        );
        let f = fake.lock().unwrap();
        assert_eq!((f.starts, f.interrupts, f.archives), (1, 0, 0));
        assert_eq!(
            f.fleet.agents["agent:h/local/coordinator"].session,
            generation
        );
        drop(f);
        server.abort();
    }
}
