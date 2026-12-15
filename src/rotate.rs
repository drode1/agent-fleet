//! `coordinator rotate`: the root coordinator hands its role to a fresh session in the same pane
//! under the same name. The hub keys the role and the unread tells by that name, so both carry
//! over; what the old session knew travels in the handover file.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::event::{COORDINATOR, Level, MsgSent};
use crate::host::{herdr_call, running_agent};
use crate::state::State;
use crate::stuck::read_visible;

/// The handover the running coordinator writes before `coordinator rotate`, in the config dir.
pub const HANDOVER: &str = "coordinator-handover.md";
/// The rotated session's system prompt (the coordinator prompt and the handover), in the config
/// dir.
pub const PROMPT_FILE: &str = "coordinator-prompt.rotated.md";
/// The kind of the host's nudge to rotate. The session that rotates acks it: it is that
/// session's, and the next one, under the same name, must never be rung with it (#414).
pub const NUDGE_KIND: &str = "ROTATE";
/// The claude sessions that started a rotation: their leftover snapshot never nudges the next
/// session, unless the machine's rotation file is `Failed` for it and the session stays.
pub const NUDGED: &str = "claude-rotate-nudged.json";
/// A handover older than this is a previous rotation's, not this one's.
const FRESH: Duration = Duration::from_secs(30 * 60);

/// The coordinator rotation as one explicit state. The JSON file this is written to is the
/// authority for whether a nudge, start, retry or finish may happen; the handover content is
/// data of `Rotating`, not a second state carrier.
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
    Start {
        session: String,
        attempt: u32,
        agent: String,
        pid: u32,
        pid_started: Option<DateTime<Utc>>,
        started: DateTime<Utc>,
        handover: String,
        pane: String,
    },
    Step {
        attempt: u32,
        session: String,
        step: Step,
    },
    Finish {
        attempt: u32,
        session: String,
        new_session: Option<String>,
    },
    Fail {
        attempt: u32,
        session: String,
        reason: String,
        at_shell: bool,
        at: DateTime<Utc>,
    },
    /// The host saw a new incarnation of the coordinator. For `Rotating` that is the success
    /// proof even when the finish child died before writing `Done`; for `Nudged`/`Failed` it
    /// resets the attempt's hold on the new session.
    NewIncarnation { session: String },
    /// A reader proved the recorded finish pid+start gone. The proof itself is outside the
    /// pure table; this input records its outcome.
    ChildGone {
        attempt: u32,
        session: String,
        reason: String,
        at_shell: bool,
        at: DateTime<Utc>,
    },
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

/// Whether the swap may move from `step` to `next`. Each pair is a row of the table; no
/// backwards move and no skipped start is legal.
fn step_moves(step: &Step, next: &Step) -> bool {
    match (step, next) {
        (Step::WaitingRest, Step::ExitSent { .. }) => true,
        (
            Step::ExitSent {
                dialog_answered: false,
            },
            Step::ExitSent {
                dialog_answered: true,
            },
        ) => true,
        (Step::ExitSent { .. }, Step::Stalled { .. } | Step::OldGone) => true,
        (Step::Stalled { .. }, Step::OldGone) => true,
        (Step::OldGone, Step::Starting { tries: 1 }) => true,
        (Step::Starting { tries: was }, Step::Starting { tries }) => *tries == was + 1,
        _ => false,
    }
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
            Rotation::Idle { .. },
            RotationEvent::Start {
                attempt,
                session,
                agent,
                pid,
                pid_started,
                started,
                handover,
                pane,
            },
        ) if *attempt == from.last_attempt() + 1 => Ok(Rotation::Rotating {
            attempt: *attempt,
            session: session.clone(),
            agent: agent.clone(),
            pid: *pid,
            pid_started: *pid_started,
            started: *started,
            step: Step::WaitingRest,
            handover: handover.clone(),
            pane: pane.clone(),
        }),
        (
            Rotation::Nudged {
                session: current, ..
            }
            | Rotation::Failed {
                session: current, ..
            },
            RotationEvent::Start {
                session,
                attempt,
                agent,
                pid,
                pid_started,
                started,
                handover,
                pane,
            },
        ) if session == current && *attempt == from.last_attempt() + 1 => Ok(Rotation::Rotating {
            attempt: *attempt,
            session: session.clone(),
            agent: agent.clone(),
            pid: *pid,
            pid_started: *pid_started,
            started: *started,
            step: Step::WaitingRest,
            handover: handover.clone(),
            pane: pane.clone(),
        }),
        (
            Rotation::Done {
                attempt: done_attempt,
                session: rotated,
                ..
            },
            RotationEvent::Start {
                session,
                attempt,
                agent,
                pid,
                pid_started,
                started,
                handover,
                pane,
            },
        ) if session != rotated && *attempt == done_attempt + 1 => Ok(Rotation::Rotating {
            attempt: *attempt,
            session: session.clone(),
            agent: agent.clone(),
            pid: *pid,
            pid_started: *pid_started,
            started: *started,
            step: Step::WaitingRest,
            handover: handover.clone(),
            pane: pane.clone(),
        }),
        (
            Rotation::Rotating {
                attempt,
                session,
                step,
                ..
            },
            RotationEvent::Step {
                attempt: got_attempt,
                session: got_session,
                step: next,
            },
        ) if got_attempt == attempt && got_session == session && step_moves(step, next) => {
            let mut out = from.clone();
            if let Rotation::Rotating { step, .. } = &mut out {
                *step = *next;
            }
            Ok(out)
        }
        (
            Rotation::Rotating {
                attempt,
                session,
                step,
                ..
            },
            RotationEvent::Finish {
                attempt: got_attempt,
                session: got_session,
                new_session,
            },
        ) if got_attempt == attempt
            && got_session == session
            && matches!(step, Step::OldGone | Step::Starting { .. }) =>
        {
            Ok(Rotation::Done {
                attempt: *attempt,
                session: session.clone(),
                new_session: new_session.clone(),
            })
        }
        (
            Rotation::Rotating {
                attempt, session, ..
            },
            RotationEvent::Fail {
                attempt: got_attempt,
                session: got_session,
                reason,
                at_shell,
                at,
            },
        ) if got_attempt == attempt && got_session == session => Ok(Rotation::Failed {
            attempt: *attempt,
            session: session.clone(),
            reason: reason.clone(),
            at_shell: *at_shell,
            at: *at,
        }),
        (
            Rotation::Rotating {
                attempt,
                session: old_session,
                step,
                ..
            },
            RotationEvent::NewIncarnation { session },
        ) if session != old_session && matches!(step, Step::OldGone | Step::Starting { .. }) => {
            Ok(Rotation::Done {
                attempt: *attempt,
                session: old_session.clone(),
                new_session: Some(session.clone()),
            })
        }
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
        (
            Rotation::Rotating {
                attempt, session, ..
            },
            RotationEvent::ChildGone {
                attempt: got_attempt,
                session: got_session,
                reason,
                at_shell,
                at,
            },
        ) if got_attempt == attempt && got_session == session => Ok(Rotation::Failed {
            attempt: *attempt,
            session: session.clone(),
            reason: reason.clone(),
            at_shell: *at_shell,
            at: *at,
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
async fn rotation_lock(cfg_dir: &Path) -> Result<crate::client::Held> {
    use rustix::fs::{FlockOperation, flock};

    let path = rotation_lock_path(cfg_dir);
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

/// Record a successful finish, filling the step chain first when a best-effort step write was
/// lost. The steps are facts the swap already proved (`/exit` was sent before the old session
/// could go, and the old session went before the new one started); writing their chain here is
/// replay of the same attempt, never a skip of the table. An already recorded `Done` of this
/// attempt is the same success seen twice.
pub async fn finish_rotation(cfg_dir: &Path, attempt: u32, session: &str) -> Result<Rotation> {
    let _held = rotation_lock(cfg_dir).await?;
    let mut state = read_rotation_now(cfg_dir)?;
    if matches!(
        &state,
        Rotation::Done {
            attempt: have,
            session: have_session,
            ..
        } if *have == attempt && have_session == session
    ) {
        return Ok(state);
    }
    if let Rotation::Rotating {
        attempt: have,
        session: have_session,
        step,
        ..
    } = &state
        && *have == attempt
        && have_session == session
    {
        let mut missing = Vec::new();
        match step {
            Step::WaitingRest => {
                missing.push(Step::ExitSent {
                    dialog_answered: false,
                });
                missing.push(Step::OldGone);
            }
            Step::ExitSent { .. } | Step::Stalled { .. } => missing.push(Step::OldGone),
            Step::OldGone | Step::Starting { .. } => {}
        }
        for step in missing {
            state = next_rotation(
                &state,
                &RotationEvent::Step {
                    attempt,
                    session: session.to_string(),
                    step,
                },
            )
            .map_err(anyhow::Error::new)?;
        }
    }
    state = next_rotation(
        &state,
        &RotationEvent::Finish {
            attempt,
            session: session.to_string(),
            new_session: None,
        },
    )
    .map_err(anyhow::Error::new)?;
    write_rotation_now(cfg_dir, &state)?;
    Ok(state)
}

/// Record `OldGone` before the replacement may start, replaying any earlier fact the swap
/// already proved but a best-effort write lost. An already recorded `OldGone` or `Starting` is
/// the same fact seen twice; anything else is a refusal, because another writer owns the attempt.
pub async fn record_old_gone(cfg_dir: &Path, attempt: u32, session: &str) -> Result<()> {
    let _held = rotation_lock(cfg_dir).await?;
    let mut state = read_rotation_now(cfg_dir)?;
    if let Rotation::Rotating {
        attempt: have,
        session: have_session,
        step,
        ..
    } = &state
        && *have == attempt
        && have_session == session
    {
        if matches!(step, Step::OldGone | Step::Starting { .. }) {
            return Ok(());
        }
        let mut missing = Vec::new();
        if matches!(step, Step::WaitingRest) {
            missing.push(Step::ExitSent {
                dialog_answered: false,
            });
        }
        missing.push(Step::OldGone);
        for step in missing {
            state = next_rotation(
                &state,
                &RotationEvent::Step {
                    attempt,
                    session: session.to_string(),
                    step,
                },
            )
            .map_err(anyhow::Error::new)?;
        }
        write_rotation_now(cfg_dir, &state)?;
        return Ok(());
    }
    let event = RotationEvent::Step {
        attempt,
        session: session.to_string(),
        step: Step::OldGone,
    };
    match next_rotation(&state, &event) {
        Err(e) => Err(anyhow::Error::new(e)),
        Ok(_) => bail!("the rotation state changed while the old session was recorded gone"),
    }
}

/// Put a rotating attempt's handover back when failure recovery needs it. Never overwrite a
/// handover the coordinator rewrote meanwhile.
pub(crate) fn restore_handover(cfg_dir: &Path, handover: &str) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let path = handover_path(cfg_dir);
    match std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(mut f) => f.write_all(handover.as_bytes()).or_else(|e| {
            // A half handover would pass the freshness check: leave none instead.
            let _ = std::fs::remove_file(&path);
            Err(e).with_context(|| format!("write {}", path.display()))
        }),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e).with_context(|| format!("restore {}", path.display())),
    }
}

/// `event` through the table under the rotation lock, restoring the rotating attempt's
/// handover only when the transition is accepted — a refused move leaves no trace, so a
/// rotation another writer completed first never gets its stale handover back (#508).
async fn fail_under_lock(
    cfg_dir: &Path,
    event: &RotationEvent,
) -> Result<std::result::Result<Rotation, RotationRefused>> {
    let _held = rotation_lock(cfg_dir).await?;
    let from = read_rotation_now(cfg_dir)?;
    let handover = match &from {
        Rotation::Rotating { handover, .. } => Some(handover.clone()),
        _ => None,
    };
    let to = match next_rotation(&from, event) {
        Ok(to) => to,
        Err(e) => return Ok(Err(e)),
    };
    write_rotation_now(cfg_dir, &to)?;
    // The failure is recorded: an error past this point must not stop its report.
    if let Some(handover) = handover
        && let Err(e) = restore_handover(cfg_dir, &handover)
    {
        eprintln!("agent-fleet: rotate: the failed attempt's handover was not restored: {e:#}");
    }
    Ok(Ok(to))
}

/// Fail the current rotating attempt through the table, restoring its handover when it is not
/// already back. Callers report the failure only after this write, so a report never creates a
/// failure the file does not know.
pub async fn fail_rotation(
    cfg_dir: &Path,
    attempt: u32,
    session: &str,
    reason: String,
    at_shell: bool,
) -> Result<()> {
    let event = RotationEvent::Fail {
        attempt,
        session: session.to_string(),
        reason,
        at_shell,
        at: Utc::now(),
    };
    match fail_under_lock(cfg_dir, &event).await? {
        Ok(_) => Ok(()),
        Err(e) => Err(anyhow::Error::new(e)),
    }
}

/// When the process `pid` started, pinned closely enough that a reused pid does not inherit a
/// rotation. Linux reads `/proc`; macOS asks `proc_pidinfo`.
#[cfg(target_os = "macos")]
pub fn process_started(pid: u32) -> Option<DateTime<Utc>> {
    unsafe {
        let mut info: libc::proc_bsdinfo = std::mem::zeroed();
        let want = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        let got = libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            0,
            &mut info as *mut _ as *mut libc::c_void,
            want,
        );
        if got != want {
            return None;
        }
        DateTime::from_timestamp(
            info.pbi_start_tvsec as i64,
            (info.pbi_start_tvusec as u32).saturating_mul(1_000),
        )
    }
}

#[cfg(target_os = "linux")]
pub fn process_started(pid: u32) -> Option<DateTime<Utc>> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    let fields: Vec<&str> = stat[close + 2..].split_whitespace().collect();
    // After the closing parenthesis field 3 is index 0, so field 22 (`starttime`) is 19.
    let ticks: u64 = fields.get(19)?.parse().ok()?;
    let boot = std::fs::read_to_string("/proc/stat").ok()?;
    let btime: u64 = boot
        .lines()
        .find_map(|l| l.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()?;
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if hz <= 0 {
        return None;
    }
    let hz = hz as u64;
    DateTime::from_timestamp(
        (btime + ticks / hz) as i64,
        ((ticks % hz) * 1_000_000_000 / hz) as u32,
    )
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn process_started(_pid: u32) -> Option<DateTime<Utc>> {
    None
}

/// Whether the recorded finish child is the process that still owns `pid`. An exact start-time
/// match proves it; a mismatch disproves it. When the pid's current start cannot be read, the
/// caller's bounded rotation lifetime is the only safe proof.
fn holder_alive(pid: u32, started: Option<DateTime<Utc>>) -> Option<bool> {
    // SAFETY: signal 0 only probes the process. Only ESRCH proves it gone: EPERM says a
    // process is there but does not say whether it is the finish child, so the start-time pin
    // (or the bounded unknown-start rule) must decide.
    if unsafe { libc::kill(pid as i32, 0) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Some(false);
        }
    }
    match started {
        Some(want) => process_started(pid).map(|got| got.timestamp() == want.timestamp()),
        None => None,
    }
}

/// A rotation's waits are bounded (the rest probes, `WAITS.exit`, `WAITS.gone` and the start
/// retries) inside this margin. Past it a live pid whose start time is unknown can no longer be
/// the finish child this file owns; treating it as alive would wedge rotation forever.
const UNKNOWN_PID_START_CAP: chrono::Duration = chrono::Duration::hours(27);

/// Whether the recorded finish child is still trusted as this rotation's owner. `pid_started`
/// pins reuse exactly when the current start can be read; when it cannot — or no start was
/// pinned — only the rotation's own bounded lifetime trusts the pid. Otherwise an unreadable
/// start time would wedge rotation behind a pid that can never be disproved.
pub fn rotation_holder_alive(
    pid: u32,
    pid_started: Option<DateTime<Utc>>,
    started: DateTime<Utc>,
) -> bool {
    match holder_alive(pid, pid_started) {
        Some(alive) => alive,
        None => Utc::now() - started < UNKNOWN_PID_START_CAP,
    }
}

/// The dead rotation a reader moved to `Failed`. Its facts travel with the transition so the
/// reader that owns the recovery can report the same attempt it wrote.
#[derive(Debug, Clone, PartialEq)]
pub struct RecoveredRotation {
    pub agent: String,
    pub attempt: u32,
    pub session: String,
    pub reason: String,
    pub at_shell: bool,
    pub pane: String,
}

/// Whether `session` is the fresh coordinator incarnation that completes `rotation`. Once the
/// swap passed `OldGone`, a different current session of the coordinator is the success proof;
/// a dead finish pid must never be read before this proof.
pub fn is_replacement_incarnation(rotation: &Rotation, session: &str) -> bool {
    matches!(
        rotation,
        Rotation::Rotating {
            session: old,
            step,
            ..
        } if old != session && matches!(step, Step::OldGone | Step::Starting { .. })
    )
}

/// If the recorded finish child is gone, move `Rotating` to `Failed` through the table and put
/// its handover back. `at_shell` says what the caller already proved about the pane.
pub async fn recover_dead_rotation(
    cfg_dir: &Path,
    at_shell: bool,
) -> Result<Option<RecoveredRotation>> {
    let now = Utc::now();
    let rotation = read_rotation(cfg_dir).await?;
    let Rotation::Rotating {
        attempt,
        session,
        agent,
        pid,
        pid_started,
        started,
        pane,
        ..
    } = &rotation
    else {
        return Ok(None);
    };
    if rotation_holder_alive(*pid, *pid_started, *started) {
        return Ok(None);
    }
    let reason = format!("the finish process {pid} is gone before the rotation completed");
    let event = RotationEvent::ChildGone {
        attempt: *attempt,
        session: session.clone(),
        reason: reason.clone(),
        at_shell,
        at: now,
    };
    match fail_under_lock(cfg_dir, &event).await? {
        Ok(_) => Ok(Some(RecoveredRotation {
            agent: agent.clone(),
            attempt: *attempt,
            session: session.clone(),
            reason,
            at_shell,
            pane: pane.clone(),
        })),
        Err(_) => Ok(None),
    }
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

/// The swap exits a Claude session and starts another. Never replace a different program.
pub fn refuse_unless_coordinator(s: &State, me: &str) -> Result<()> {
    match s.coordinator() {
        Some(holder) if holder != me => bail!("{holder} holds the coordinator role, not {me}"),
        Some(_) if s.agents[me].kind.as_deref() != Some("claude") => {
            bail!("coordinator rotate requires a Claude coordinator")
        }
        Some(_) => Ok(()),
        None => bail!(
            "nobody holds the coordinator role: no agent that is up declared root-coordinator"
        ),
    }
}

/// The herdr name the new session starts under: the old one's, so its id, role and tells carry
/// over. An unnamed session's id ends in its pane id, which is no herdr name.
pub fn name_of<'a>(me: &'a str, pane: &str) -> Result<&'a str> {
    match me.rsplit('/').next() {
        Some(name) if name != pane && !name.contains(':') => Ok(name),
        _ => bail!(
            "{me} has no herdr name to rotate under: run `agent-fleet adopt {pane} coordinator` first"
        ),
    }
}

/// The new session's system prompt: the coordinator prompt, then the old session's handover.
pub fn rotated_prompt(prompt: &str, handover: &str) -> String {
    format!("{prompt}\n\n## Handover from the previous coordinator session\n\n{handover}")
}

/// The new session's first message.
pub const ROTATED_OPENING: &str = "You are a fresh session of the root coordinator, rotated in by `agent-fleet coordinator rotate`. Read the handover at the end of your system prompt, run `agent-fleet role me root-coordinator` and `agent-fleet read`, then start your next tick.";

/// The handover moved aside while a rotation runs. It is backup data only: whether a second
/// `rotate` is refused is `coordinator-rotation.json`'s `Rotating` state and its pinned pid.
pub fn rotating_path(cfg_dir: &Path) -> PathBuf {
    cfg_dir.join(format!("{HANDOVER}.rotating"))
}

/// Mark a finished rotation's handover consumed. Missing means the finish child already did it;
/// anything still there is renamed whole, never edited.
pub fn mark_handover_used(cfg_dir: &Path) {
    let backup = rotating_path(cfg_dir);
    if !backup.exists() {
        return;
    }
    let used = backup.with_extension("used");
    if let Err(e) = std::fs::rename(&backup, &used) {
        eprintln!(
            "agent-fleet: rotate: move {} to {}: {e}",
            backup.display(),
            used.display()
        );
    }
}

/// How long each step of the swap may take.
pub struct Waits {
    /// For the old session to leave the pane after `/exit`. Long: a doorbell's turn can still
    /// run first, and once `/exit` is queued, giving up would let it empty the pane later.
    pub exit: Duration,
    /// Past `exit`, how long the swap still waits for a session with no exit dialog up to leave:
    /// one that leaves later empties the pane, and the new session must start then.
    pub gone: Duration,
    /// Between tries of the start.
    pub retry: Duration,
    /// For herdr to see the new session in a pane a try found busy with it.
    pub seen: Duration,
    /// For the pane's shell to be back in its foreground once herdr saw the old session leave:
    /// the old claude still runs its exit hooks there, and herdr starts no agent until it is
    /// gone (#458).
    pub shell: Duration,
}

pub const WAITS: Waits = Waits {
    exit: Duration::from_secs(60 * 60),
    gone: Duration::from_secs(24 * 60 * 60),
    retry: Duration::from_secs(5),
    seen: Duration::from_secs(120),
    shell: Duration::from_secs(5 * 60),
};

/// How long a host waits after the rotation file last moved past the old session's exit for
/// an unproven pane to prove itself the fresh incarnation. The finish child allows
/// `WAITS.seen`; the wider grace covers the fleet observation and the fresh session's first
/// role claim.
pub const INCARNATION_GRACE: Duration = Duration::from_secs(10 * 60);
const START_TRIES: usize = 3;
const REST_TRIES: usize = 5;

/// The detached second half, once `rotate` has returned: wait until the old session in `pane`
/// ends its turn, ask it to `/exit`, wait for the pane's shell, run `start` there. The `backup`
/// (the handover moved aside) becomes `.used` on success and the handover again on failure, so
/// a retry finds it. A session still in the pane when the exit wait runs out is reported on
/// `late` while the swap waits on.
#[cfg(test)]
pub async fn finish(
    sock: &Path,
    pane: &str,
    name: &str,
    start: &[String],
    backup: &Path,
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
) -> Result<()> {
    finish_watched(
        sock,
        pane,
        name,
        start,
        backup,
        w,
        FinishWatch { late, steps: None },
    )
    .await
}

/// What the swap reports while it runs: stalls for the fleet, steps for the rotation file.
#[derive(Clone, Copy, Default)]
pub struct FinishWatch<'a> {
    pub late: Option<&'a tokio::sync::mpsc::UnboundedSender<String>>,
    pub steps: Option<&'a tokio::sync::mpsc::UnboundedSender<StepWrite>>,
}

/// One step fact for the rotation file. `OldGone` carries an acknowledgement: the swap may not
/// start the replacement until that fact is durable, or recovery cannot tell the replacement
/// from the old session still holding the pane.
pub type StepWrite = (
    Step,
    Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
);

/// `finish`, plus the swap's step moves for the rotation state file. The ordinary moves are
/// best effort; `OldGone` is acknowledged before the replacement may start.
pub async fn finish_watched(
    sock: &Path,
    pane: &str,
    name: &str,
    start: &[String],
    backup: &Path,
    w: &Waits,
    watch: FinishWatch<'_>,
) -> Result<()> {
    let done = swap(sock, pane, name, start, w, watch.late, watch.steps).await;
    match &done {
        Ok(()) if backup.exists() => {
            let back = backup.with_extension("used");
            if let Err(e) = std::fs::rename(backup, &back) {
                eprintln!(
                    "agent-fleet: rotate: move {} to {}: {e}",
                    backup.display(),
                    back.display()
                );
            }
        }
        Ok(()) => {}
        Err(_) => {
            // Restore without clobbering: the old session can rewrite its handover during the
            // swap's long waits, and that fresher text is the one a retry must use.
            match std::fs::read_to_string(backup) {
                Ok(text) => {
                    let dir = backup.parent().unwrap_or_else(|| Path::new("."));
                    match restore_handover(dir, &text) {
                        Ok(()) => {
                            if let Err(e) = std::fs::remove_file(backup) {
                                eprintln!(
                                    "agent-fleet: rotate: remove the restored handover backup {}: {e}",
                                    backup.display()
                                );
                            }
                        }
                        Err(e) => {
                            eprintln!("agent-fleet: rotate: restore the handover: {e:#}")
                        }
                    }
                }
                Err(e) => eprintln!(
                    "agent-fleet: rotate: read the handover backup {}: {e}",
                    backup.display()
                ),
            }
        }
    }
    done
}

fn tell_step(tx: Option<&tokio::sync::mpsc::UnboundedSender<StepWrite>>, step: Step) {
    if let Some(tx) = tx {
        let _ = tx.send((step, None));
    }
}

/// Record a fact the irreversible part of the swap depends on, waiting for the writer's answer.
/// Without a writer (the unit-test-only `finish` path) there is no rotation file to protect.
async fn tell_step_proved(
    tx: Option<&tokio::sync::mpsc::UnboundedSender<StepWrite>>,
    step: Step,
) -> Result<()> {
    let Some(tx) = tx else { return Ok(()) };
    let (done, wait) = tokio::sync::oneshot::channel();
    if tx.send((step, Some(done))).is_err() {
        bail!("record that the old session is gone: the rotation step writer is gone");
    }
    wait.await
        .context("record that the old session is gone: the rotation step writer is gone")?
        .map_err(|e| anyhow::Error::msg(format!("record that the old session is gone: {e}")))
}

/// Wait for the old session to leave `pane` after `/exit`, answering claude's "Background work
/// is running" dialog once with option 1 (exit and stop tasks): the new session sets up its own
/// schedule from its brief and handover. Past `w.exit` with no dialog up, the stall is said once
/// on `late` and the wait goes on for `w.gone`: the session may still leave (13 Dec).
async fn leave(
    sock: &Path,
    pane: &str,
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
    steps: Option<&tokio::sync::mpsc::UnboundedSender<StepWrite>>,
) -> Result<()> {
    let begun = tokio::time::Instant::now();
    let (deadline, cap) = (begun + w.exit, begun + w.exit + w.gone);
    let mut told = false;
    let mut answered = false;
    // The first failed screen read is logged; herdr is asked again every turn of the loop.
    let mut unread = false;
    // herdr's last failed answer: logged only when it changes, and named if the wait runs out.
    let mut failed: Option<String> = None;
    loop {
        // A pane back at its shell is `agent_not_found`, or (named) described with no agent in
        // it; any other hiccup is retried, and only a pane known to be empty ends the wait.
        match herdr_call(sock, "agent.get", json!({ "target": pane })).await {
            Ok(got) if got.get("agent").is_none() => {
                bail!("herdr described {pane} without its agent: {got}")
            }
            Ok(got) if running_agent(&got).is_none() => return Ok(()),
            Ok(_) => failed = None,
            Err(e) if format!("{e:#}").contains("agent_not_found") => return Ok(()),
            Err(e) => {
                let e = format!("{e:#}");
                if failed.as_ref() != Some(&e) {
                    eprintln!("agent-fleet: rotate: read {pane}: {e}");
                }
                failed = Some(e);
            }
        }
        if !answered {
            match screen(sock, pane).await {
                Ok(t) if exit_dialog(&t) && exit_chosen(&t) => {
                    match keys(sock, pane, &["enter"]).await {
                        Ok(_) => {
                            answered = true;
                            tell_step(
                                steps,
                                Step::ExitSent {
                                    dialog_answered: true,
                                },
                            );
                        }
                        Err(e) => eprintln!(
                            "agent-fleet: rotate: answer the exit dialog in {pane}: {e:#}"
                        ),
                    }
                }
                Ok(_) => {}
                Err(e) if !unread => {
                    unread = true;
                    eprintln!("agent-fleet: rotate: read {pane}'s screen: {e:#}");
                }
                Err(_) => {}
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            let why = failed
                .as_ref()
                .map(|e| format!("; herdr's last answer: {e}"));
            let why = why.unwrap_or_default();
            // A dialog it could not answer goes back to the old session, which keeps the role.
            let dialog = matches!(screen(sock, pane).await, Ok(t) if exit_dialog(&t));
            if dialog || now >= cap {
                bail!(
                    "the old session in {pane} did not leave after /exit; no new session started{why}"
                );
            }
            if !told {
                told = true;
                tell_step(steps, Step::Stalled { since: Utc::now() });
                if let Some(tx) = late {
                    let _ = tx.send(format!(
                        "the old session in {pane} did not leave within {} min of /exit{why}; the new session starts once it does (waiting up to {} h)",
                        w.exit.as_secs() / 60,
                        w.gone.as_secs() / 3600
                    ));
                }
            }
        }
        // Past the exit wait the session may take hours: look every retry, not ten times a second.
        let pause = match told {
            true => w.retry,
            false => Duration::from_millis(100),
        };
        tokio::time::sleep(pause).await;
    }
}

/// A rotation that failed after the old session left: `pane` is at its shell with no
/// coordinator, and nobody holds the role to read a tell about it.
#[derive(Debug)]
pub struct AtShell(pub String);

impl std::fmt::Display for AtShell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AtShell {}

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

async fn swap(
    sock: &Path,
    pane: &str,
    name: &str,
    start: &[String],
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
    steps: Option<&tokio::sync::mpsc::UnboundedSender<StepWrite>>,
) -> Result<()> {
    // A doorbell can start a turn between the wait and `/exit`: rest again until the session is
    // seen at rest, so `/exit` is not queued behind a long turn.
    let mut resting = false;
    for _ in 0..REST_TRIES {
        herdr_call(
            sock,
            "agent.wait",
            json!({ "target": pane, "until": ["idle", "done"], "timeout_ms": 600_000 }),
        )
        .await
        .context("the old session never ended its turn; it is still the coordinator")?;
        let got = herdr_call(sock, "agent.get", json!({ "target": pane })).await?;
        let status = got["agent"]["agent_status"].as_str().unwrap_or_default();
        if matches!(status, "idle" | "done") {
            resting = true;
            break;
        }
    }
    if !resting {
        bail!("the old session in {pane} never stayed at rest; it is still the coordinator");
    }
    herdr_call(
        sock,
        "agent.prompt",
        json!({ "target": pane, "text": "/exit" }),
    )
    .await
    .context("ask the old session to /exit; it is still the coordinator")?;
    tell_step(
        steps,
        Step::ExitSent {
            dialog_answered: false,
        },
    );
    if let Err(e) = leave(sock, pane, w, late, steps).await {
        // Leave the pane usable: a dialog still up would hold every later prompt.
        let (tail, esc) = match screen(sock, pane).await {
            Ok(t) => {
                let esc = match exit_dialog(&t) {
                    false => String::new(),
                    true => match keys(sock, pane, &["esc"]).await {
                        Ok(_) => "; its exit dialog got esc".into(),
                        Err(k) => format!("; its exit dialog is still up, esc failed: {k:#}"),
                    },
                };
                let lines: Vec<_> = t.trim_end().lines().collect();
                (lines[lines.len().saturating_sub(12)..].join("\n"), esc)
            }
            Err(r) => (format!("(unreadable: {r:#})"), String::new()),
        };
        bail!("{e:#}{esc}; the pane's screen ended:\n{tail}");
    }
    if let Err(e) = tell_step_proved(steps, Step::OldGone).await {
        return Err(AtShell(format!(
            "{e:#}; the old session is already gone from {pane}; inspect the pane and the rotation state before starting its replacement"
        ))
        .into());
    }
    // From here the old session is gone: every failure says so and how to start the new one.
    // herdr can answer `timeout` while the session is still starting, and a retry then
    // `agent_pane_busy` (#411): after each failed try, an agent in the pane is the start that
    // worked.
    let mut last = String::new();
    let mut probe = Ok(false);
    // Only before the first try: after a try herdr timed out on, the new session holds the
    // foreground, and the busy path below names it.
    shell_back(sock, pane, w.shell).await;
    for try_n in 1..=START_TRIES {
        tell_step(
            steps,
            Step::Starting {
                tries: try_n as u32,
            },
        );
        match tokio::process::Command::new(&start[0])
            .args(&start[1..])
            .output()
            .await
        {
            Ok(out) if out.status.success() => return named(sock, pane, name).await,
            Ok(out) => {
                // herdr's CLI may answer its error on stdout.
                let said = match String::from_utf8_lossy(&out.stderr).trim() {
                    "" => String::from_utf8_lossy(&out.stdout).trim().to_string(),
                    e => e.to_string(),
                };
                last = format!("{}: {said}", out.status)
            }
            Err(e) => last = format!("run {}: {e}", start[0]),
        }
        tokio::time::sleep(w.retry).await;
        // A busy pane is no shell to start in: another try only answers busy again, so wait for
        // herdr to see what runs there.
        let busy = last.contains("agent_pane_busy");
        let deadline = tokio::time::Instant::now() + if busy { w.seen } else { Duration::ZERO };
        loop {
            probe = holds_agent(sock, pane).await;
            if let Ok(true) = probe {
                eprintln!(
                    "agent-fleet: rotate: the start answered {last}, but {pane} holds the new session"
                );
                return named(sock, pane, name).await;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(w.retry).await;
        }
        if busy {
            bail!(AtShell(format!(
                "{} answered {last}, and herdr sees no agent in {pane} after {}s{}; do not start another session there: look at the pane, and if the coordinator runs in it, name it with: herdr agent rename {pane} {name}",
                start[0],
                w.seen.as_secs(),
                unread(&probe),
            )));
        }
    }
    let cmd: Vec<_> = start.iter().map(|a| sh_quote(a)).collect();
    let state = match &probe {
        Ok(_) => format!("{pane} is at its shell with no coordinator"),
        Err(_) => format!("{pane}'s state is unknown{}", unread(&probe)),
    };
    Err(AtShell(format!(
        "{} failed {START_TRIES} times ({last}); {state}; start it with: {} && herdr agent rename {pane} {name}",
        start[0],
        cmd.join(" ")
    ))
    .into())
}

/// Wait up to `wait` for `pane`'s shell to be its foreground process group, as herdr requires
/// of a pane it starts an agent in. Past the wait, or when herdr cannot say, the start is tried
/// anyway and reports what herdr answers.
async fn shell_back(sock: &Path, pane: &str, wait: Duration) {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match herdr_call(sock, "pane.process_info", json!({ "pane_id": pane })).await {
            Ok(got) => {
                let info = &got["process_info"];
                if info["shell_pid"].as_u64().is_some()
                    && info["shell_pid"] == info["foreground_process_group_id"]
                {
                    return;
                }
            }
            Err(e) => {
                eprintln!("agent-fleet: rotate: read {pane}'s processes: {e:#}");
                return;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!(
                "agent-fleet: rotate: {pane}'s shell is not back in its foreground after {}s; starting anyway",
                wait.as_secs()
            );
            return;
        }
        tokio::time::sleep((wait / 10).min(Duration::from_millis(500))).await;
    }
}

/// Whether herdr describes an agent in `pane`; a pane at its shell is `agent_not_found` or, when
/// named, described with no agent in it.
pub(crate) async fn holds_agent(sock: &Path, pane: &str) -> Result<bool> {
    match herdr_call(sock, "agent.get", json!({ "target": pane })).await {
        Ok(got) if got.get("agent").is_none() => {
            bail!("herdr described {pane} without its agent: {got}")
        }
        Ok(got) => Ok(running_agent(&got).is_some()),
        Err(e) if format!("{e:#}").contains("agent_not_found") => Ok(false),
        Err(e) => Err(e),
    }
}

/// Whether the pane is proved empty enough to call the failure at-shell. An unread pane is not:
/// the safe assumption is that the old coordinator may still be there.
pub async fn pane_at_shell(sock: &Path, pane: &str) -> bool {
    matches!(holds_agent(sock, pane).await, Ok(false))
}

/// The last failed read of the pane, for the error that reports its state.
fn unread(probe: &Result<bool>) -> String {
    match probe {
        Err(e) => format!(" (herdr could not read it: {e:#})"),
        Ok(_) => String::new(),
    }
}

/// herdr starts the agent unnamed in a pane at its shell (#402): name it, or its tells are
/// signed by the pane id.
async fn named(sock: &Path, pane: &str, name: &str) -> Result<()> {
    let named = json!({ "target": pane, "name": name });
    if let Err(e) = herdr_call(sock, "agent.rename", named).await {
        eprintln!(
            "agent-fleet: rotate: name {pane} {name}: {e:#}; run: herdr agent rename {pane} {name}"
        );
    }
    Ok(())
}

/// `a` as one shell word.
pub(crate) fn sh_quote(a: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-./:@%+,".contains(c);
    if !a.is_empty() && a.chars().all(plain) {
        return a.to_string();
    }
    format!("'{}'", a.replace('\'', r"'\''"))
}

/// Whether `screen` shows claude's "Background work is running" dialog, which `/exit` raises
/// while a scheduled task or a background job lives. Its own lines, not the words in prose, and
/// at the bottom of the screen: a copy quoted above the prompt (a tell, this issue) is not it.
/// The footer's case changes between claude versions.
fn exit_dialog(screen: &str) -> bool {
    let bottom = screen
        .lines()
        .rev()
        .filter(|l| !l.trim().is_empty())
        .take(3);
    if !bottom.into_iter().any(|l| {
        l.trim()
            .eq_ignore_ascii_case("Enter to confirm · Esc to cancel")
    }) {
        return false;
    }
    let line = |want: &str| {
        screen
            .lines()
            .any(|l| l.trim().trim_start_matches('❯').trim() == want)
    };
    line("Background work is running") && line("1. Exit and stop tasks")
}

/// Whether the dialog's cursor is on option 1, so `enter` exits and stops the tasks rather than
/// staying or moving them to the background.
fn exit_chosen(screen: &str) -> bool {
    screen.lines().any(|l| {
        l.trim()
            .strip_prefix('❯')
            .is_some_and(|r| r.trim() == "1. Exit and stop tasks")
    })
}

async fn screen(sock: &Path, pane: &str) -> Result<String> {
    let got = read_visible(sock, pane).await?;
    match got["read"]["text"].as_str() {
        Some(t) => Ok(t.to_string()),
        None => bail!("no read.text in herdr's reply {got}"),
    }
}

async fn keys(sock: &Path, pane: &str, ks: &[&str]) -> Result<serde_json::Value> {
    herdr_call(
        sock,
        "agent.send_keys",
        json!({ "target": pane, "keys": ks }),
    )
    .await
}

// ---------- the context-driven rotation trigger ----------

/// One claude session's context size, dropped by `hook statusline` for the host to read.
/// Keyed by agent id: a rotation keeps the name, so the fresh session's smaller snapshot
/// replaces the old one in place.
pub struct ContextSnapshot {
    pub session: String,
    pub tokens: u64,
    pub read_at: DateTime<Utc>,
}

/// A snapshot older than this is a dead hook's or a closed pane's, not a context size.
const SNAPSHOT_FRESH: chrono::Duration = chrono::Duration::minutes(10);

/// Agent ids hold `:` and `/`; the snapshot file name may not.
fn safe_name(agent: &str) -> String {
    agent
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn context_file(data_dir: &Path, agent: &str) -> PathBuf {
    data_dir
        .join("claude-context")
        .join(format!("{}.json", safe_name(agent)))
}

/// The context window's live size in a statusline input: the last request's input
/// (`current_usage`: uncached, cache-written and cache-read input tokens). `used_percentage` is
/// not a share of `context_window_size` (18 with a 1M window at 70k tokens, Claude Code 2.1.346,
/// #458), and `total_input_tokens` is the session's cumulative input; neither is read. Before
/// the first response `current_usage` is null, which is "no data", as is a zero.
pub fn context_tokens(input: &Value) -> Option<u64> {
    let u = input["context_window"]["current_usage"].as_object()?;
    let tokens: u64 = [
        "input_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
    ]
    .iter()
    .filter_map(|k| u.get(*k).and_then(Value::as_u64))
    .sum();
    (tokens > 0).then_some(tokens)
}

/// Drop the hooked session's context snapshot for the host, whole or not at all. Best effort:
/// a statusline never fails over the fleet.
pub fn store_context(data_dir: &Path, agent: &str, input: &Value) {
    let (Some(session), Some(tokens)) = (input["session_id"].as_str(), context_tokens(input))
    else {
        return;
    };
    let file = context_file(data_dir, agent);
    let Some(dir) = file.parent() else { return };
    if std::fs::create_dir_all(dir).is_err() {
        return;
    }
    let body =
        json!({ "read_at": Utc::now(), "session": session, "context_tokens": tokens }).to_string();
    let tmp = file.with_extension("tmp");
    if std::fs::write(&tmp, body).is_ok() {
        let _ = std::fs::rename(&tmp, file);
    }
}

/// The rotating session is done: its snapshot, which outlives it until the fresh session's
/// first statusline, must never nudge that fresh session (#414).
pub fn retire_session(data_dir: &Path, agent: &str) {
    if let Some(snap) = read_context(data_dir, agent) {
        crate::signal::remember(&data_dir.join(NUDGED), &snap.session);
    }
}

/// The session's latest snapshot, if the hook ever wrote one.
pub fn read_context(data_dir: &Path, agent: &str) -> Option<ContextSnapshot> {
    let text = std::fs::read_to_string(context_file(data_dir, agent)).ok()?;
    let v: Value = serde_json::from_str(&text).ok()?;
    Some(ContextSnapshot {
        session: v["session"].as_str()?.to_string(),
        tokens: v["context_tokens"].as_u64()?,
        read_at: serde_json::from_value(v["read_at"].clone()).ok()?,
    })
}

/// A rotation the host should nudge: which coordinator, and why.
pub struct Due {
    pub agent: String,
    pub why: String,
}

/// #458: a nudge the coordinator did not act on is repeated after this long, or sooner after a
/// later compaction.
pub const RENUDGE: chrono::Duration = chrono::Duration::hours(6);

/// The root coordinator on `host` that should rotate now, if any. Only a claude coordinator
/// rotates; the role holder on another host is that host's business. It is due when its fresh
/// context snapshot reached `threshold` (a session that already rotated never counts), or when
/// it was compacted automatically `stuck::COMPACTIONS` times this incarnation and its turn is
/// over (#458). The rotation file's `Nudged` or `Failed` entry for this incarnation holds it
/// back until a later compaction or `RENUDGE`.
pub fn due(
    state: &State,
    host: &str,
    data_dir: &Path,
    rotation: &Rotation,
    threshold: Option<u64>,
    now: DateTime<Utc>,
) -> Option<Due> {
    let coord = state.coordinator()?;
    let a = state.agents.get(coord)?;
    if a.host != host || a.kind.as_deref() != Some("claude") {
        return None;
    }
    let current_session = state.session_of(coord)?;
    let compacted = state.compactions.get(coord);
    if matches!(rotation, Rotation::Rotating { .. }) {
        return None;
    }
    if let Rotation::Nudged { session, at, .. } | Rotation::Failed { session, at, .. } = rotation
        && session == &current_session
        && now - *at < RENUDGE
        && compacted.is_none_or(|c| c.last <= *at)
    {
        return None;
    }
    if let Rotation::Done { session, .. } = rotation
        && session == &current_session
    {
        return None;
    }
    let by_tokens = threshold.and_then(|threshold| {
        let snap = read_context(data_dir, coord)?;
        let fresh = now - snap.read_at <= SNAPSHOT_FRESH;
        // A session that started a rotation is retired, unless that rotation failed: then it
        // is still the coordinator, and asked again.
        let failed = matches!(
            rotation,
            Rotation::Failed { session, .. } if session == &current_session
        );
        let retired = crate::signal::reported(&data_dir.join(NUDGED), &snap.session) && !failed;
        (fresh && !retired && snap.tokens >= threshold).then(|| {
            format!(
                "your context is at {} tokens, past the fleet.toml threshold of {threshold}",
                snap.tokens
            )
        })
    });
    let at_rest = matches!(
        a.state,
        crate::event::AgentState::Idle | crate::event::AgentState::Done
    );
    let by_compactions = compacted
        .filter(|c| c.count >= crate::stuck::COMPACTIONS && at_rest)
        .map(|c| format!("your context was compacted {} times this session", c.count));
    Some(Due {
        agent: coord.to_string(),
        why: by_tokens.or(by_compactions)?,
    })
}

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
    use crate::host::tests::AT_SHELL;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    fn rt(sec: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + sec, 0).unwrap()
    }

    fn idle_rotation() -> Rotation {
        Rotation::Idle { last_attempt: 0 }
    }

    fn start_rotation(attempt: u32, session: &str) -> RotationEvent {
        RotationEvent::Start {
            session: session.into(),
            attempt,
            agent: "agent:h/s/coordinator".into(),
            pid: 4242,
            pid_started: Some(rt(10)),
            started: rt(10),
            handover: "open asks: none".into(),
            pane: "w:1".into(),
        }
    }

    /// The coordinator rotation is one value with one transition table: nudge, start, swap
    /// steps, success. Data belongs to the state that uses it.
    #[test]
    fn rotation_transition_table_walks_the_happy_path() {
        let idle = Rotation::Idle { last_attempt: 0 };
        let nudged = next_rotation(
            &idle,
            &RotationEvent::Nudge {
                session: "up-1".into(),
                at: rt(1),
                why: "context".into(),
            },
        )
        .unwrap();
        assert!(matches!(nudged, Rotation::Nudged { .. }));
        let rotating = next_rotation(&nudged, &start_rotation(1, "up-1")).unwrap();
        let Rotation::Rotating {
            step,
            attempt,
            handover,
            ..
        } = &rotating
        else {
            panic!("not rotating: {rotating:?}");
        };
        assert_eq!(
            (*step, *attempt, handover.as_str()),
            (Step::WaitingRest, 1, "open asks: none")
        );
        let sent = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .unwrap();
        let gone = next_rotation(
            &sent,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::OldGone,
            },
        )
        .unwrap();
        let starting = next_rotation(
            &gone,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::Starting { tries: 1 },
            },
        )
        .unwrap();
        let done = next_rotation(
            &starting,
            &RotationEvent::Finish {
                attempt: 1,
                session: "up-1".into(),
                new_session: Some("up-2".into()),
            },
        )
        .unwrap();
        assert!(matches!(done, Rotation::Done { attempt: 1, .. }));
    }

    /// A second start, a reused attempt, another session's step and a late failure are all
    /// refused even though each pair of names looks plausible without the attempt/session.
    #[test]
    fn rotation_transition_table_refuses_unlisted_and_late_moves() {
        let idle = Rotation::Idle { last_attempt: 0 };
        let nudged = next_rotation(
            &idle,
            &RotationEvent::Nudge {
                session: "up-1".into(),
                at: rt(1),
                why: "context".into(),
            },
        )
        .unwrap();
        assert!(
            next_rotation(
                &nudged,
                &RotationEvent::Nudge {
                    session: "up-0".into(),
                    at: rt(2),
                    why: "late nudge".into(),
                },
            )
            .is_err(),
            "another session's nudge"
        );
        assert!(
            next_rotation(&nudged, &start_rotation(1, "up-0")).is_err(),
            "another session's start"
        );
        let rotating = next_rotation(&nudged, &start_rotation(1, "up-1")).unwrap();
        assert!(next_rotation(&rotating, &start_rotation(2, "up-1")).is_err());
        assert!(
            next_rotation(
                &rotating,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-0".into(),
                    step: Step::OldGone,
                },
            )
            .is_err()
        );
        assert!(
            next_rotation(
                &rotating,
                &RotationEvent::Step {
                    attempt: 0,
                    session: "up-1".into(),
                    step: Step::OldGone,
                },
            )
            .is_err()
        );
        let sent = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .unwrap();
        let gone = next_rotation(
            &sent,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::OldGone,
            },
        )
        .unwrap();
        let done = next_rotation(
            &gone,
            &RotationEvent::Finish {
                attempt: 1,
                session: "up-1".into(),
                new_session: Some("up-2".into()),
            },
        )
        .unwrap();
        assert!(
            next_rotation(
                &done,
                &RotationEvent::Fail {
                    attempt: 1,
                    session: "up-1".into(),
                    reason: "late stall".into(),
                    at_shell: false,
                    at: rt(20),
                },
            )
            .is_err()
        );
        assert!(
            next_rotation(
                &done,
                &RotationEvent::Nudge {
                    session: "up-1".into(),
                    at: rt(21),
                    why: "late nudge of the rotated session".into(),
                },
            )
            .is_err(),
            "a session whose rotation is done is never nudged again"
        );
        assert!(
            next_rotation(
                &done,
                &RotationEvent::Nudge {
                    session: "up-2".into(),
                    at: rt(22),
                    why: "the fresh session's own context".into(),
                },
            )
            .is_ok(),
            "the fresh session may be nudged for a later rotation"
        );
    }

    /// `Fail`, `ChildGone` and `Finish` are the compare-and-swap of a reader that read the file
    /// earlier: one naming an older attempt or another session leaves the current one alone.
    #[test]
    fn stale_terminal_moves_of_another_attempt_or_session_are_refused() {
        let mut rotating = next_rotation(
            &Rotation::Failed {
                attempt: 1,
                session: "up-1".into(),
                reason: "stall".into(),
                at_shell: false,
                at: rt(5),
            },
            &start_rotation(2, "up-1"),
        )
        .unwrap();
        for step in [
            Step::ExitSent {
                dialog_answered: false,
            },
            Step::OldGone,
        ] {
            rotating = next_rotation(
                &rotating,
                &RotationEvent::Step {
                    attempt: 2,
                    session: "up-1".into(),
                    step,
                },
            )
            .unwrap();
        }
        for (attempt, session) in [(1, "up-1"), (2, "up-0")] {
            let moves = [
                RotationEvent::Fail {
                    attempt,
                    session: session.into(),
                    reason: "late".into(),
                    at_shell: false,
                    at: rt(20),
                },
                RotationEvent::ChildGone {
                    attempt,
                    session: session.into(),
                    reason: "late".into(),
                    at_shell: true,
                    at: rt(20),
                },
                RotationEvent::Finish {
                    attempt,
                    session: session.into(),
                    new_session: Some("up-2".into()),
                },
            ];
            for m in moves {
                assert!(
                    next_rotation(&rotating, &m).is_err(),
                    "{m:?} must not move {rotating:?}"
                );
            }
        }
        assert!(
            matches!(
                next_rotation(
                    &rotating,
                    &RotationEvent::Finish {
                        attempt: 2,
                        session: "up-1".into(),
                        new_session: None,
                    },
                ),
                Ok(Rotation::Done { attempt: 2, .. })
            ),
            "the current attempt still finishes"
        );
    }

    /// A finish before the old session is out is not a rotation: `Finish` while the swap
    /// still waits on the rest or the exit is refused, or two sessions could hold the pane
    /// while the file already says Done.
    #[test]
    fn an_early_finish_is_refused() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let finish = RotationEvent::Finish {
            attempt: 1,
            session: "up-1".into(),
            new_session: None,
        };
        assert!(
            next_rotation(&rotating, &finish).is_err(),
            "finish while the swap waits on the rest"
        );
        let sent = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .unwrap();
        assert!(
            next_rotation(&sent, &finish).is_err(),
            "finish while the old session is still in the pane"
        );
    }

    /// Done is not terminal: the next generation's rotation of the fresh session is a new
    /// attempt, and the step sub-table refuses a skipped or jumped move.
    #[test]
    fn a_done_rotation_accepts_the_next_generation_and_steps_do_not_skip() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let gone = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: true,
                },
            },
        )
        .and_then(|s| {
            next_rotation(
                &s,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-1".into(),
                    step: Step::OldGone,
                },
            )
        })
        .unwrap();
        let done = next_rotation(
            &gone,
            &RotationEvent::Finish {
                attempt: 1,
                session: "up-1".into(),
                new_session: Some("up-2".into()),
            },
        )
        .unwrap();
        let again = next_rotation(&done, &start_rotation(2, "up-2"));
        assert!(
            matches!(again, Ok(Rotation::Rotating { attempt: 2, .. })),
            "the fresh session's own rotation starts: {again:?}"
        );
        assert!(
            next_rotation(&done, &start_rotation(2, "up-1")).is_err(),
            "never again the session that was rotated away"
        );
        assert!(
            next_rotation(
                &rotating,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-1".into(),
                    step: Step::OldGone,
                },
            )
            .is_err(),
            "WaitingRest to OldGone skips the exit"
        );
        let starting = next_rotation(
            &gone,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::Starting { tries: 1 },
            },
        )
        .unwrap();
        assert!(
            next_rotation(
                &starting,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-1".into(),
                    step: Step::Starting { tries: 3 },
                },
            )
            .is_err(),
            "start tries count up one at a time"
        );
    }

    /// A failure is not terminal for the coordinator: the retry is a new attempt, never a
    /// reuse of the failed one, and a fresh incarnation by hand resets the failure.
    #[test]
    fn rotation_retry_uses_a_new_attempt_and_a_new_incarnation_resets() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let failed = next_rotation(
            &rotating,
            &RotationEvent::Fail {
                attempt: 1,
                session: "up-1".into(),
                reason: "old session stayed".into(),
                at_shell: false,
                at: rt(12),
            },
        )
        .unwrap();
        assert!(next_rotation(&failed, &start_rotation(1, "up-1")).is_err());
        assert!(
            next_rotation(&failed, &start_rotation(2, "up-0")).is_err(),
            "another session's retry"
        );
        assert!(
            next_rotation(
                &failed,
                &RotationEvent::NewIncarnation {
                    session: "up-1".into(),
                },
            )
            .is_err(),
            "the same session is not a new incarnation"
        );
        assert!(next_rotation(&failed, &start_rotation(2, "up-1")).is_ok());
        let reset = next_rotation(
            &failed,
            &RotationEvent::NewIncarnation {
                session: "up-2".into(),
            },
        )
        .unwrap();
        assert_eq!(reset, Rotation::Idle { last_attempt: 1 });
    }

    /// If the finish child dies after the new session is already up, the host's observation of
    /// that incarnation completes the rotation instead of trusting the dead child forever.
    #[test]
    fn a_new_incarnation_completes_a_rotation_whose_child_died() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let gone = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .and_then(|s| {
            next_rotation(
                &s,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-1".into(),
                    step: Step::OldGone,
                },
            )
        })
        .unwrap();
        let done = next_rotation(
            &gone,
            &RotationEvent::NewIncarnation {
                session: "up-2".into(),
            },
        )
        .unwrap();
        assert!(matches!(
            done,
            Rotation::Done {
                attempt: 1,
                new_session: Some(ref s),
                ..
            } if s == "up-2"
        ));
    }

    /// A host restart can re-up the same claude session before the swap has proved it gone:
    /// that new `agent.up` envelope is a heartbeat, not the rotated incarnation, and must not
    /// complete the rotation while the finish child still waits or the exit is in flight.
    #[test]
    fn a_re_up_before_the_old_session_is_gone_does_not_complete_the_rotation() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        for step in [
            Step::WaitingRest,
            Step::ExitSent {
                dialog_answered: false,
            },
            Step::Stalled { since: rt(20) },
        ] {
            let mut at_step = rotating.clone();
            if let Rotation::Rotating { step: place, .. } = &mut at_step {
                *place = step;
            }
            assert!(
                next_rotation(
                    &at_step,
                    &RotationEvent::NewIncarnation {
                        session: "up-1-reup".into(),
                    },
                )
                .is_err(),
                "{step:?} is before the old session is gone"
            );
        }
        let gone = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .and_then(|s| {
            next_rotation(
                &s,
                &RotationEvent::Step {
                    attempt: 1,
                    session: "up-1".into(),
                    step: Step::OldGone,
                },
            )
        })
        .unwrap();
        assert!(
            next_rotation(
                &gone,
                &RotationEvent::NewIncarnation {
                    session: "up-2".into(),
                },
            )
            .is_ok(),
            "once the old session is gone, a new incarnation is the success proof"
        );
    }

    /// A step write is best effort while the irreversible swap runs. When one is lost, the
    /// finish write replays the proved chain instead of leaving a successful rotation looking
    /// like a dead child.
    #[tokio::test]
    async fn a_finish_replays_step_writes_the_swap_already_proved() {
        let d = tempfile::tempdir().unwrap();
        let started = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(rotation_path(d.path()))
            .unwrap();
        use std::io::Write;
        file.write_all(serde_json::to_string_pretty(&started).unwrap().as_bytes())
            .unwrap();
        drop(file);
        let done = finish_rotation(d.path(), 1, "up-1").await.unwrap();
        assert!(matches!(done, Rotation::Done { attempt: 1, .. }));
        assert_eq!(read_rotation(d.path()).await.unwrap(), done);
    }

    /// The start of the replacement is the irreversible step. The file must know the old
    /// session is gone before that start runs; otherwise a dead finish child leaves the host
    /// unable to tell an old session still in the pane from its replacement starting there.
    #[tokio::test]
    async fn the_replacement_never_starts_before_old_gone_is_recorded() {
        let (d, _fake, sock, start) = rig(Pane::default(), 0).await;
        update_rotation(d.path(), &start_rotation(1, "up-1"))
            .await
            .unwrap();
        let backup = rotating_path(d.path());
        let (step_tx, step_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(step_rx);
        let err = finish_watched(
            &sock,
            "w:1",
            "coordinator",
            &start,
            &backup,
            &FAST,
            FinishWatch {
                late: None,
                steps: Some(&step_tx),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(starts(d.path()), 0, "no replacement without the proof");
        assert!(err.downcast_ref::<AtShell>().is_some(), "{err:#}");
        assert!(
            format!("{err:#}").contains("old session is gone"),
            "the refusal names the missing proof: {err:#}"
        );
    }

    /// A rotation can wait hours while the old session is still up, and that session can rewrite
    /// its handover meanwhile. Failure restores the attempt's backup only when no fresher
    /// handover took its place.
    #[tokio::test]
    async fn a_failed_rotation_preserves_a_fresh_handover() {
        let (d, _fake, sock, _start) = rig(Pane::default(), 0).await;
        let backup = rotating_path(d.path());
        let started = d.path().join("started");
        let handover = handover_path(d.path());
        let start = vec![
            "sh".into(),
            "-c".into(),
            format!(
                "echo fresh >> '{}'; echo up >> '{}'; exit 1",
                handover.display(),
                started.display()
            ),
        ];
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<AtShell>().is_some(), "{err:#}");
        assert_eq!(
            std::fs::read_to_string(&handover).unwrap(),
            "fresh\nfresh\nfresh\n",
            "the fresher handover is never overwritten by the attempt's stale backup"
        );
    }

    /// A pid whose start time could not be pinned is trusted only inside the rotation's own
    /// bounded lifetime: a child that outlives every wait can no longer prove rotation is in
    /// flight.
    #[test]
    fn an_unpinned_holder_pid_is_not_trusted_past_the_rotation_cap() {
        let pid = std::process::id();
        assert!(rotation_holder_alive(pid, None, Utc::now()));
        assert!(!rotation_holder_alive(
            pid,
            None,
            Utc::now() - chrono::Duration::hours(28)
        ));
    }

    /// A finish child often cannot know the fleet session id of the new incarnation when it
    /// finishes: the host's later observation fills that fact on `Done` rather than resetting
    /// the success away.
    #[test]
    fn a_done_rotation_without_a_session_is_completed_by_the_new_incarnation() {
        let rotating = next_rotation(
            &Rotation::Idle { last_attempt: 0 },
            &start_rotation(1, "up-1"),
        )
        .unwrap();
        let sent = next_rotation(
            &rotating,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::ExitSent {
                    dialog_answered: false,
                },
            },
        )
        .unwrap();
        let gone = next_rotation(
            &sent,
            &RotationEvent::Step {
                attempt: 1,
                session: "up-1".into(),
                step: Step::OldGone,
            },
        )
        .unwrap();
        let done = next_rotation(
            &gone,
            &RotationEvent::Finish {
                attempt: 1,
                session: "up-1".into(),
                new_session: None,
            },
        )
        .unwrap();
        let done = next_rotation(
            &done,
            &RotationEvent::NewIncarnation {
                session: "up-2".into(),
            },
        )
        .unwrap();
        assert!(matches!(
            done,
            Rotation::Done {
                new_session: Some(ref s),
                ..
            } if s == "up-2"
        ));
    }

    /// The JSON file is the authority every writer goes through: a refused move changes nothing
    /// on disk, and the state reads back whole after each listed move.
    #[tokio::test]
    async fn the_rotation_file_accepts_only_table_moves() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(
            read_rotation(d.path()).await.unwrap(),
            Rotation::Idle { last_attempt: 0 }
        );
        update_rotation(
            d.path(),
            &RotationEvent::Nudge {
                session: "up-1".into(),
                at: rt(1),
                why: "context".into(),
            },
        )
        .await
        .unwrap();
        update_rotation(d.path(), &start_rotation(1, "up-1"))
            .await
            .unwrap();
        let before = std::fs::read_to_string(rotation_path(d.path())).unwrap();
        assert!(
            update_rotation(d.path(), &start_rotation(1, "up-1"))
                .await
                .is_err()
        );
        assert_eq!(
            std::fs::read_to_string(rotation_path(d.path())).unwrap(),
            before
        );
        assert!(matches!(
            read_rotation(d.path()).await.unwrap(),
            Rotation::Rotating { attempt: 1, .. }
        ));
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
    #[tokio::test]
    async fn a_dead_finish_child_is_failed_and_its_handover_restored() {
        let d = tempfile::tempdir().unwrap();
        // The fixture's 2023 start time cannot match a live process with that pid today, so
        // the pinned identity is dead even if the small pid was reused.
        update_rotation(d.path(), &start_rotation(1, "up-1"))
            .await
            .unwrap();
        assert!(!handover_path(d.path()).exists());
        assert_eq!(
            recover_dead_rotation(d.path(), false)
                .await
                .unwrap()
                .map(|r| r.agent),
            Some("agent:h/s/coordinator".to_string())
        );
        assert_eq!(
            std::fs::read_to_string(handover_path(d.path())).unwrap(),
            "open asks: none"
        );
        assert!(matches!(
            read_rotation(d.path()).await.unwrap(),
            Rotation::Failed { attempt: 1, .. }
        ));
        assert_eq!(recover_dead_rotation(d.path(), false).await.unwrap(), None);
    }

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
    fn rotate_never_replaces_an_omp_or_unidentified_coordinator_with_claude() {
        for kind in [Some("omp"), None] {
            let s = coordinator_state("h", kind);
            let err = refuse_unless_coordinator(&s, "agent:h/s/coordinator").unwrap_err();
            assert!(err.to_string().contains("Claude"), "{err}");
        }
    }

    #[test]
    fn the_new_session_takes_the_old_ones_name_and_an_unnamed_pane_is_refused() {
        assert_eq!(
            name_of("agent:h/s/coordinator", "w1:p1").unwrap(),
            "coordinator"
        );
        let err = name_of("agent:h/s/w1:p1", "w1:p1").unwrap_err().to_string();
        assert!(err.contains("adopt w1:p1 coordinator"), "{err}");
    }

    #[test]
    fn the_rotated_prompt_is_the_coordinator_prompt_then_the_handover() {
        let p = rotated_prompt("RULES", "asks: none\n");
        assert!(p.starts_with("RULES"));
        let (rules, rest) = (p.find("RULES").unwrap(), p.find("asks: none").unwrap());
        assert!(rules < rest);
        assert!(p.contains("Handover"), "{p}");
    }

    /// A herdr stand-in for one pane: the old session rests at once and leaves the pane
    /// `leave_after` reads after it gets `/exit` (never when `stubborn`).
    #[derive(Default)]
    struct Pane {
        calls: Mutex<Vec<String>>,
        prompts: Mutex<Vec<String>>,
        exited: Mutex<bool>,
        stubborn: bool,
        leave_after: Mutex<usize>,
        /// Reads after `/exit` that fail before herdr answers again.
        errors: Mutex<usize>,
        /// Answers `agent.get` without the agent.
        bad_shape: bool,
        /// Once left, herdr 0.9.5 describes the named pane with no inner `agent` key rather
        /// than answering `agent_not_found` (#402).
        named: bool,
        /// Reads that find the session working again: a doorbell started a turn.
        busy: Mutex<usize>,
        /// `/exit` puts up claude's "Background work is running" dialog; the session stays
        /// until it is answered.
        dialog: bool,
        /// `enter` does not clear the dialog.
        deaf: bool,
        /// The dialog's cursor is on "3. Stay".
        on_stay: bool,
        /// Whether the dialog is answered.
        answered: Mutex<bool>,
        /// `agent.send_keys`, in order.
        keys: Mutex<Vec<String>>,
        /// `agent.rename`, as (target, name).
        renames: Mutex<Vec<(String, String)>>,
        /// The start command's marker file: once it exists the new session is in the pane.
        started: Mutex<Option<PathBuf>>,
        /// Reads after the start that still find the pane at its shell: herdr has not seen
        /// the new session yet.
        unseen: Mutex<usize>,
        /// Every read after the start fails.
        blind: bool,
        /// `pane.process_info` reads that still find a command in the pane's foreground (the old
        /// claude winding down) before its shell is back (#458).
        winding_down: Mutex<usize>,
        /// Created once the pane's foreground is its shell: the start script refuses before.
        shell_back: Mutex<Option<PathBuf>>,
    }

    impl Pane {
        /// `agent.get`: after `/exit`, an error while `errors` lasts; `agent_not_found` once the
        /// old session has left, as herdr answers for a pane at its shell.
        fn get(&self) -> serde_json::Value {
            let up = self
                .started
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|f| f.exists());
            if up && self.blind {
                return json!({ "error": { "code": "busy", "message": "try again" } });
            }
            let mut unseen = self.unseen.lock().unwrap();
            if up && *unseen == 0 {
                return json!({ "agent": { "agent": "claude", "agent_status": "working", "pane_id": "w:1" } });
            }
            if up {
                *unseen -= 1;
            }
            drop(unseen);
            let exited = *self.exited.lock().unwrap();
            let mut errors = self.errors.lock().unwrap();
            if exited && *errors > 0 {
                *errors -= 1;
                return json!({ "error": { "code": "busy", "message": "try again" } });
            }
            let mut left = self.leave_after.lock().unwrap();
            let gone = exited && !self.stubborn && !self.dialog_up() && *left == 0;
            if exited {
                *left = left.saturating_sub(1);
            }
            if gone && self.named {
                return serde_json::from_str(AT_SHELL).unwrap();
            }
            if gone {
                return json!({ "error": { "code": "agent_not_found", "message": "agent target w:1 not found" } });
            }
            let mut busy = self.busy.lock().unwrap();
            let status = if *busy > 0 && !exited {
                "working"
            } else {
                "idle"
            };
            *busy = busy.saturating_sub(1);
            json!({ "agent": { "agent": "claude", "agent_status": status, "pane_id": "w:1" } })
        }

        fn dialog_up(&self) -> bool {
            self.dialog && *self.exited.lock().unwrap() && !*self.answered.lock().unwrap()
        }

        /// `agent.read`: the dialog verbatim while it is up.
        fn read(&self) -> serde_json::Value {
            let text = match self.dialog_up() {
                false => "❯ \n".to_string(),
                true if self.on_stay => EXIT_DIALOG
                    .replace("❯ 1.", "  1.")
                    .replace("  3. Stay", "❯ 3. Stay"),
                true => EXIT_DIALOG.to_string(),
            };
            json!({ "read": { "text": text } })
        }
    }

    #[tokio::test]
    async fn a_named_pane_back_at_its_shell_has_left_and_the_new_session_starts() {
        let named = Pane {
            named: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(named, 0).await;
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        assert_eq!(starts(d.path()), 1);
    }

    #[tokio::test]
    async fn the_started_pane_keeps_the_coordinators_name_so_its_tells_are_signed_by_it() {
        let (d, fake, sock, start) = rig(Pane::default(), 0).await;
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        assert_eq!(
            *fake.renames.lock().unwrap(),
            [("w:1".to_string(), "coordinator".to_string())]
        );
    }

    #[tokio::test]
    async fn a_failed_start_after_the_old_session_left_is_at_shell_one_that_never_left_is_not() {
        let (d, _fake, sock, start) = rig(Pane::default(), 3).await;
        let backup = rotating_path(d.path());
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<AtShell>().is_some(), "{err:#}");
        let stubborn = Pane {
            stubborn: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(stubborn, 0).await;
        let backup = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &waits, None)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<AtShell>().is_none(), "{err:#}");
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

    /// What claude showed live for `/exit` with a scheduled task (#398).
    const EXIT_DIALOG: &str = "\
  Background work is running
  The following will stop when you exit:
  scheduled task · 7,27,47 * * * * · <the coordinator's idle tick>
  ❯ 1. Exit and stop tasks
    2. Move to background and exit
    3. Stay
  Enter to confirm · Esc to cancel
";

    async fn serve(fake: Arc<Pane>, listener: UnixListener) {
        loop {
            let (s, _) = listener.accept().await.unwrap();
            let fake = fake.clone();
            tokio::spawn(async move {
                let (rd, mut wr) = s.into_split();
                let Ok(Some(line)) = BufReader::new(rd).lines().next_line().await else {
                    return;
                };
                let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                let method = req["method"].as_str().unwrap().to_string();
                fake.calls.lock().unwrap().push(method.clone());
                let result = match method.as_str() {
                    "agent.wait" => json!({ "agent": { "agent_status": "idle" } }),
                    "agent.prompt" => {
                        let text = req["params"]["text"].as_str().unwrap().to_string();
                        *fake.exited.lock().unwrap() = text == "/exit";
                        fake.prompts.lock().unwrap().push(text);
                        json!({ "agent": { "agent_status": "working" } })
                    }
                    "pane.process_info" => {
                        // The new session, once started, holds the foreground.
                        let up = fake
                            .started
                            .lock()
                            .unwrap()
                            .as_ref()
                            .is_some_and(|f| f.exists());
                        let mut left = fake.winding_down.lock().unwrap();
                        let fg = if up {
                            9
                        } else if *left > 0 {
                            *left -= 1;
                            7
                        } else {
                            if let Some(f) = fake.shell_back.lock().unwrap().as_ref() {
                                std::fs::write(f, "").unwrap();
                            }
                            1
                        };
                        json!({ "process_info": { "shell_pid": 1, "foreground_process_group_id": fg, "pane_id": "w:1" } })
                    }
                    "agent.get" if fake.bad_shape => json!({ "pane": "w:1" }),
                    "agent.get" => fake.get(),
                    "agent.read" => fake.read(),
                    "agent.send_keys" => {
                        for k in req["params"]["keys"].as_array().unwrap() {
                            let k = k.as_str().unwrap().to_string();
                            if k == "enter" && !fake.deaf {
                                *fake.answered.lock().unwrap() = true;
                            }
                            if k == "esc" {
                                *fake.answered.lock().unwrap() = true;
                            }
                            fake.keys.lock().unwrap().push(k);
                        }
                        json!({})
                    }
                    "agent.rename" => {
                        let p = &req["params"];
                        let pair = (p["target"].as_str().unwrap(), p["name"].as_str().unwrap());
                        let pair = (pair.0.to_string(), pair.1.to_string());
                        fake.renames.lock().unwrap().push(pair);
                        json!({})
                    }
                    m => panic!("unexpected herdr call {m}"),
                };
                let reply = match result.get("error") {
                    Some(e) => json!({ "id": "fleet", "error": e }),
                    None => json!({ "id": "fleet", "result": result }),
                };
                wr.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            });
        }
    }

    const FAST: Waits = Waits {
        exit: Duration::from_millis(1500),
        gone: Duration::from_millis(1500),
        retry: Duration::from_millis(10),
        seen: Duration::from_millis(300),
        shell: Duration::from_secs(1),
    };

    /// A fake pane, a taken handover, and a start command that appends a line to `started` and
    /// exits `code`.
    async fn rig(fake: Pane, code: i32) -> (tempfile::TempDir, Arc<Pane>, PathBuf, Vec<String>) {
        let d = tempfile::tempdir().unwrap();
        let sock = d.path().join("herdr.sock");
        let fake = Arc::new(fake);
        tokio::spawn(serve(fake.clone(), UnixListener::bind(&sock).unwrap()));
        std::fs::write(handover_path(d.path()), "asks: none").unwrap();
        std::fs::rename(handover_path(d.path()), rotating_path(d.path())).unwrap();
        let started = d.path().join("started");
        let start = vec![
            "sh".into(),
            "-c".into(),
            format!("echo up >> '{}'; exit {code}", started.display()),
        ];
        (d, fake, sock, start)
    }

    /// herdr's CLI replies (stdout, exit 1) to `herdr agent start` for a session that does
    /// start: the first try times out waiting for its startup, a retry finds the pane busy.
    async fn rig_slow_start(fake: Pane) -> (tempfile::TempDir, Arc<Pane>, PathBuf, Vec<String>) {
        let (d, fake, sock, _) = rig(fake, 1).await;
        let started = d.path().join("started");
        *fake.started.lock().unwrap() = Some(started.clone());
        let f = started.display();
        let busy = r#"{"error":{"code":"agent_pane_busy","message":"agent target pane w:1 is not an available shell"},"id":"cli:agent:start"}"#;
        let timeout = r#"{"error":{"code":"timeout","message":"timed out waiting for agent startup"},"id":"cli:agent:start"}"#;
        let script = format!(
            "if [ -s '{f}' ]; then echo '{busy}'; else echo '{timeout}'; fi; echo up >> '{f}'; exit 1"
        );
        (d, fake, sock, vec!["sh".into(), "-c".into(), script])
    }

    #[tokio::test]
    async fn a_start_herdr_timed_out_on_that_did_start_is_a_rotation_not_a_failure() {
        let (d, fake, sock, start) = rig_slow_start(Pane::default()).await;
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        assert_eq!(starts(d.path()), 1, "no second start over a live session");
        assert_eq!(
            *fake.renames.lock().unwrap(),
            [("w:1".to_string(), "coordinator".to_string())]
        );
        assert!(backup.with_extension("used").exists());
        assert!(!handover_path(d.path()).exists());
    }

    #[tokio::test]
    async fn a_retry_that_finds_the_pane_busy_with_the_new_session_is_a_rotation() {
        let slow = Pane {
            unseen: Mutex::new(1),
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig_slow_start(slow).await;
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        assert_eq!(
            starts(d.path()),
            2,
            "timeout, then agent_pane_busy, then seen"
        );
        assert_eq!(fake.renames.lock().unwrap().len(), 1);
        assert!(backup.with_extension("used").exists());
    }

    #[tokio::test]
    async fn a_busy_pane_herdr_never_shows_an_agent_in_gets_no_start_command() {
        let unseen = Pane {
            unseen: Mutex::new(usize::MAX),
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig_slow_start(unseen).await;
        let backup = rotating_path(d.path());
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<AtShell>().is_some(), "{err:#}");
        let err = format!("{err:#}");
        assert_eq!(starts(d.path()), 2, "no third try into a busy pane");
        assert!(err.contains("agent_pane_busy"), "{err}");
        assert!(err.contains("do not start another session"), "{err}");
        assert!(!err.contains("at its shell"), "{err}");
        assert!(!err.contains("start it with"), "{err}");
        assert!(handover_path(d.path()).exists());
    }

    #[tokio::test]
    async fn a_pane_herdr_cannot_read_after_the_start_is_reported_with_the_read_error() {
        let blind = Pane {
            blind: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig_slow_start(blind).await;
        let backup = rotating_path(d.path());
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("herdr could not read it"), "{err}");
        assert!(err.contains("try again"), "{err}");
    }

    fn starts(d: &Path) -> usize {
        std::fs::read_to_string(d.join("started"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    /// #458, the third 4 Dec failure: herdr reports the old session gone while the old claude
    /// still holds the pane's foreground (its exit hooks run), and refuses `agent start` there
    /// with `agent_pane_busy`. The start waits for the shell to be back in the foreground.
    #[tokio::test]
    async fn the_start_waits_for_the_shell_in_the_panes_foreground() {
        let (d, fake, sock, _) = rig(Pane::default(), 0).await;
        *fake.winding_down.lock().unwrap() = 5;
        let back = d.path().join("shell-back");
        *fake.shell_back.lock().unwrap() = Some(back.clone());
        let (f, b) = (d.path().join("started"), back.display());
        let busy = r#"{"error":{"code":"agent_pane_busy","message":"agent target pane w:1 is not an available shell"},"id":"cli:agent:start"}"#;
        let script = format!(
            "if [ -e '{b}' ]; then echo up >> '{}'; else echo '{busy}'; exit 1; fi",
            f.display()
        );
        let start = vec!["sh".into(), "-c".into(), script];
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        assert_eq!(starts(d.path()), 1, "started once, at the shell");
        assert_eq!(*fake.winding_down.lock().unwrap(), 0);
    }

    /// #458: a retry after a start herdr timed out on (#411) finds the new claude in the
    /// foreground: it must not wait for the shell again, or the new session runs unnamed.
    #[tokio::test]
    async fn only_the_first_start_waits_for_the_shell() {
        let unseen = Pane {
            unseen: Mutex::new(1),
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig_slow_start(unseen).await;
        let backup = rotating_path(d.path());
        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();
        let calls = fake.calls.lock().unwrap().clone();
        let waits = calls.iter().filter(|c| *c == "pane.process_info").count();
        assert_eq!(waits, 1, "{calls:?}");
    }

    #[tokio::test]
    async fn finish_waits_for_the_turn_exits_the_old_session_then_starts_the_new_one() {
        let (d, fake, sock, start) = rig(Pane::default(), 0).await;
        // It leaves late, after a turn the tell started; one read fails on the way.
        *fake.leave_after.lock().unwrap() = 3;
        *fake.errors.lock().unwrap() = 1;
        // A doorbell starts a turn right after the first rest.
        *fake.busy.lock().unwrap() = 1;
        let backup = rotating_path(d.path());

        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();

        let calls = fake.calls.lock().unwrap().clone();
        let rest = ["agent.wait", "agent.get"];
        assert_eq!(
            calls[..5],
            [rest[0], rest[1], rest[0], rest[1], "agent.prompt"],
            "{calls:?}"
        );
        assert_eq!(*fake.prompts.lock().unwrap(), ["/exit"]);
        assert_eq!(starts(d.path()), 1, "the new session was started once");
        assert!(!backup.exists() && !handover_path(d.path()).exists());
        assert!(
            d.path().join(format!("{HANDOVER}.used")).exists(),
            "set aside once used"
        );
    }

    #[tokio::test]
    async fn an_exit_wait_herdr_never_answers_names_herdrs_last_error_not_the_session() {
        // #401: herdr is down for the whole wait.
        let down = Pane {
            exited: Mutex::new(true),
            errors: Mutex::new(usize::MAX),
            ..Pane::default()
        };
        let (_d, _fake, sock, _) = rig(down, 0).await;
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };
        let err = format!(
            "{:#}",
            leave(&sock, "w:1", &waits, None, None).await.unwrap_err()
        );
        assert!(err.contains("herdr's last answer"), "{err}");
        assert!(err.contains("try again"), "{err}");
    }

    #[tokio::test]
    async fn finish_never_starts_a_second_session_beside_one_that_did_not_leave() {
        let stubborn = Pane {
            stubborn: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(stubborn, 0).await;
        let backup = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &waits, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("/exit"), "{err}");
        assert_eq!(starts(d.path()), 0);
        assert!(
            handover_path(d.path()).exists(),
            "the handover is back for a retry"
        );
        assert!(!backup.exists(), "and the backup is gone");
    }

    #[tokio::test]
    async fn an_old_session_that_leaves_late_is_reported_then_replaced() {
        // 13 Dec: the session stayed for hours past the exit wait, then left an empty pane.
        let late = Pane {
            leave_after: Mutex::new(40),
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(late, 0).await;
        let backup = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            gone: Duration::from_secs(30),
            ..FAST
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        finish(
            &sock,
            "w:1",
            "coordinator",
            &start,
            &backup,
            &waits,
            Some(&tx),
        )
        .await
        .unwrap();
        drop(tx);
        let said = rx
            .recv()
            .await
            .expect("the stall is reported while it lasts");
        assert!(said.contains("did not leave"), "{said}");
        assert!(rx.recv().await.is_none(), "once");
        assert_eq!(
            starts(d.path()),
            1,
            "the new session starts once the pane is free"
        );
        assert!(backup.with_extension("used").exists());
    }

    #[tokio::test]
    async fn the_background_work_dialog_is_answered_once_and_the_new_session_starts() {
        let dialog = Pane {
            dialog: true,
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig(dialog, 0).await;
        *fake.leave_after.lock().unwrap() = 2;
        let backup = rotating_path(d.path());

        finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap();

        assert_eq!(*fake.keys.lock().unwrap(), ["enter"], "option 1, once");
        assert_eq!(starts(d.path()), 1);
    }

    #[tokio::test]
    async fn a_dialog_that_never_clears_is_escaped_and_its_screen_reported() {
        let deaf = Pane {
            dialog: true,
            deaf: true,
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig(deaf, 0).await;
        let backup = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };

        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &waits, None)
            .await
            .unwrap_err();

        assert_eq!(
            *fake.keys.lock().unwrap(),
            ["enter", "esc"],
            "the pane is left usable"
        );
        let err = format!("{err:#}");
        assert!(
            err.contains("Exit and stop tasks"),
            "the screen tail: {err}"
        );
        assert_eq!(starts(d.path()), 0);
        assert!(handover_path(d.path()).exists());
    }

    #[tokio::test]
    async fn enter_is_not_sent_unless_the_cursor_is_on_exit_and_stop_tasks() {
        let stay = Pane {
            dialog: true,
            on_stay: true,
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig(stay, 0).await;
        let backup = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };

        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &waits, None)
            .await
            .unwrap_err();

        assert_eq!(*fake.keys.lock().unwrap(), ["esc"], "never enter on Stay");
        assert!(format!("{err:#}").contains("got esc"), "{err:#}");
        assert_eq!(starts(d.path()), 0);
    }

    #[test]
    fn a_quoted_command_reads_back_as_the_same_argv() {
        let argv = ["herdr", "a b", "it's", "`x` \"y\" $z", "", "plain-1.md"];
        let cmd: Vec<_> = argv.iter().map(|a| sh_quote(a)).collect();
        let out = std::process::Command::new("sh")
            .args(["-c", &format!("printf '%s\\n' {}", cmd.join(" "))])
            .output()
            .unwrap();
        let back = String::from_utf8(out.stdout).unwrap();
        assert_eq!(back.lines().collect::<Vec<_>>(), argv);
    }

    #[test]
    fn only_the_dialogs_own_lines_count() {
        assert!(exit_dialog(EXIT_DIALOG));
        assert!(!exit_dialog(
            "❯ why does Background work is running show Exit and stop tasks?"
        ));
        assert!(!exit_dialog("  Background work is running\n  ❯ 1. Stay\n"));
        let quoted =
            format!("⏺ agent-fleet read\n{EXIT_DIALOG}\n  done\n\n❯ \n  ? for shortcuts\n");
        assert!(
            !exit_dialog(&quoted),
            "a copy above the prompt is not the dialog"
        );
        assert!(
            exit_dialog(&format!("{EXIT_DIALOG}\n\n")),
            "trailing blank rows"
        );
        // Claude 2.1 of 13 Dec draws its footer in lower case: the swap missed it, the dialog
        // stayed up for hours and the old session then left an empty pane.
        let live = format!("{}\n{EXIT_DIALOG_LIVE}", "▔".repeat(40));
        assert!(exit_dialog(&live) && exit_chosen(&live));
    }

    /// The dialog as the 13 Dec rotation's screen showed it.
    const EXIT_DIALOG_LIVE: &str = "\
  Background work is running
  The following will stop when you exit:

  scheduled task · 7,27,47 * * * * · Coordinator tick: agent-fleet read, ps, doctor; r…
  scheduled task · runs once in 18m · Devin limit on kir reset at 17:01. Check `agent-f…

  ❯ 1. Exit and stop tasks
    2. Move to background and exit
    3. Stay

  enter to confirm · esc to cancel
";

    #[tokio::test]
    async fn a_reply_without_the_agent_is_not_an_empty_pane() {
        let bad = Pane {
            bad_shape: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(bad, 0).await;
        let backup = rotating_path(d.path());
        assert!(
            finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
                .await
                .is_err()
        );
        assert_eq!(starts(d.path()), 0);
    }

    #[tokio::test]
    async fn a_failing_start_is_retried_then_reported_with_its_error() {
        let (d, _fake, sock, start) = rig(Pane::default(), 3).await;
        let backup = rotating_path(d.path());
        let err = finish(&sock, "w:1", "coordinator", &start, &backup, &FAST, None)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(starts(d.path()), START_TRIES);
        assert!(err.contains("at its shell"), "{err}");
        assert!(
            err.contains("start it with: sh -c 'echo up >> "),
            "the exact command, quoted: {err}"
        );
        assert!(handover_path(d.path()).exists());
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
            agent: "agent:h/s/coordinator".into(),
            level: Some(Level::RootCoordinator),
            lead: None,
            domain: None,
        })));
        s
    }

    /// A statusline input whose last request read `pct` of 200k tokens, dropped as the agent's
    /// snapshot.
    fn snapshot(dir: &Path, agent: &str, session: &str, pct: f64) {
        store_context(
            dir,
            agent,
            &json!({
                "session_id": session,
                "context_window": { "current_usage": { "cache_read_input_tokens": (pct * 2000.0) as u64 } }
            }),
        );
    }

    /// #458: Claude Code 2.1.346's statusline input for an Opus session with a 1M window, one
    /// reply in. `used_percentage` (18) is not a share of `context_window_size`: 18% of 1M is
    /// 180k, but the live context is the last request's input, 70517 tokens. Reading the
    /// percentage nudged a coordinator at "300000 tokens" whose context held 123k.
    #[test]
    fn the_context_size_is_the_last_requests_input_not_the_percentage() {
        let input = json!({
            "session_id": "sess-1",
            "context_window": {
                "total_input_tokens": 70517,
                "total_output_tokens": 146,
                "context_window_size": 1_000_000,
                "current_usage": {
                    "input_tokens": 2,
                    "output_tokens": 146,
                    "cache_creation_input_tokens": 70515,
                    "cache_read_input_tokens": 0
                },
                "used_percentage": 18,
                "remaining_percentage": 82
            }
        });
        assert_eq!(context_tokens(&input), Some(70_517));
        // Before the first reply `current_usage` is null: no data, whatever the percentage.
        let first = json!({
            "context_window": { "current_usage": null, "used_percentage": 0, "context_window_size": 1_000_000 }
        });
        assert_eq!(context_tokens(&first), None);
    }

    #[test]
    fn a_statusline_snapshot_is_stored_keyed_by_agent_and_read_back() {
        let d = tempfile::tempdir().unwrap();
        snapshot(d.path(), "agent:h/s/coordinator", "sess-1", 75.5);
        let snap = read_context(d.path(), "agent:h/s/coordinator").unwrap();
        assert_eq!(snap.tokens, 151_000);
        assert_eq!(snap.session, "sess-1");
        // No first response yet (no usage) stores nothing.
        store_context(
            d.path(),
            "agent:h/s/lead",
            &json!({
                "session_id": "sess-2",
                "context_window": { "current_usage": null, "used_percentage": 40 }
            }),
        );
        assert!(read_context(d.path(), "agent:h/s/lead").is_none());
        // The cumulative input total is not the live context size and is never read.
        store_context(
            d.path(),
            "agent:h/s/lead",
            &json!({
                "session_id": "sess-2",
                "context_window": { "total_input_tokens": 900_000 }
            }),
        );
        assert!(read_context(d.path(), "agent:h/s/lead").is_none());
        // A newer write replaces the older one, so a rotated session reads low again.
        snapshot(d.path(), "agent:h/s/coordinator", "sess-2", 2.0);
        let snap = read_context(d.path(), "agent:h/s/coordinator").unwrap();
        assert_eq!(snap.tokens, 4_000);
        assert_eq!(snap.session, "sess-2");
    }

    #[test]
    fn the_rotation_is_due_only_for_this_hosts_claude_coordinator_over_the_threshold() {
        let d = tempfile::tempdir().unwrap();
        snapshot(d.path(), "agent:h/s/coordinator", "sess-1", 75.5);
        let s = coordinator_state("h", Some("claude"));
        let found = due(
            &s,
            "h",
            d.path(),
            &idle_rotation(),
            Some(150_000),
            Utc::now(),
        )
        .expect("over the threshold on this host");
        assert_eq!(found.agent, "agent:h/s/coordinator");
        assert!(found.why.contains("151000 tokens"), "{}", found.why);
        assert!(
            due(
                &s,
                "h",
                d.path(),
                &idle_rotation(),
                Some(151_001),
                Utc::now()
            )
            .is_none(),
            "under the threshold"
        );
        assert!(
            due(
                &s,
                "other",
                d.path(),
                &idle_rotation(),
                Some(150_000),
                Utc::now()
            )
            .is_none(),
            "another host's coordinator"
        );
        let not_claude = coordinator_state("h", Some("codex"));
        assert!(
            due(
                &not_claude,
                "h",
                d.path(),
                &idle_rotation(),
                Some(150_000),
                Utc::now()
            )
            .is_none()
        );
        let mut no_role = coordinator_state("h", Some("claude"));
        no_role.roles.clear();
        assert!(
            due(
                &no_role,
                "h",
                d.path(),
                &idle_rotation(),
                Some(150_000),
                Utc::now()
            )
            .is_none()
        );
        let empty = tempfile::tempdir().unwrap();
        assert!(
            due(
                &s,
                "h",
                empty.path(),
                &idle_rotation(),
                Some(150_000),
                Utc::now()
            )
            .is_none(),
            "no snapshot, nothing due"
        );
        // A snapshot the hook stopped refreshing is a dead pane's, not a context size.
        let stale = Utc::now() + chrono::Duration::minutes(11);
        assert!(
            due(&s, "h", d.path(), &idle_rotation(), Some(150_000), stale).is_none(),
            "stale"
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

    /// #458: the root coordinator rotates after 3 automatic compactions this incarnation, at a
    /// turn boundary; a nudge it did not act on is repeated after a later compaction or 6 h,
    /// and a new incarnation starts the count anew.
    #[test]
    fn a_coordinator_compacted_three_times_is_due_at_its_turn_boundary_and_asked_again() {
        let d = tempfile::tempdir().unwrap();
        let c = "agent:h/s/coordinator";
        let t0 = Utc::now() - chrono::Duration::hours(12);
        let at = |mins: i64, actor: &str, body| {
            let mut e = Envelope::new(
                Actor {
                    kind: if actor.starts_with("host:") {
                        ActorKind::Host
                    } else {
                        ActorKind::Agent
                    },
                    id: actor.into(),
                },
                "p",
                body,
            )
            .into_event();
            e.ts = t0 + chrono::Duration::minutes(mins);
            e
        };
        let up = |mins| {
            at(
                mins,
                "host:h",
                Known::AgentUp(AgentUp {
                    agent: c.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Working,
                    pane: Some("w:1".into()),
                }),
            )
        };
        let role = |mins| {
            at(
                mins,
                c,
                Known::AgentRole(AgentRole {
                    agent: c.into(),
                    level: Some(Level::RootCoordinator),
                    lead: None,
                    domain: None,
                }),
            )
        };
        let compact = |mins| {
            at(
                mins,
                c,
                Known::AgentSignal(AgentSignal {
                    agent: c.into(),
                    program: "claude".into(),
                    signal: "compacting".into(),
                    detail: None,
                }),
            )
        };
        let turn = |mins, st| {
            at(
                mins,
                "host:h",
                Known::AgentState(AgentStateChanged {
                    agent: c.into(),
                    state: st,
                    session: None,
                }),
            )
        };
        let first_up = up(0);
        let first_session = first_up.id.clone();
        let now = |mins| t0 + chrono::Duration::minutes(mins);
        let due_at = |log: &[Event], mins, rotation: &Rotation| {
            due(&State::fold(log), "h", d.path(), rotation, None, now(mins))
        };
        let mut rotation = idle_rotation();
        let mut log = vec![first_up, role(0), compact(10), compact(20)];
        log.push(turn(21, AgentState::Idle));
        assert!(due_at(&log, 22, &rotation).is_none(), "two compactions");
        log.push(turn(29, AgentState::Working));
        log.push(compact(30));
        assert!(
            due_at(&log, 31, &rotation).is_none(),
            "mid-turn: nothing in flight is cut"
        );
        log.push(turn(32, AgentState::Idle));
        let found = due_at(&log, 33, &rotation).expect("3 compactions, its turn over");
        assert_eq!(found.agent, c);
        assert!(found.why.contains("3 times"), "{}", found.why);
        assert!(
            due(
                &State::fold(&log),
                "other",
                d.path(),
                &idle_rotation(),
                None,
                now(33)
            )
            .is_none(),
            "another host's coordinator"
        );
        rotation = next_rotation(
            &rotation,
            &RotationEvent::Nudge {
                session: first_session.clone(),
                at: now(33),
                why: "t".into(),
            },
        )
        .unwrap();
        assert!(due_at(&log, 34, &rotation).is_none(), "nudged");
        assert!(due_at(&log, 33 + 5 * 60, &rotation).is_none(), "under 6 h");
        assert!(
            due_at(&log, 33 + 6 * 60, &rotation).is_some(),
            "asked again after 6 h"
        );
        log.push(compact(40));
        log.push(turn(41, AgentState::Done));
        assert!(
            due_at(&log, 42, &rotation).is_some(),
            "asked again after a later compaction"
        );
        rotation = next_rotation(
            &rotation,
            &RotationEvent::Nudge {
                session: first_session.clone(),
                at: now(42),
                why: "t".into(),
            },
        )
        .unwrap();
        assert!(due_at(&log, 43, &rotation).is_none());
        // The rotation: the old session leaves the pane, the fresh one comes up under the name.
        log.push(at(
            50,
            "host:h",
            Known::AgentDown(AgentDown {
                agent: c.into(),
                reason: Some("agent left the pane".into()),
                session: None,
            }),
        ));
        let second_up = up(51);
        let second_session = second_up.id.clone();
        log.push(second_up);
        rotation = next_rotation(
            &rotation,
            &RotationEvent::NewIncarnation {
                session: second_session,
            },
        )
        .unwrap();
        log.push(role(51));
        log.push(turn(52, AgentState::Idle));
        assert!(
            due_at(&log, 53 + 7 * 60, &rotation).is_none(),
            "a fresh session counts anew"
        );
    }

    /// #458: a session that started a rotation which then failed is still the coordinator: its
    /// snapshot counts against the threshold again, so the host asks again.
    #[test]
    fn a_failed_rotation_leaves_the_session_due_by_its_tokens() {
        let d = tempfile::tempdir().unwrap();
        let c = "agent:h/s/coordinator";
        snapshot(d.path(), c, "sess-1", 80.0);
        retire_session(d.path(), c);
        let s = coordinator_state("h", Some("claude"));
        let session = s.session_of(c).unwrap();
        let rotating = next_rotation(&idle_rotation(), &start_rotation(1, &session)).unwrap();
        assert!(
            due(&s, "h", d.path(), &rotating, Some(150_000), Utc::now()).is_none(),
            "the rotation is in flight"
        );
        let failed_at = Utc::now() - chrono::Duration::minutes(1);
        let failed = next_rotation(
            &rotating,
            &RotationEvent::Fail {
                attempt: 1,
                session: session.clone(),
                reason: "the old session never stayed at rest".into(),
                at_shell: false,
                at: failed_at,
            },
        )
        .unwrap();
        assert!(
            due(&s, "h", d.path(), &failed, Some(150_000), Utc::now()).is_none(),
            "a failure is not retried in a loop: the same session waits"
        );
        let later = failed_at + RENUDGE;
        let file = context_file(d.path(), c);
        let mut snap: Value =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        snap["read_at"] = json!(later);
        std::fs::write(&file, snap.to_string()).unwrap();
        assert!(
            due(&s, "h", d.path(), &failed, Some(150_000), later).is_some(),
            "the rotation failed: the same session is due again after 6 h"
        );
        let mut compacted = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: c.into(),
            },
            "p",
            Known::AgentSignal(AgentSignal {
                agent: c.into(),
                program: "claude".into(),
                signal: "compacting".into(),
                detail: None,
            }),
        )
        .into_event();
        compacted.ts = Utc::now();
        let mut s = s;
        s.apply(&compacted);
        assert!(
            due(&s, "h", d.path(), &failed, Some(150_000), Utc::now()).is_some(),
            "a compaction after the failure asks again at once"
        );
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

    #[test]
    fn a_nudged_session_is_not_nudged_again() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("nudged.json");
        assert!(!crate::signal::reported(&file, "sess-1"));
        crate::signal::remember(&file, "sess-1");
        assert!(crate::signal::reported(&file, "sess-1"));
        assert!(!crate::signal::reported(&file, "sess-2"));
    }
}
