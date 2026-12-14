//! `coordinator rotate`: the root coordinator hands its role to a fresh session in the same pane
//! under the same name. The hub keys the role and the unread tells by that name, so both carry
//! over; what the old session knew travels in the handover file.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use crate::event::{Level, MsgSent};
use crate::host::running_agent;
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
/// session, unless the rotation failed (`State.rotate_failed`) and the session stays.
pub const NUDGED: &str = "claude-rotate-nudged.json";
/// A handover older than this is a previous rotation's, not this one's.
const FRESH: Duration = Duration::from_secs(30 * 60);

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

/// Only the agent that holds the root-coordinator role rotates it.
pub fn refuse_unless_coordinator(s: &State, me: &str) -> Result<()> {
    match s.coordinator() {
        Some(holder) if holder == me => Ok(()),
        Some(holder) => bail!("{holder} holds the coordinator role, not {me}"),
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

/// The handover while a rotation runs: it doubles as the lock, so a second `rotate` is refused.
pub fn rotating_path(cfg_dir: &Path) -> PathBuf {
    cfg_dir.join(format!("{HANDOVER}.rotating"))
}

/// Takes the handover for this rotation (moves it to the `.rotating` lock), or refuses while
/// another rotation holds it.
pub fn take_handover(cfg_dir: &Path, log: &Path) -> Result<PathBuf> {
    let (from, lock) = (handover_path(cfg_dir), rotating_path(cfg_dir));
    if let Err(e) = std::fs::hard_link(&from, &lock) {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            bail!(
                "a rotation is in flight (see {}); if it died, move {} back to {} to retry",
                log.display(),
                lock.display(),
                from.display()
            );
        }
        return Err(e).with_context(|| format!("lock {}", lock.display()));
    }
    std::fs::remove_file(&from).with_context(|| format!("remove {}", from.display()))?;
    Ok(lock)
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
const START_TRIES: usize = 3;
const REST_TRIES: usize = 5;

/// The detached second half, once `rotate` has returned: wait until the old session in `pane`
/// ends its turn, ask it to `/exit`, wait for the pane's shell, run `start` there. The `lock`
/// (the taken handover) becomes `.used` on success and the handover again on failure, so a
/// retry finds it. A session still in the pane when the exit wait runs out is reported on
/// `late` while the swap waits on.
pub async fn finish(
    backend: &crate::pane::Backend,
    pane: &str,
    name: &str,
    start: &[String],
    lock: &Path,
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
) -> Result<()> {
    let done = swap(backend, pane, name, start, w, late).await;
    let back = match &done {
        Ok(()) => lock.with_extension("used"),
        Err(_) => lock.with_extension(""),
    };
    if let Err(e) = std::fs::rename(lock, &back) {
        eprintln!(
            "agent-fleet: rotate: move {} to {}: {e}",
            lock.display(),
            back.display()
        );
    }
    done
}

/// Wait for the old session to leave `pane` after `/exit`, answering claude's "Background work
/// is running" dialog once with option 1 (exit and stop tasks): the new session sets up its own
/// schedule from its brief and handover. Past `w.exit` with no dialog up, the stall is said once
/// on `late` and the wait goes on for `w.gone`: the session may still leave (13 Dec).
async fn leave(
    backend: &crate::pane::Backend,
    pane: &str,
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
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
        match backend.call("agent.get", json!({ "target": pane })).await {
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
            match screen(backend, pane).await {
                Ok(t) if exit_dialog(&t) && exit_chosen(&t) => {
                    match keys(backend, pane, &["enter"]).await {
                        Ok(_) => answered = true,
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
            let dialog = matches!(screen(backend, pane).await, Ok(t) if exit_dialog(&t));
            if dialog || now >= cap {
                bail!(
                    "the old session in {pane} did not leave after /exit; no new session started{why}"
                );
            }
            if !told {
                told = true;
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
        .filter(|(id, r)| r.level == Level::DomainLead && s.agents.contains_key(*id))
        .map(|(id, _)| id.clone())
        .collect()
}

async fn swap(
    backend: &crate::pane::Backend,
    pane: &str,
    name: &str,
    start: &[String],
    w: &Waits,
    late: Option<&tokio::sync::mpsc::UnboundedSender<String>>,
) -> Result<()> {
    // A doorbell can start a turn between the wait and `/exit`: rest again until the session is
    // seen at rest, so `/exit` is not queued behind a long turn.
    let mut resting = false;
    for _ in 0..REST_TRIES {
        backend
            .call(
                "agent.wait",
                json!({ "target": pane, "until": ["idle", "done"], "timeout_ms": 600_000 }),
            )
            .await
            .context("the old session never ended its turn; it is still the coordinator")?;
        let got = backend.call("agent.get", json!({ "target": pane })).await?;
        let status = got["agent"]["agent_status"].as_str().unwrap_or_default();
        if matches!(status, "idle" | "done") {
            resting = true;
            break;
        }
    }
    if !resting {
        bail!("the old session in {pane} never stayed at rest; it is still the coordinator");
    }
    backend
        .call("agent.prompt", json!({ "target": pane, "text": "/exit" }))
        .await
        .context("ask the old session to /exit; it is still the coordinator")?;
    if let Err(e) = leave(backend, pane, w, late).await {
        // Leave the pane usable: a dialog still up would hold every later prompt.
        let (tail, esc) = match screen(backend, pane).await {
            Ok(t) => {
                let esc = match exit_dialog(&t) {
                    false => String::new(),
                    true => match keys(backend, pane, &["esc"]).await {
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
    // From here the old session is gone: every failure says so and how to start the new one.
    // herdr can answer `timeout` while the session is still starting, and a retry then
    // `agent_pane_busy` (#411): after each failed try, an agent in the pane is the start that
    // worked.
    let mut last = String::new();
    let mut probe = Ok(false);
    // Only before the first try: after a try herdr timed out on, the new session holds the
    // foreground, and the busy path below names it.
    shell_back(backend, pane, w.shell).await;
    for _ in 0..START_TRIES {
        let said = if backend.is_tmux() {
            // tmux's `agent.start` is a call, not a spawned CLI: `start` is the program's
            // own argv — kind its first word, args the rest.
            match backend
                .call(
                    "agent.start",
                    json!({
                        "name": name,
                        "kind": start[0],
                        "pane_id": pane,
                        "args": &start[1..],
                        "timeout_ms": 120_000,
                    }),
                )
                .await
            {
                Ok(_) => return named(backend, pane, name).await,
                Err(e) => format!("{e:#}"),
            }
        } else {
            match tokio::process::Command::new(&start[0])
                .args(&start[1..])
                .output()
                .await
            {
                Ok(out) if out.status.success() => return named(backend, pane, name).await,
                Ok(out) => {
                    // herdr's CLI may answer its error on stdout.
                    let said = match String::from_utf8_lossy(&out.stderr).trim() {
                        "" => String::from_utf8_lossy(&out.stdout).trim().to_string(),
                        e => e.to_string(),
                    };
                    format!("{}: {said}", out.status)
                }
                Err(e) => format!("run {}: {e}", start[0]),
            }
        };
        last = said;
        tokio::time::sleep(w.retry).await;
        // A busy pane is no shell to start in: another try only answers busy again, so wait for
        // herdr to see what runs there.
        let busy = last.contains("agent_pane_busy");
        let deadline = tokio::time::Instant::now() + if busy { w.seen } else { Duration::ZERO };
        loop {
            probe = holds_agent(backend, pane).await;
            if let Ok(true) = probe {
                eprintln!(
                    "agent-fleet: rotate: the start answered {last}, but {pane} holds the new session"
                );
                return named(backend, pane, name).await;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(w.retry).await;
        }
        if busy {
            bail!(AtShell(format!(
                "{} answered {last}, and {} sees no agent in {pane} after {}s{}; do not start another session there: look at the pane, and if the coordinator runs in it, name it with: {}",
                start[0],
                backend.name(),
                w.seen.as_secs(),
                unread(&probe),
                backend.rename_hint(pane, name),
            )));
        }
    }
    let cmd: Vec<_> = start.iter().map(|a| sh_quote(a)).collect();
    let state = match &probe {
        Ok(_) => format!("{pane} is at its shell with no coordinator"),
        Err(_) => format!("{pane}'s state is unknown{}", unread(&probe)),
    };
    // herdr's start argv is itself a shell command; tmux's is the program's argv, re-runnable
    // as keys into the pane.
    let start_it = match backend.is_tmux() {
        true => backend.run_hint(pane, &cmd.join(" ")),
        false => cmd.join(" "),
    };
    Err(AtShell(format!(
        "{} failed {START_TRIES} times ({last}); {state}; start it with: {} && {}",
        start[0],
        start_it,
        backend.rename_hint(pane, name),
    ))
    .into())
}

/// Wait up to `wait` for `pane`'s shell to be its foreground process group, as herdr requires
/// of a pane it starts an agent in. Past the wait, or when herdr cannot say, the start is tried
/// anyway and reports what herdr answers.
async fn shell_back(backend: &crate::pane::Backend, pane: &str, wait: Duration) {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match backend
            .call("pane.process_info", json!({ "pane_id": pane }))
            .await
        {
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
async fn holds_agent(backend: &crate::pane::Backend, pane: &str) -> Result<bool> {
    match backend.call("agent.get", json!({ "target": pane })).await {
        Ok(got) if got.get("agent").is_none() => {
            bail!("herdr described {pane} without its agent: {got}")
        }
        Ok(got) => Ok(running_agent(&got).is_some()),
        Err(e) if format!("{e:#}").contains("agent_not_found") => Ok(false),
        Err(e) => Err(e),
    }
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
async fn named(backend: &crate::pane::Backend, pane: &str, name: &str) -> Result<()> {
    let named = json!({ "target": pane, "name": name });
    if let Err(e) = backend.call("agent.rename", named).await {
        eprintln!(
            "agent-fleet: rotate: name {pane} {name}: {e:#}; run: {}",
            backend.rename_hint(pane, name)
        );
    }
    Ok(())
}

/// `a` as one shell word.
pub(crate) fn sh_quote(a: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-./:=@%+,".contains(c);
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

async fn screen(backend: &crate::pane::Backend, pane: &str) -> Result<String> {
    let got = read_visible(backend, pane).await?;
    match got["read"]["text"].as_str() {
        Some(t) => Ok(t.to_string()),
        None => bail!("no read.text in herdr's reply {got}"),
    }
}

async fn keys(
    backend: &crate::pane::Backend,
    pane: &str,
    ks: &[&str],
) -> Result<serde_json::Value> {
    backend
        .call("agent.send_keys", json!({ "target": pane, "keys": ks }))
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
/// over (#458). A nudge already sent this incarnation holds it back until a later compaction
/// or `RENUDGE`.
pub fn due(
    state: &State,
    host: &str,
    data_dir: &Path,
    threshold: Option<u64>,
    now: DateTime<Utc>,
) -> Option<Due> {
    let coord = state.coordinator()?;
    let a = state.agents.get(coord)?;
    if a.host != host || a.kind.as_deref() != Some("claude") {
        return None;
    }
    let compacted = state.compactions.get(coord);
    if let Some(sent) = state.rotate_nudged.get(coord)
        && now - *sent < RENUDGE
        && compacted.is_none_or(|c| c.last <= *sent)
    {
        return None;
    }
    let by_tokens = threshold.and_then(|threshold| {
        let snap = read_context(data_dir, coord)?;
        let fresh = now - snap.read_at <= SNAPSHOT_FRESH;
        // A session that started a rotation is retired, unless that rotation failed: then it
        // is still the coordinator, and asked again.
        let retired = crate::signal::reported(&data_dir.join(NUDGED), &snap.session)
            && !state.rotate_failed.contains_key(coord);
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
                kind: None,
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
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
        .await
        .unwrap();
        assert_eq!(starts(d.path()), 1);
    }

    #[tokio::test]
    async fn the_started_pane_keeps_the_coordinators_name_so_its_tells_are_signed_by_it() {
        let (d, fake, sock, start) = rig(Pane::default(), 0).await;
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.downcast_ref::<AtShell>().is_some(), "{err:#}");
        let stubborn = Pane {
            stubborn: true,
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(stubborn, 0).await;
        let lock = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &waits,
            None,
        )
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
        let log = d.path().join("log");
        take_handover(d.path(), &log).unwrap();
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
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
        .await
        .unwrap();
        assert_eq!(starts(d.path()), 1, "no second start over a live session");
        assert_eq!(
            *fake.renames.lock().unwrap(),
            [("w:1".to_string(), "coordinator".to_string())]
        );
        assert!(lock.with_extension("used").exists());
        assert!(!handover_path(d.path()).exists());
    }

    #[tokio::test]
    async fn a_retry_that_finds_the_pane_busy_with_the_new_session_is_a_rotation() {
        let slow = Pane {
            unseen: Mutex::new(1),
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig_slow_start(slow).await;
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            starts(d.path()),
            2,
            "timeout, then agent_pane_busy, then seen"
        );
        assert_eq!(fake.renames.lock().unwrap().len(), 1);
        assert!(lock.with_extension("used").exists());
    }

    #[tokio::test]
    async fn a_busy_pane_herdr_never_shows_an_agent_in_gets_no_start_command() {
        let unseen = Pane {
            unseen: Mutex::new(usize::MAX),
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig_slow_start(unseen).await;
        let lock = rotating_path(d.path());
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());

        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        assert!(!lock.exists() && !handover_path(d.path()).exists());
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
            leave(
                &crate::pane::Backend::Herdr(sock.clone()),
                "w:1",
                &waits,
                None
            )
            .await
            .unwrap_err()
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
        let lock = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &waits,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("/exit"), "{err}");
        assert_eq!(starts(d.path()), 0);
        assert!(
            handover_path(d.path()).exists(),
            "the handover is back for a retry"
        );
        assert!(!lock.exists(), "and the lock is released");
    }

    #[tokio::test]
    async fn an_old_session_that_leaves_late_is_reported_then_replaced() {
        // 13 Dec: the session stayed for hours past the exit wait, then left an empty pane.
        let late = Pane {
            leave_after: Mutex::new(40),
            ..Pane::default()
        };
        let (d, _fake, sock, start) = rig(late, 0).await;
        let lock = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            gone: Duration::from_secs(30),
            ..FAST
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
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
        assert!(lock.with_extension("used").exists());
    }

    #[tokio::test]
    async fn the_background_work_dialog_is_answered_once_and_the_new_session_starts() {
        let dialog = Pane {
            dialog: true,
            ..Pane::default()
        };
        let (d, fake, sock, start) = rig(dialog, 0).await;
        *fake.leave_after.lock().unwrap() = 2;
        let lock = rotating_path(d.path());

        finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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
        let lock = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };

        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &waits,
            None,
        )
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
        let lock = rotating_path(d.path());
        let waits = Waits {
            exit: Duration::from_millis(300),
            ..FAST
        };

        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &waits,
            None,
        )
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
        let lock = rotating_path(d.path());
        assert!(
            finish(
                &crate::pane::Backend::Herdr(sock.clone()),
                "w:1",
                "coordinator",
                &start,
                &lock,
                &FAST,
                None
            )
            .await
            .is_err()
        );
        assert_eq!(starts(d.path()), 0);
    }

    #[tokio::test]
    async fn a_failing_start_is_retried_then_reported_with_its_error() {
        let (d, _fake, sock, start) = rig(Pane::default(), 3).await;
        let lock = rotating_path(d.path());
        let err = finish(
            &crate::pane::Backend::Herdr(sock.clone()),
            "w:1",
            "coordinator",
            &start,
            &lock,
            &FAST,
            None,
        )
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

    #[test]
    fn a_second_rotation_is_refused_while_one_holds_the_handover() {
        let d = tempfile::tempdir().unwrap();
        let log = d.path().join("log");
        std::fs::write(handover_path(d.path()), "asks: none").unwrap();
        let lock = take_handover(d.path(), &log).unwrap();
        assert_eq!(std::fs::read_to_string(&lock).unwrap(), "asks: none");
        std::fs::write(handover_path(d.path()), "again").unwrap();
        let err = take_handover(d.path(), &log).unwrap_err().to_string();
        assert!(err.contains("in flight"), "{err}");
        assert!(
            handover_path(d.path()).exists(),
            "the refused one is left alone"
        );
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
        let found = due(&s, "h", d.path(), Some(150_000), Utc::now())
            .expect("over the threshold on this host");
        assert_eq!(found.agent, "agent:h/s/coordinator");
        assert!(found.why.contains("151000 tokens"), "{}", found.why);
        assert!(
            due(&s, "h", d.path(), Some(151_001), Utc::now()).is_none(),
            "under the threshold"
        );
        assert!(
            due(&s, "other", d.path(), Some(150_000), Utc::now()).is_none(),
            "another host's coordinator"
        );
        let not_claude = coordinator_state("h", Some("codex"));
        assert!(due(&not_claude, "h", d.path(), Some(150_000), Utc::now()).is_none());
        let mut no_role = coordinator_state("h", Some("claude"));
        no_role.roles.clear();
        assert!(due(&no_role, "h", d.path(), Some(150_000), Utc::now()).is_none());
        let empty = tempfile::tempdir().unwrap();
        assert!(
            due(&s, "h", empty.path(), Some(150_000), Utc::now()).is_none(),
            "no snapshot, nothing due"
        );
        // A snapshot the hook stopped refreshing is a dead pane's, not a context size.
        let stale = Utc::now() + chrono::Duration::minutes(11);
        assert!(
            due(&s, "h", d.path(), Some(150_000), stale).is_none(),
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
        let nudge = |mins| {
            let n = nudge_tell(&Due {
                agent: c.into(),
                why: "t".into(),
            });
            at(mins, "host:h", Known::MsgSent(n))
        };
        let now = |mins| t0 + chrono::Duration::minutes(mins);
        let due_at = |log: &[Event], mins| due(&State::fold(log), "h", d.path(), None, now(mins));
        let mut log = vec![up(0), role(0), compact(10), compact(20)];
        log.push(turn(21, AgentState::Idle));
        assert!(due_at(&log, 22).is_none(), "two compactions");
        log.push(turn(29, AgentState::Working));
        log.push(compact(30));
        assert!(
            due_at(&log, 31).is_none(),
            "mid-turn: nothing in flight is cut"
        );
        log.push(turn(32, AgentState::Idle));
        let found = due_at(&log, 33).expect("3 compactions, its turn over");
        assert_eq!(found.agent, c);
        assert!(found.why.contains("3 times"), "{}", found.why);
        assert!(
            due(&State::fold(&log), "other", d.path(), None, now(33)).is_none(),
            "another host's coordinator"
        );
        log.push(nudge(33));
        assert!(due_at(&log, 34).is_none(), "nudged");
        assert!(due_at(&log, 33 + 5 * 60).is_none(), "under 6 h");
        assert!(due_at(&log, 33 + 6 * 60).is_some(), "asked again after 6 h");
        log.push(compact(40));
        log.push(turn(41, AgentState::Done));
        assert!(
            due_at(&log, 42).is_some(),
            "asked again after a later compaction"
        );
        log.push(nudge(42));
        assert!(due_at(&log, 43).is_none());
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
        log.push(up(51));
        log.push(role(51));
        log.push(turn(52, AgentState::Idle));
        assert!(
            due_at(&log, 53 + 7 * 60).is_none(),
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
        let mut s = coordinator_state("h", Some("claude"));
        assert!(
            due(&s, "h", d.path(), Some(150_000), Utc::now()).is_none(),
            "it started a rotation"
        );
        s.apply(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: c.into(),
                },
                "p",
                Known::RotateFailed(RotateFailed {
                    agent: c.into(),
                    reason: "the old session never stayed at rest".into(),
                }),
            )
            .into_event(),
        );
        assert!(
            due(&s, "h", d.path(), Some(150_000), Utc::now()).is_some(),
            "the rotation failed: the same session is due again"
        );
    }

    /// #458: a failed rotation stands until a new incarnation of the coordinator comes up; only
    /// its own report counts.
    #[test]
    fn a_failed_rotation_stands_until_a_new_session_comes_up() {
        let c = "agent:h/s/coordinator";
        let mut s = coordinator_state("h", Some("claude"));
        let failed = |by: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: by.into(),
                },
                "p",
                Known::RotateFailed(RotateFailed {
                    agent: c.into(),
                    reason: "the old session did not leave".into(),
                }),
            )
            .into_event()
        };
        s.apply(&failed("agent:h/s/other"));
        assert!(s.rotate_failed.is_empty(), "someone else's report");
        s.apply(&failed(c));
        assert_eq!(s.rotate_failed[c].reason, "the old session did not leave");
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
        s.apply(&up());
        assert!(
            s.rotate_failed.contains_key(c),
            "a re-up of the same session"
        );
        s.apply(&host(Known::AgentDown(AgentDown {
            agent: c.into(),
            reason: Some("agent left the pane".into()),
            session: None,
        })));
        assert!(s.rotate_failed.contains_key(c), "the pane at its shell");
        s.apply(&up());
        assert!(s.rotate_failed.is_empty(), "a new session came up");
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
