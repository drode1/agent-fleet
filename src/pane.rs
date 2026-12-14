//! Host-local multiplexer selection and pane operations.
//!
//! `Backend` is the seam every pane operation goes through: herdr's NDJSON socket, or the tmux
//! CLI of one session when the machine's `fleet.toml` says `[pane] backend = "tmux"`. Both
//! answer the same method vocabulary — `agent.list` for inventory, `agent.get` and
//! `pane.process_info` for lookup and process info, `workspace.create`/`worktree.create`/
//! `agent.start` to create and start, `agent.rename`/`agent.focus`, `pane.send_input`,
//! `pane.send_keys`/`agent.send_keys` and `agent.prompt` for input, `pane.read`/`agent.read`/
//! `pane.wait_for_output` for screens, and `pane.close`/`workspace.close`/`worktree.remove`
//! for teardown — so a caller never picks.
//!
//! tmux answers them by CLI: a fleet session is a tmux session, a workspace a tmux window,
//! targeted by its `#{window_id}` and `#{pane_id}`. Fleet identity lives in options — the
//! window's `@fleet` (the fleet made it; close refuses anything else) and `@fleet_worktree`,
//! the pane's `@fleet_name` and `@fleet_kind`. `list-panes` gives pids and cwds, a
//! `kill::table` walk finds the agent's program under the pane's pid, and a dead pane plus
//! inventory reconciliation is liveness. `capture-pane` reads the screen, `send-keys -l` a
//! single line, `paste-buffer -p` a multi-line one — one submission, like herdr's send — and
//! named keys go by `send-keys`. tmux has no agent status stream, session ids or restores:
//! `agent_status` is a screen classifier's verdict or `unknown`, `agent.wait` and
//! `pane.wait_for_output` poll, and `ping` is `has-session`. Shell commands (worktree ops)
//! run through `spawn::git`, input through the same pane reads every call shares.
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Backend {
    /// herdr's NDJSON socket.
    Herdr(PathBuf),
    /// The tmux server on `socket` (the default server's when unset), scoped to `session`.
    Tmux(Tmux),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Tmux {
    /// The tmux session the fleet session maps to: every inventory and target is scoped to it.
    session: String,
    socket: Option<PathBuf>,
}

/// The pane the calling process runs in, when it runs in one a fleet backend owns.
pub(crate) struct InPane {
    pub pane: String,
    pub session: String,
    pub backend: Backend,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Machine {
    pane: Settings,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    /// `herdr` (the default) or `tmux`.
    backend: Kind,
    /// The tmux server's socket (`tmux -S`); the default server's when unset.
    socket: Option<PathBuf>,
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    #[default]
    Herdr,
    Tmux,
}

/// The `[pane]` table of `dir`'s fleet.toml; the defaults when it or the table is absent.
fn settings(dir: Option<&Path>) -> Result<Settings> {
    let Some(path) = dir.map(|d| d.join("fleet.toml")) else {
        return Ok(Settings::default());
    };
    match std::fs::read_to_string(&path) {
        Ok(text) => Ok(toml::from_str::<Machine>(&text)
            .with_context(|| format!("parse {}", path.display()))?
            .pane),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
        Err(err) => Err(err).with_context(|| format!("read {}", path.display())),
    }
}

/// `$TMUX`'s socket field (`<socket>,<server pid>,<session id>`).
fn tmux_socket_env() -> Option<PathBuf> {
    std::env::var("TMUX")
        .ok()?
        .split(',')
        .next()
        .map(PathBuf::from)
}

/// The session `pane` is in, answered by the server `socket` points at.
fn tmux_session(socket: &Path, pane: &str) -> Option<String> {
    let out = std::process::Command::new("tmux")
        .arg("-S")
        .arg(socket)
        .args(["display-message", "-p", "-t", pane, "#{session_name}"])
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The session this process belongs to, whichever backend put it in a pane: `HERDR_SESSION`,
/// else its tmux pane's session.
pub(crate) fn env_session() -> Option<String> {
    if let Ok(s) = std::env::var("HERDR_SESSION") {
        return Some(s);
    }
    tmux_session(&tmux_socket_env()?, &std::env::var("TMUX_PANE").ok()?)
}

/// Whether `dir`'s fleet.toml selects the tmux backend — for a preflight message, where no
/// session is known to scope a `Backend` to.
pub(crate) fn wants_tmux(dir: Option<&Path>) -> bool {
    settings(dir).is_ok_and(|s| s.backend == Kind::Tmux)
}

/// The pane the calling process runs in, as `InPane` sees it: herdr's own env marks a herdr
/// pane first (a herdr pane is one whatever fleet.toml says); a tmux pane is a fleet pane only
/// when the session's instance selects the tmux backend. `None` outside panes.
pub(crate) fn in_pane() -> Option<InPane> {
    if let (Ok("1"), Ok(pane), Ok(sock)) = (
        std::env::var("HERDR_ENV").as_deref(),
        std::env::var("HERDR_PANE_ID"),
        std::env::var("HERDR_SOCKET_PATH"),
    ) {
        return Some(InPane {
            pane,
            // A caller without HERDR_SESSION is in herdr's default session.
            session: std::env::var("HERDR_SESSION").unwrap_or_else(|_| "default".into()),
            backend: Backend::Herdr(sock.into()),
        });
    }
    let pane = std::env::var("TMUX_PANE").ok()?;
    let socket = tmux_socket_env()?;
    let session = tmux_session(&socket, &pane)?;
    let instance = crate::client::Paths::base()
        .ok()
        .and_then(|b| crate::client::session_instance(&b, &session))
        .unwrap_or_else(|| crate::client::DEFAULT_INSTANCE.to_string());
    let s = settings(crate::spawn::machine_dir(&instance).as_deref()).ok()?;
    (s.backend == Kind::Tmux).then(|| InPane {
        pane,
        session: session.clone(),
        backend: Backend::Tmux(Tmux {
            session,
            // The env socket, not `[pane] socket`: it is the server this pane provably
            // lives on — the session's name resolved through it just above.
            socket: Some(socket),
        }),
    })
}

impl Backend {
    /// The backend `dir`'s fleet.toml selects; `herdr` is the socket `--herdr-socket` or
    /// `HERDR_SOCKET_PATH` carries when it stays on herdr. `session` is the fleet session a
    /// tmux backend scopes its targets to.
    pub(crate) fn configured(
        dir: Option<&Path>,
        session: &str,
        herdr: Option<PathBuf>,
    ) -> Result<Self> {
        let s = settings(dir)?;
        match s.backend {
            Kind::Herdr => Ok(Self::Herdr(
                herdr.context("herdr requires --herdr-socket or HERDR_SOCKET_PATH")?,
            )),
            Kind::Tmux => Ok(Self::Tmux(Tmux {
                session: session.into(),
                socket: s.socket,
            })),
        }
    }

    pub(crate) fn is_tmux(&self) -> bool {
        matches!(self, Self::Tmux(_))
    }

    /// `herdr` or `tmux`, for failure text a reader maps to the multiplexer it ran.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Herdr(_) => "herdr",
            Self::Tmux(_) => "tmux",
        }
    }

    /// The same backend scoped to another session (`kill --session`); herder sessions live on
    /// their own sockets, so only the tmux backend rebinds.
    pub(crate) fn with_session(&self, session: &str) -> Self {
        match self {
            Self::Tmux(t) => Self::Tmux(Tmux {
                session: session.into(),
                socket: t.socket.clone(),
            }),
            Self::Herdr(_) => self.clone(),
        }
    }

    /// What this backend is for a log line: herdr's socket, or the tmux session and its server.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Herdr(s) => s.display().to_string(),
            Self::Tmux(t) => format!(
                "{} ({})",
                t.session,
                t.socket
                    .as_ref()
                    .map(|s| s.display().to_string())
                    .unwrap_or_else(|| "default socket".into())
            ),
        }
    }

    /// herdr's socket, when this is herdr: the raw path for the push subscriptions that stay
    /// on herdr's own path.
    pub(crate) fn herdr_socket(&self) -> Option<&Path> {
        match self {
            Self::Herdr(sock) => Some(sock),
            Self::Tmux(_) => None,
        }
    }

    /// The shell command a user re-does a failed `agent.rename` with, for runbook text.
    pub(crate) fn rename_hint(&self, pane: &str, name: &str) -> String {
        match self {
            Self::Herdr(_) => format!("herdr agent rename {pane} {name}"),
            Self::Tmux(_) => format!("tmux set-option -p -t {pane} {OPT_NAME} {name}"),
        }
    }

    /// The shell command that types `cmd` into `pane` and submits it, for runbook text.
    pub(crate) fn run_hint(&self, pane: &str, cmd: &str) -> String {
        match self {
            Self::Herdr(_) => format!("herdr pane run {pane} '{cmd}'"),
            Self::Tmux(_) => {
                format!("tmux send-keys -t {pane} -l '{cmd}' && tmux send-keys -t {pane} Enter")
            }
        }
    }

    /// `method` with `params`, on whichever transport the backend is.
    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value> {
        match self {
            Self::Herdr(sock) => crate::host::herdr_call(sock, method, params).await,
            Self::Tmux(t) => t.call(method, params).await,
        }
    }
}

/// How often `agent.wait` and `pane.wait_for_output` re-read a pane; tmux has no push.
const POLL: Duration = Duration::from_millis(if cfg!(test) { 20 } else { 200 });

/// Pane options holding the pane's fleet identity: the name `agent.start`/`agent.rename`
/// gave it and the program that start ran.
const OPT_NAME: &str = "@fleet_name";
const OPT_KIND: &str = "@fleet_kind";
/// Window options marking a fleet-made window and the worktree it was opened on.
const OPT_FLEET: &str = "@fleet";
const OPT_WORKTREE: &str = "@fleet_worktree";

const LIST_FMT: &str = "#{pane_id}\t#{window_id}\t#{pane_pid}\t#{pane_current_path}\t#{pane_current_command}\t#{pane_dead}\t#{@fleet_name}";

/// `pane_current_command` when the pane sits at a shell (`kill::SHELLS` is argv parsing, this
/// is the same names for a foreground command).
const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh", "fish"];

/// One `list-panes` row of the session.
struct Row {
    id: String,
    window: String,
    pid: u32,
    cwd: String,
    command: String,
    dead: bool,
    /// `@fleet_name`: the fleet name the pane's agent goes by, once one was started or renamed.
    name: String,
}

impl Row {
    fn parse(line: &str) -> Option<Row> {
        let mut f = line.split('\t');
        Some(Row {
            id: f.next()?.to_string(),
            window: f.next()?.to_string(),
            pid: f.next()?.parse().ok()?,
            cwd: f.next()?.to_string(),
            command: f.next()?.to_string(),
            dead: f.next()? == "1",
            name: f.next().unwrap_or_default().to_string(),
        })
    }
}

/// One `list-windows` row: the fleet flags only.
struct Window {
    fleet: bool,
    name: String,
    worktree: String,
}

/// The agent program running under `pid` — the first `kill::AGENTS` comm in its tree,
/// breadth-first so the pane's own child wins over a grandchild's helper — or `None` at a
/// shell or under anything else. tmux does not track what it started: the process tree is
/// the signal, which is also what makes a hand-started agent in a fleet window detected.
fn agent_in(t: &crate::kill::Table, pid: u32) -> Option<&'static str> {
    let mut todo = std::collections::VecDeque::from([pid]);
    let mut seen = HashSet::from([pid]);
    while let Some(p) = todo.pop_front() {
        for (&c, proc_) in t.iter().filter(|(_, proc_)| proc_.ppid == p) {
            if !seen.insert(c) {
                continue;
            }
            if let Some(&kind) = crate::kill::AGENTS.iter().find(|&&a| a == proc_.name) {
                return Some(kind);
            }
            todo.push_back(c);
        }
    }
    None
}

/// `state` as the JSON `agent_status` strings the protocol knows.
fn state_name(state: crate::event::AgentState) -> &'static str {
    match state {
        crate::event::AgentState::Idle => "idle",
        crate::event::AgentState::Working => "working",
        crate::event::AgentState::Blocked => "blocked",
        crate::event::AgentState::Done => "done",
        crate::event::AgentState::Unknown => "unknown",
    }
}

/// A claude working signal, from the same chrome rule `background_shell` trusts: the
/// program's own `esc to interrupt` line is on screen only while a turn runs.
fn claude_working(screen: &str) -> bool {
    screen
        .lines()
        .zip(crate::stuck::chrome_lines(Some("claude"), screen))
        .any(|(l, chrome)| chrome && l.contains("esc to interrupt"))
}

/// A tmux key name for herdr's names (`enter`, `escape`, `ctrl+c`): unknown ones fail with
/// the same `invalid_key` code herdr answers.
fn key_name(k: &str) -> Result<String> {
    let low = k.to_lowercase();
    for (pre, named) in [
        ("ctrl+", "C-"),
        ("ctrl-", "C-"),
        ("alt+", "M-"),
        ("alt-", "M-"),
    ] {
        if let Some(rest) = low.strip_prefix(pre) {
            if rest.is_empty() {
                bail!("invalid_key: {k}");
            }
            return Ok(format!("{named}{rest}"));
        }
    }
    Ok(match low.as_str() {
        "enter" => "Enter".into(),
        "escape" | "esc" => "Escape".into(),
        "tab" => "Tab".into(),
        "space" => "Space".into(),
        "backspace" => "BSpace".into(),
        "delete" => "DC".into(),
        "up" => "Up".into(),
        "down" => "Down".into(),
        "left" => "Left".into(),
        "right" => "Right".into(),
        "home" => "Home".into(),
        "end" => "End".into(),
        "pageup" | "page_up" => "PageUp".into(),
        "pagedown" | "page_down" => "PageDown".into(),
        _ if k.chars().count() == 1 => k.to_string(),
        _ => bail!("invalid_key: {k}"),
    })
}

impl Tmux {
    /// `tmux` on this server, with the default configuration (`-f /dev/null`): a user's
    /// `remain-on-exit` or hooks must not change the fleet's lifecycle semantics.
    fn cmd(&self) -> tokio::process::Command {
        let mut c = tokio::process::Command::new("tmux");
        c.args(["-f", "/dev/null"]);
        if let Some(s) = &self.socket {
            c.arg("-S").arg(s);
        }
        c
    }

    /// The command's stdout; its stderr is the error when it fails.
    async fn out<I, A>(&self, args: I) -> Result<String>
    where
        I: IntoIterator<Item = A>,
        A: AsRef<std::ffi::OsStr>,
    {
        let mut c = self.cmd();
        c.args(args);
        let argv: Vec<String> = c
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let o = c.output().await?;
        if !o.status.success() {
            bail!(
                "tmux {}: {}",
                argv.join(" "),
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&o.stdout).into_owned())
    }

    async fn ok<I, A>(&self, args: I) -> Result<()>
    where
        I: IntoIterator<Item = A>,
        A: AsRef<std::ffi::OsStr>,
    {
        self.out(args).await.map(|_| ())
    }

    /// The session exists: created detached, in `cwd`, when the server does not have it.
    async fn ensure_session(&self, cwd: &Path) -> Result<()> {
        if self
            .ok(["has-session", "-t", self.session.as_str()])
            .await
            .is_ok()
        {
            return Ok(());
        }
        self.ok([
            "new-session".into(),
            "-d".into(),
            "-s".into(),
            self.session.clone(),
            "-c".into(),
            cwd.to_string_lossy().into_owned(),
        ])
        .await
    }

    async fn panes(&self) -> Result<Vec<Row>> {
        let out = self
            .out([
                "list-panes",
                "-s",
                "-t",
                self.session.as_str(),
                "-F",
                LIST_FMT,
            ])
            .await?;
        Ok(out.lines().filter_map(Row::parse).collect())
    }

    /// window_id → its fleet flags, for the windows this session has.
    async fn windows(&self) -> Result<BTreeMap<String, Window>> {
        let out = self
            .out([
                "list-windows",
                "-t",
                self.session.as_str(),
                "-F",
                "#{window_id}\t#{window_name}\t#{@fleet}\t#{@fleet_worktree}",
            ])
            .await?;
        Ok(out
            .lines()
            .filter_map(|l| {
                let mut f = l.split('\t');
                Some((
                    f.next()?.to_string(),
                    Window {
                        name: f.next()?.to_string(),
                        fleet: f.next()? == "1",
                        worktree: f.next().unwrap_or_default().to_string(),
                    },
                ))
            })
            .collect())
    }

    /// `target` as a pane: a pane id verbatim, else the pane option `@fleet_name` matching —
    /// the way herdr resolves an agent's name.
    async fn resolve(&self, target: &str) -> Result<Row> {
        self.panes()
            .await?
            .into_iter()
            .find(|p| p.id == target || (!p.name.is_empty() && p.name == target))
            .with_context(|| {
                if target.starts_with('%') {
                    format!("pane_not_found: {target}")
                } else {
                    format!("agent_not_found: {target}")
                }
            })
    }

    /// `source`: `visible` is the pane's screen; `recent_unwrapped` joins wraps and scrolls
    /// back `lines`. Anything else reads the screen.
    async fn capture(&self, pane: &str, source: &str, lines: Option<i64>) -> Result<String> {
        let mut args = vec![
            "capture-pane".to_string(),
            "-p".to_string(),
            "-t".to_string(),
            pane.to_string(),
        ];
        if source == "recent_unwrapped" {
            args.push("-J".to_string());
            args.push("-S".to_string());
            args.push(format!("-{}", lines.unwrap_or(32_768)));
        }
        self.out(args).await
    }

    /// `text` into the pane as one submission: `send-keys -l` for a single line — a literal
    /// `\n` would submit mid-text — and a bracketed `paste-buffer` for a multi-line one.
    async fn type_text(&self, pane: &str, text: &str) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        if !text.contains('\n') {
            return self.ok(["send-keys", "-t", pane, "-l", "--", text]).await;
        }
        use tokio::io::AsyncWriteExt;
        let mut load = self
            .cmd()
            .args(["load-buffer", "-b", "agent-fleet", "-"])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .context("tmux load-buffer")?;
        load.stdin
            .take()
            .unwrap()
            .write_all(text.as_bytes())
            .await
            .context("tmux load-buffer")?;
        let o = load.wait_with_output().await?;
        if !o.status.success() {
            bail!(
                "tmux load-buffer: {}",
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
        self.ok(["paste-buffer", "-d", "-p", "-b", "agent-fleet", "-t", pane])
            .await
    }

    async fn send_keys(&self, pane: &str, keys: &[String]) -> Result<()> {
        for k in keys {
            let key = key_name(k)?;
            self.ok(["send-keys", "-t", pane, key.as_str()]).await?;
        }
        Ok(())
    }

    /// `kind`'s status in `pane`, as its screen proves it: the program's screen classifier
    /// when it has one (`stuck::screen_reader`), claude's input box for `idle` and its
    /// interrupt line for `working`, `unknown` when the screen establishes nothing.
    async fn status(&self, pane: &str, kind: &str) -> &'static str {
        let Ok(text) = self.capture(pane, "visible", None).await else {
            return "unknown";
        };
        if let Some(read) = crate::stuck::screen_reader(kind)
            && let Some(s) = read(&text, chrono::Utc::now(), *chrono::Local::now().offset())
        {
            return state_name(s.state);
        }
        if kind == "claude" {
            if claude_working(&text) {
                return "working";
            }
            if crate::spawn::claude_ready(&text) {
                return "idle";
            }
        }
        "unknown"
    }

    /// The `agent` object `agent.get` embeds and `agent.list` lists. Its `agent` (the program)
    /// is null at a shell — a pane's `name` stays, as herdr keeps it (#402); `agent_status`
    /// is the screen's verdict or `unknown`, tmux having no status of its own.
    async fn agent_of(&self, row: &Row, t: &crate::kill::Table) -> Value {
        // A dead pane's pid is stale — maybe another process's now — so it proves no agent.
        let kind = (!row.dead).then(|| agent_in(t, row.pid)).flatten();
        let status = match kind {
            Some(k) => self.status(&row.id, k).await,
            None => "unknown",
        };
        let mut a = json!({
            "pane_id": row.id,
            "workspace_id": row.window,
            "cwd": row.cwd,
            "foreground_cwd": row.cwd,
            "agent_status": status,
            "name": row.name,
        });
        if let Some(k) = kind {
            a["agent"] = json!(k);
        }
        a
    }

    /// The pane's status, when it holds an agent — for `agent.wait`'s until match.
    async fn status_of(&self, row: &Row, t: &crate::kill::Table) -> Option<&'static str> {
        if row.dead {
            return None;
        }
        Some(self.status(&row.id, agent_in(t, row.pid)?).await)
    }

    /// The session `workspace.create` adds a window to: a fleet window is `@fleet`-marked,
    /// with `@fleet_worktree` the checkout root `cwd` is in when there is one.
    async fn workspace_create(&self, cwd: &str, label: &str, focus: bool) -> Result<Value> {
        self.ensure_session(Path::new(cwd)).await?;
        let made = self
            .out([
                "new-window".into(),
                "-d".into(),
                "-P".into(),
                "-F".into(),
                "#{window_id} #{pane_id}".into(),
                "-t".into(),
                format!("{}:", self.session),
                "-n".into(),
                label.to_string(),
                "-c".into(),
                cwd.to_string(),
            ])
            .await?;
        let made = made.trim();
        let Some((win, pane)) = made.split_once(' ') else {
            bail!("tmux new-window answered {made:?}");
        };
        self.ok(["set-option", "-w", "-t", win, OPT_FLEET, "1"])
            .await?;
        if let Ok(top) = crate::spawn::git(
            Path::new(cwd),
            &["rev-parse", "--path-format=absolute", "--show-toplevel"],
        )
        .await
        {
            let top = top.trim().to_string();
            if !top.is_empty() {
                self.ok(["set-option", "-w", "-t", win, OPT_WORKTREE, top.as_str()])
                    .await?;
            }
        }
        if focus {
            let _ = self.ok(["select-window", "-t", win]).await;
        }
        Ok(json!({
            "type": "workspace_created",
            "root_pane": { "pane_id": pane },
            "workspace": { "workspace_id": win },
        }))
    }

    /// Polls `agent.get` until its status is one of `until` or `timeout_ms` passes.
    async fn agent_wait(&self, target: &str, until: &[String], timeout_ms: u64) -> Result<Value> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
        loop {
            if let Ok(row) = self.resolve(target).await {
                let t = crate::kill::table().unwrap_or_default();
                if let Some(s) = self.status_of(&row, &t).await
                    && until.iter().any(|u| u == s)
                {
                    return Ok(json!({ "agent": { "agent_status": s } }));
                }
            }
            if tokio::time::Instant::now() >= deadline {
                bail!("timeout: {target} never reached {}", until.join(" or "));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// `agent.start`: the pane is a shell or the request is `agent_pane_busy`; the program's
    /// command line is typed in one literal submission and the agent is up when its process
    /// shows under the pane's.
    async fn agent_start(&self, params: &Value) -> Result<Value> {
        let target = params["pane_id"].as_str().unwrap_or_default();
        let name = params["name"].as_str().unwrap_or_default();
        let kind = params["kind"].as_str().unwrap_or_default();
        let row = self.resolve(target).await?;
        let t = crate::kill::table().unwrap_or_default();
        if agent_in(&t, row.pid).is_some() || !SHELLS.contains(&row.command.as_str()) {
            bail!("agent_pane_busy: {target} runs {}", row.command);
        }
        self.ok(["set-option", "-p", "-t", &row.id, OPT_NAME, name])
            .await?;
        self.ok(["set-option", "-p", "-t", &row.id, OPT_KIND, kind])
            .await?;
        let line = std::iter::once_with(|| kind.to_string())
            .chain(
                params["args"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|a| a.as_str().map(str::to_string)),
            )
            .map(|a| crate::rotate::sh_quote(&a))
            .collect::<Vec<_>>()
            .join(" ");
        self.type_text(&row.id, &line).await?;
        self.send_keys(&row.id, &["enter".to_string()]).await?;
        let timeout_ms = params["timeout_ms"].as_u64().unwrap_or(30_000);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let t = crate::kill::table().unwrap_or_default();
            if agent_in(&t, row.pid).is_some() {
                return Ok(json!({ "type": "agent_info", "agent": self.agent_of(&row, &t).await }));
            }
            if tokio::time::Instant::now() >= deadline {
                bail!("agent.start: {kind} never came up in {target}");
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// The worktree `worktree.create` makes and opens a window on: `git worktree add` under
    /// the fleet's worktree root, then `workspace.create`'s own answer carrying the path.
    async fn worktree_create(&self, params: &Value) -> Result<Value> {
        let cwd = params["cwd"].as_str().unwrap_or_default();
        let branch = params["branch"].as_str().unwrap_or_default();
        let base = params["base"].as_str().unwrap_or("HEAD");
        let label = params["label"].as_str().unwrap_or_default();
        let root =
            crate::scan::herdr_worktrees().context("no worktree root for the tmux backend")?;
        let repo = Path::new(cwd)
            .file_name()
            .map(|r| r.to_string_lossy().into_owned())
            .unwrap_or_else(|| "repo".into());
        let path = root.join(repo).join(branch.replace('/', "-"));
        std::fs::create_dir_all(path.parent().unwrap())
            .with_context(|| format!("create {}", path.display()))?;
        crate::spawn::git(
            Path::new(cwd),
            &[
                "worktree",
                "add",
                &path.to_string_lossy(),
                "-b",
                branch,
                base,
            ],
        )
        .await?;
        // The create is two ops: an opened window must not survive a worktree that failed, so
        // the window comes after `git`; a git failure leaves no window behind.
        match self
            .workspace_create(
                &path.to_string_lossy(),
                label,
                params["focus"].as_bool().unwrap_or(false),
            )
            .await
        {
            Ok(mut res) => {
                res["type"] = json!("worktree_created");
                res["workspace"]["worktree"] = json!({ "checkout_path": path });
                res["worktree"] = json!({ "path": path });
                Ok(res)
            }
            Err(e) => {
                let _ = crate::spawn::git(
                    Path::new(cwd),
                    &["worktree", "remove", "--force", &path.to_string_lossy()],
                )
                .await;
                Err(e)
            }
        }
    }

    /// `worktree.list`: `git worktree list` with the open fleet window (and the label it
    /// shows) resolved from `@fleet_worktree`, else a pane sitting inside the tree.
    async fn worktree_list(&self, params: &Value) -> Result<Value> {
        let cwd = params["cwd"].as_str().unwrap_or_default();
        let list = crate::spawn::git(Path::new(cwd), &["worktree", "list", "--porcelain"]).await?;
        let windows = self.windows().await.unwrap_or_default();
        let panes = self.panes().await.unwrap_or_default();
        let mut worktrees = Vec::new();
        for (path, _head, branch) in crate::scan::parse_worktrees(&list) {
            let open = windows.iter().find(|(_, w)| w.fleet && w.worktree == path);
            let open = open.or_else(|| {
                windows.iter().find(|(id, w)| {
                    w.fleet
                        && panes
                            .iter()
                            .any(|p| &p.window == *id && p.cwd.starts_with(&path))
                })
            });
            worktrees.push(json!({
                "path": path,
                "branch": branch,
                "label": open.map(|(_, w)| w.name.clone()),
                "open_workspace_id": open.map(|(id, _)| id.clone()),
            }));
        }
        Ok(json!({ "worktrees": worktrees }))
    }

    /// `worktree.remove`: the worktree's window closes and the tree goes. A `workspace_id`
    /// the server no longer has is already gone — the pane's close dies with the window, so
    /// this is the idempotent half of an undo sequence.
    async fn worktree_remove(&self, params: &Value) -> Result<Value> {
        let ws = params["workspace_id"].as_str().unwrap_or_default();
        let windows = self.windows().await?;
        let Some(w) = windows.get(ws) else {
            return Ok(json!({}));
        };
        if !w.fleet {
            bail!("workspace_refused: {ws} is not a fleet window");
        }
        let path = match w.worktree.is_empty() {
            false => Some(w.worktree.clone()),
            true => self
                .panes()
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|p| p.window == ws)
                .map(|p| p.cwd),
        };
        self.ok(["kill-window", "-t", ws]).await?;
        if let Some(path) = path {
            // `git worktree remove` runs in the main checkout: the worktree is going away.
            let common = crate::spawn::git(
                Path::new(&path),
                &["rev-parse", "--path-format=absolute", "--git-common-dir"],
            )
            .await;
            if let Ok(common) = common
                && let Some(main) = Path::new(common.trim()).parent()
            {
                let mut args = vec!["worktree", "remove"];
                if params["force"].as_bool().unwrap_or(false) {
                    args.push("--force");
                }
                args.push(&path);
                let _ = crate::spawn::git(main, &args).await;
            }
        }
        Ok(json!({}))
    }

    /// The pane's window is one the fleet made (`@fleet`); closing anything else refuses, as
    /// does closing a pane herdr would refuse — the fleet never kills a pane it does not own.
    async fn fleet_window(&self, pane: &str) -> Result<String> {
        let win = self
            .out(["display-message", "-p", "-t", pane, "#{window_id}"])
            .await
            .with_context(|| format!("pane_not_found: {pane}"))?;
        let win = win.trim().to_string();
        let fleet = self
            .out(["show-options", "-w", "-q", "-v", "-t", &win, OPT_FLEET])
            .await
            .unwrap_or_default();
        if fleet.trim() != "1" {
            bail!("pane_refused: {pane} is not in a fleet window");
        }
        Ok(win)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        match method {
            // Presence: the session answering is the whole contract — the protocol number is
            // the seam's own version, which both backends speak.
            "ping" => {
                self.ensure_session(Path::new("/")).await?;
                Ok(json!({ "protocol": crate::host::HERDR_PROTOCOL }))
            }
            "agent.list" => {
                let panes = self.panes().await?;
                let t = crate::kill::table().unwrap_or_default();
                let mut agents = Vec::with_capacity(panes.len());
                for row in &panes {
                    agents.push(self.agent_of(row, &t).await);
                }
                Ok(json!({ "agents": agents }))
            }
            "agent.get" => {
                let row = self
                    .resolve(params["target"].as_str().unwrap_or_default())
                    .await?;
                let t = crate::kill::table().unwrap_or_default();
                Ok(json!({ "type": "agent_info", "agent": self.agent_of(&row, &t).await }))
            }
            "agent.rename" => {
                let row = self
                    .resolve(params["target"].as_str().unwrap_or_default())
                    .await?;
                let name = params["name"].as_str().unwrap_or_default();
                // Only the pane's name option: the window's name stays the spawn's label —
                // `worktree.list` reports it and a keep proof matches it against `wants`.
                self.ok(["set-option", "-p", "-t", &row.id, OPT_NAME, name])
                    .await?;
                Ok(json!({}))
            }
            "agent.focus" => {
                let row = self
                    .resolve(params["target"].as_str().unwrap_or_default())
                    .await?;
                self.ok(["select-window", "-t", &row.window]).await?;
                self.ok(["select-pane", "-t", &row.id]).await?;
                Ok(json!({}))
            }
            "agent.start" => self.agent_start(&params).await,
            "agent.prompt" => {
                let row = self
                    .resolve(params["target"].as_str().unwrap_or_default())
                    .await?;
                self.type_text(&row.id, params["text"].as_str().unwrap_or_default())
                    .await?;
                self.send_keys(&row.id, &["enter".to_string()]).await?;
                if let Some(wait) = params["wait"].as_object() {
                    let until: Vec<String> = wait["until"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|u| u.as_str().map(str::to_string))
                        .collect();
                    self.agent_wait(
                        &row.id,
                        &until,
                        wait["timeout_ms"].as_u64().unwrap_or(30_000),
                    )
                    .await?;
                }
                Ok(json!({}))
            }
            "agent.send_keys" => {
                let row = self
                    .resolve(params["target"].as_str().unwrap_or_default())
                    .await?;
                let keys: Vec<String> = params["keys"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect();
                self.send_keys(&row.id, &keys).await?;
                Ok(json!({}))
            }
            "pane.send_keys" => {
                let keys: Vec<String> = params["keys"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect();
                self.send_keys(params["pane_id"].as_str().unwrap_or_default(), &keys)
                    .await?;
                Ok(json!({}))
            }
            "pane.send_input" => {
                let pane = params["pane_id"].as_str().unwrap_or_default();
                self.type_text(pane, params["text"].as_str().unwrap_or_default())
                    .await?;
                let keys: Vec<String> = params["keys"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect();
                self.send_keys(pane, &keys).await?;
                Ok(json!({}))
            }
            "agent.wait" => {
                let until: Vec<String> = params["until"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|u| u.as_str().map(str::to_string))
                    .collect();
                self.agent_wait(
                    params["target"].as_str().unwrap_or_default(),
                    &until,
                    params["timeout_ms"].as_u64().unwrap_or(30_000),
                )
                .await
            }
            "agent.read" | "pane.read" => {
                let pane = if method == "agent.read" {
                    self.resolve(params["target"].as_str().unwrap_or_default())
                        .await?
                        .id
                } else {
                    params["pane_id"].as_str().unwrap_or_default().to_string()
                };
                let text = self
                    .capture(
                        &pane,
                        params["source"].as_str().unwrap_or("visible"),
                        params["lines"].as_i64(),
                    )
                    .await?;
                let kind = if method == "agent.read" {
                    "agent_read"
                } else {
                    "pane_read"
                };
                Ok(json!({ "type": kind, "read": { "text": text } }))
            }
            "pane.wait_for_output" => {
                let pane = params["pane_id"].as_str().unwrap_or_default().to_string();
                let want = params["match"]["value"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let source = params["source"].as_str().unwrap_or("visible").to_string();
                let lines = params["lines"].as_i64();
                let deadline = tokio::time::Instant::now()
                    + Duration::from_millis(params["timeout_ms"].as_u64().unwrap_or(30_000).max(1));
                loop {
                    if self
                        .capture(&pane, &source, lines)
                        .await
                        .is_ok_and(|t| t.contains(&want))
                    {
                        return Ok(json!({}));
                    }
                    if tokio::time::Instant::now() >= deadline {
                        bail!("timeout: {pane} never showed {want:?}");
                    }
                    tokio::time::sleep(POLL).await;
                }
            }
            "pane.process_info" => {
                let row = self
                    .resolve(params["pane_id"].as_str().unwrap_or_default())
                    .await?;
                // tmux reports no foreground pgrp: at a shell it is the shell's own; with a
                // program up it is the fg child's pid — a job's leader — which is what
                // `shell_pid == foreground_process_group_id` asks either way.
                let fg = if SHELLS.contains(&row.command.as_str()) {
                    row.pid
                } else {
                    crate::kill::table()
                        .unwrap_or_default()
                        .iter()
                        .find(|(_, p)| p.ppid == row.pid && p.name == row.command)
                        .map(|(pid, _)| *pid)
                        .unwrap_or(row.pid)
                };
                Ok(json!({
                    "type": "pane_process_info",
                    "process_info": {
                        "shell_pid": row.pid,
                        "foreground_process_group_id": fg,
                        "cwd": row.cwd,
                    },
                }))
            }
            "pane.close" => {
                let pane = params["pane_id"].as_str().unwrap_or_default();
                self.fleet_window(pane).await?;
                self.ok(["kill-pane", "-t", pane]).await?;
                Ok(json!({}))
            }
            "workspace.create" => {
                self.workspace_create(
                    params["cwd"].as_str().unwrap_or("/"),
                    params["label"].as_str().unwrap_or_default(),
                    params["focus"].as_bool().unwrap_or(false),
                )
                .await
            }
            "workspace.close" => {
                let ws = params["workspace_id"].as_str().unwrap_or_default();
                match self.windows().await?.get(ws) {
                    Some(w) if w.fleet => {
                        self.ok(["kill-window", "-t", ws]).await?;
                    }
                    Some(_) => bail!("workspace_refused: {ws} is not a fleet window"),
                    None => {}
                }
                Ok(json!({}))
            }
            "worktree.create" => self.worktree_create(&params).await,
            "worktree.list" => self.worktree_list(&params).await,
            "worktree.remove" => self.worktree_remove(&params).await,
            "events.subscribe" => bail!("unknown_method: tmux has no event subscription"),
            _ => bail!("unknown_method: {method}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn tmux_creates_reads_and_closes_only_its_own_pane() {
        if std::process::Command::new("tmux")
            .arg("-V")
            .output()
            .is_err()
        {
            eprintln!("tmux unavailable");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("tmux.sock");
        let run = |args: &[&str]| {
            let output = std::process::Command::new("tmux")
                .args(["-f", "/dev/null", "-S", socket.to_str().unwrap()])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        let operator = run(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{pane_id}",
            "-s",
            "fleet",
            "cat",
        ]);
        let backend = Backend::Tmux(Tmux {
            session: "fleet".into(),
            socket: Some(socket.clone()),
        });
        let result = async {
            let made = backend
                .call(
                    "workspace.create",
                    json!({
                        "cwd": dir.path(), "label": "worker", "focus": false
                    }),
                )
                .await
                .unwrap();
            let pane = made["root_pane"]["pane_id"].as_str().unwrap();
            let win = made["workspace"]["workspace_id"]
                .as_str()
                .unwrap()
                .to_string();
            assert_ne!(pane, operator.trim());
            // A name resolves an agent the way herdr's does.
            backend
                .call("agent.rename", json!({"target": pane, "name": "worker"}))
                .await
                .unwrap();
            let got = backend
                .call("agent.get", json!({"target": "worker"}))
                .await
                .unwrap();
            assert_eq!(got["agent"]["pane_id"], pane);
            assert_eq!(got["agent"]["name"], "worker");
            assert!(
                backend
                    .call("agent.get", json!({"target": "nobody"}))
                    .await
                    .is_err()
            );
            let listed = backend.call("agent.list", json!({})).await.unwrap();
            let ids: Vec<_> = listed["agents"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|a| a["pane_id"].as_str())
                .collect();
            assert!(ids.contains(&pane) && ids.contains(&operator.trim()));
            backend.call("pane.send_input", json!({
                "pane_id": pane, "text": "printf '%s\\n' fleet-$((20+22))", "keys": ["enter"]
            })).await.unwrap();
            backend
                .call(
                    "pane.wait_for_output",
                    json!({
                        "pane_id": pane, "match": {"value": "fleet-42"}, "timeout_ms": 4000
                    }),
                )
                .await
                .unwrap();
            let read = backend
                .call("pane.read", json!({"pane_id": pane}))
                .await
                .unwrap();
            assert!(read["read"]["text"].as_str().unwrap().contains("fleet-42"));
            let info = backend
                .call("pane.process_info", json!({"pane_id": pane}))
                .await
                .unwrap();
            assert!(info["process_info"]["shell_pid"].as_i64().unwrap() > 0);
            // An agent program under the pane is detected: a copy of bash named `claude`
            // gives `comm` its name, and `& wait` defeats the `-c` exec optimisation so the
            // agent stays the pane's child.
            let bash = std::process::Command::new("sh")
                .args(["-c", "command -v bash"])
                .output()
                .unwrap();
            let bash = String::from_utf8(bash.stdout).unwrap().trim().to_string();
            std::fs::copy(&bash, dir.path().join("claude")).unwrap();
            let fake = dir.path().join("claude").to_string_lossy().into_owned();
            let started = backend
                .call(
                    "agent.start",
                    json!({
                        "pane_id": pane, "name": "worker", "kind": fake,
                        "args": ["-c", "sleep 30 & wait"], "timeout_ms": 5000
                    }),
                )
                .await
                .unwrap();
            assert_eq!(started["agent"]["agent"], "claude");
            assert_eq!(
                backend
                    .call("agent.get", json!({"target": "worker"}))
                    .await
                    .unwrap()["agent"]["agent"],
                "claude"
            );
            // A busy pane refuses a second start; the screen's verdict answers `agent.wait`.
            assert!(backend.call("agent.start", json!({
                "pane_id": pane, "name": "w2", "kind": "sleep", "args": ["1"], "timeout_ms": 1000
            })).await.is_err());
            backend.call("agent.wait", json!({
                "target": "worker", "until": ["idle", "working", "unknown"], "timeout_ms": 2000
            })).await.unwrap();
            backend
                .call(
                    "agent.send_keys",
                    json!({"target": "worker", "keys": ["ctrl+c"]}),
                )
                .await
                .unwrap();
            backend
                .call("agent.focus", json!({"target": "worker"}))
                .await
                .unwrap();
            backend
                .call("workspace.close", json!({"workspace_id": win}))
                .await
                .unwrap();
            assert!(
                backend
                    .call("pane.close", json!({"pane_id": operator.trim()}))
                    .await
                    .is_err()
            );
            assert_eq!(
                run(&["list-panes", "-s", "-t", "fleet", "-F", "#{pane_id}"]),
                operator
            );
        };
        // The isolated server exits when its last pane closes.
        result.await;
        run(&["send-keys", "-t", operator.trim(), "C-d"]);
    }

    #[test]
    fn key_names_cover_the_ones_the_fleet_sends() {
        for (from, want) in [
            ("enter", "Enter"),
            ("escape", "Escape"),
            ("ctrl+c", "C-c"),
            ("ctrl+d", "C-d"),
            ("tab", "Tab"),
        ] {
            assert_eq!(key_name(from).unwrap(), want);
        }
        assert!(key_name("definitely-not-a-key").is_err());
    }

    #[test]
    fn fleet_toml_selects_the_backend() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        // Default: herdr, and it wants a socket.
        assert!(matches!(
            Backend::configured(None, "s", Some("/h".into())).unwrap(),
            Backend::Herdr(_)
        ));
        assert!(Backend::configured(None, "s", None).is_err());
        std::fs::write(d.join("fleet.toml"), "[pane]\nbackend = \"tmux\"\n").unwrap();
        assert!(matches!(
            Backend::configured(Some(d), "s", None).unwrap(),
            Backend::Tmux(_)
        ));
        std::fs::write(
            d.join("fleet.toml"),
            "[pane]\nbackend = \"tmux\"\nsocket = \"/tmp/s.sock\"\n",
        )
        .unwrap();
        let Backend::Tmux(t) = Backend::configured(Some(d), "s", None).unwrap() else {
            panic!()
        };
        assert_eq!(t.socket.as_deref(), Some(Path::new("/tmp/s.sock")));
        assert_eq!(t.session, "s");
        std::fs::write(d.join("fleet.toml"), "[pane]\nbackend = \"herdr\"\n").unwrap();
        assert!(matches!(
            Backend::configured(Some(d), "s", Some("/h".into())).unwrap(),
            Backend::Herdr(_)
        ));
    }
}
