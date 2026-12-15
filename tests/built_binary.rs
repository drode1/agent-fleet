//! The built `agent-fleet` binary, run as the hub's follow check runs it.

use std::path::Path;
use std::process::{Command, Output};

fn run(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_agent-fleet"))
        .args(args)
        .env("HOME", home)
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env_remove("AGENT_FLEET_INSTANCE")
        .output()
        .unwrap()
}

fn git_head() -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// A hub log with `rows` events: (id, type, json).
fn log(path: &Path, rows: &[(&str, &str, &str)]) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
         type TEXT NOT NULL, json TEXT NOT NULL, at INTEGER);
         CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
    )
    .unwrap();
    for (id, ty, json) in rows {
        conn.execute(
            "INSERT INTO events (id, type, json) VALUES (?1, ?2, ?3)",
            [id, ty, json],
        )
        .unwrap();
    }
}

#[test]
fn version_names_the_commit_the_binary_was_built_from() {
    let home = tempfile::tempdir().unwrap();
    let out = run(home.path(), &["--version"]);
    assert!(out.status.success());
    let says = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let words: Vec<&str> = says.split_whitespace().collect();
    assert_eq!(words[0], "agent-fleet", "{says}");
    assert_eq!(words[1], env!("CARGO_PKG_VERSION"), "{says}");
    match git_head() {
        // Built in a checkout: the last word is the commit the hub's follow check reads.
        Some(_) => {
            assert_eq!(words.len(), 3, "{says}");
            assert_eq!(words[2].len(), 40, "{says}");
            assert!(words[2].chars().all(|c| c.is_ascii_hexdigit()), "{says}");
        }
        None => assert_eq!(words.len(), 2, "no git: no commit: {says}"),
    }
}

#[test]
fn hub_check_passes_a_log_it_can_fold_and_fails_one_it_cannot_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("hub.db");
    log(&db, &[]);
    let before = std::fs::read(&db).unwrap();
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", db.to_str().unwrap()],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok: 0 events");
    assert_eq!(
        std::fs::read(&db).unwrap(),
        before,
        "read-only: the log is untouched"
    );

    // An event of a type this binary does not know: the hub would refuse to start.
    let future = r#"{"id":"01J0000000000000000000000A","v":1,"type":"future.thing","ts":"2026-11-16T12:00:00Z","actor":{"kind":"agent","id":"agent:h/s/a"},"project":"p","data":{}}"#;
    let bad = dir.path().join("bad.db");
    log(
        &bad,
        &[("01J0000000000000000000000A", "future.thing", future)],
    );
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", bad.to_str().unwrap()],
    );
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("cannot read"), "{err}");

    // No log: not created.
    let none = dir.path().join("none.db");
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", none.to_str().unwrap()],
    );
    assert!(!out.status.success());
    assert!(!none.exists(), "a check never creates the log");
}

const TASK: &str = r#"{"id":"01J0000000000000000000000B","v":1,"type":"task.created","ts":"2026-11-16T12:00:00Z","actor":{"kind":"agent","id":"agent:h/s/a"},"project":"p","task":"task:p/1","data":{"title":"t"}}"#;

#[test]
fn hub_check_reads_a_log_a_live_hub_holds_open_in_wal_mode() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("hub.db");
    // As the hub keeps it: WAL, a connection open, the event still in the -wal file.
    let live = rusqlite::Connection::open(&db).unwrap();
    live.pragma_update(None, "journal_mode", "WAL").unwrap();
    live.execute_batch(
        "CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
         type TEXT NOT NULL, json TEXT NOT NULL, at INTEGER);
         CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
    )
    .unwrap();
    live.execute(
        "INSERT INTO events (id, type, json) VALUES (?1, 'task.created', ?2)",
        ["01J0000000000000000000000B", TASK],
    )
    .unwrap();
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", db.to_str().unwrap()],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok: 1 events");
    drop(live);
}

#[test]
fn hub_check_reads_a_log_from_a_build_before_the_at_column_and_refuses_garbage() {
    let dir = tempfile::tempdir().unwrap();
    let old = dir.path().join("old.db");
    let conn = rusqlite::Connection::open(&old).unwrap();
    conn.execute_batch(
        "CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
         type TEXT NOT NULL, json TEXT NOT NULL);",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO events (id, type, json) VALUES (?1, 'task.created', ?2)",
        ["01J0000000000000000000000B", TASK],
    )
    .unwrap();
    drop(conn);
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", old.to_str().unwrap()],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok: 1 events");

    let junk = dir.path().join("junk.db");
    std::fs::write(
        &junk,
        "this is not a database, but it is long enough to be read as one ".repeat(40),
    )
    .unwrap();
    let out = run(
        dir.path(),
        &["hub", "--check", "--db", junk.to_str().unwrap()],
    );
    assert!(!out.status.success());
    assert!(!String::from_utf8_lossy(&out.stderr).trim().is_empty());
}

#[test]
fn coordinator_claude_execs_claude_with_the_prompt_and_refuses_unknown_programs() {
    let home = tempfile::tempdir().unwrap();
    let bin = home.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let fake = bin.join("claude");
    let dump = home.path().join("argv");
    write_script(
        &fake,
        &format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > {}\n", dump.display()),
    );
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let go = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agent-fleet"))
            .args(args)
            .env("HOME", home.path())
            .env("XDG_DATA_HOME", home.path().join("data"))
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .env("PATH", &path)
            .env_remove("AGENT_FLEET_INSTANCE")
            .env_remove("AGENT_FLEET_CONFIG_DIR")
            .output()
            .unwrap()
    };
    assert!(go(&["init"]).status.success());
    assert!(go(&["coordinator", "claude"]).status.success());
    let argv = std::fs::read_to_string(&dump).unwrap();
    let mut lines = argv.lines();
    // The session is named `coordinator` (#466).
    assert_eq!(lines.next(), Some("--name"), "{argv}");
    assert_eq!(lines.next(), Some("coordinator"), "{argv}");
    assert_eq!(lines.next(), Some("--append-system-prompt-file"), "{argv}");
    let prompt = std::fs::read_to_string(lines.next().unwrap()).unwrap();
    assert!(prompt.contains("name: coordinator") && prompt.contains("root-coordinator"));
    assert_eq!(
        lines.count(),
        1,
        "one line of opening after the file: {argv}"
    );
    let out = go(&["coordinator", "codex"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not supported"));
    assert!(!go(&["coordinator", "--pane", "p1"]).status.success());
}

#[test]
fn coordinator_omp_execs_with_the_layered_prompt_as_one_argument_and_no_claude_flags() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    write_script(&dir.join("omp"), "#!/bin/sh\nprintf '%s\\000' \"$@\"\n");
    let go = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agent-fleet"))
            .args(args)
            .env("HOME", dir)
            .env("AGENT_FLEET_CONFIG_DIR", dir)
            .env("PATH", dir)
            .env_remove("AGENT_FLEET_INSTANCE")
            .output()
            .unwrap()
    };
    let init = go(&["init"]);
    assert!(init.status.success(), "{init:?}");
    let config = dir.join("fleet.toml");
    let src = std::fs::read_to_string(&config).unwrap();
    let fleet: toml::Table = toml::from_str(&src).unwrap();
    assert_eq!(fleet["profiles"]["omp"]["kind"].as_str(), Some("omp"));
    assert_eq!(fleet["profiles"].as_table().unwrap().len(), 1);
    std::fs::write(&config, format!("{src}\n[coordinator]\nmodel = \"opus\"\n")).unwrap();
    std::fs::write(dir.join("coordinator.md"), "First line\n`quoted` '$HOME'").unwrap();
    let printed = go(&["coordinator"]);
    assert!(printed.status.success(), "{printed:?}");
    let prompt = String::from_utf8(printed.stdout).unwrap();
    assert!(prompt.contains("Connected repositories"));
    let out = go(&["coordinator", "omp"]);
    assert!(out.status.success(), "{out:?}");
    let argv = String::from_utf8(out.stdout).unwrap();
    let mut args = argv.split_terminator('\0');
    assert_eq!(args.next(), Some("--append-system-prompt"));
    assert_eq!(args.next(), Some(prompt.as_str()));
    let opening = args.next().unwrap();
    assert!(opening.contains("agent-fleet role me root-coordinator"));
    assert!(opening.contains("agent-fleet repo ls"));
    assert_eq!(args.next(), None);
    assert!(!dir.join("coordinator-prompt.md").exists());

    let refused = go(&["coordinator", "omp", "--pane", "p1"]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--pane is not supported"));
}

/// One HTTP exchange with the hub: (status line, body).
fn http(addr: &str, method: &str, token: &str, body: &str) -> (String, String) {
    use std::io::{Read, Write};
    let path = if method == "GET" { "state" } else { "events" };
    let mut c = std::net::TcpStream::connect(addr).unwrap();
    write!(
        c,
        "{method} /{path} HTTP/1.1\r\nhost: {addr}\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut res = String::new();
    c.read_to_string(&mut res).unwrap();
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    (head.lines().next().unwrap().into(), body.into())
}

/// A retire on the agent's own host, by a CLI holding an agent-scoped token: the log gets the
/// request from the agent and the result from the host, which alone may write it (#546).
#[test]
fn a_local_retire_with_an_agent_token_is_asked_and_answered_through_the_hub() {
    local_retire(true);
}

/// The host is down: nothing is asked and the CLI says how to restart it, at once.
#[test]
fn a_retire_on_a_host_not_heard_from_fails_at_once() {
    local_retire(false);
}

fn local_retire(host_heard: bool) {
    use std::time::{Duration, Instant};
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let home = tempfile::tempdir().unwrap();
    let h = home.path();
    let agent = "agent:h/s/t-1";
    // Dated now: a fresh host.health ages a month-old spawn record out of the fold.
    let now = chrono::Utc::now().to_rfc3339();
    let row = |id: &str, ty: &str, actor: &str, data: &str, re: &str| {
        format!(
            r#"{{"id":"{id}","v":1,"type":"{ty}","ts":"{now}","actor":{{"kind":"{}","id":"{actor}"}},"project":"p",{re}"data":{data}}}"#,
            actor.split(':').next().unwrap()
        )
    };
    let (req, res) = ("01J0000000000000000000000C", "01J0000000000000000000000D");
    let spawn = row(
        req,
        "spawn.requested",
        "agent:h/s/me",
        &format!(
            r#"{{"name":"t-1","agent":"{agent}","host":"h","session":"s","repo":"o/r","branch":"b","profile":"p","brief":"x","why":"t"}}"#
        ),
        "",
    );
    let spawned = row(
        res,
        "spawn.result",
        "host:h",
        &format!(r#"{{"agent":"{agent}","ok":true}}"#),
        &format!(r#""re":"{req}","#),
    );
    let db = h.join("hub.db");
    log(
        &db,
        &[
            (req, "spawn.requested", &spawn),
            (res, "spawn.result", &spawned),
        ],
    );
    if host_heard {
        let health = row(
            "01J0000000000000000000000F",
            "host.health",
            "host:h",
            r#"{"host":"h","disk_free":1,"disk_total":1,"agents":1}"#,
            "",
        );
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO events (id, type, json) VALUES (?1, 'host.health', ?2)",
            ["01J0000000000000000000000F", &health],
        )
        .unwrap();
    }
    let token = h.join("agent-token");
    let minted = run(
        h,
        &["mint-token", "agent:h", "--out", token.to_str().unwrap()],
    );
    assert!(minted.status.success(), "{minted:?}");
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let spawn_bin = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agent-fleet"))
            .args(args)
            .env("HOME", h)
            .env("XDG_DATA_HOME", h.join("data"))
            .env("XDG_CONFIG_HOME", h.join("config"))
            .env_remove("AGENT_FLEET_INSTANCE")
            .env_remove("AGENT_FLEET_HOME")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let host_token = h.join("host-token");
    let _hub = Kill(spawn_bin(&[
        "--token-file",
        host_token.to_str().unwrap(),
        "hub",
        "--listen",
        &addr,
        "--db",
        db.to_str().unwrap(),
    ]));
    let until = Instant::now() + Duration::from_secs(30);
    while std::net::TcpStream::connect(&addr).is_err() {
        assert!(Instant::now() < until, "the hub did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let shared = std::fs::read_to_string(&host_token).unwrap();
    let mut cli = spawn_bin(&[
        "--hub",
        &format!("http://{addr}"),
        "--token-file",
        token.to_str().unwrap(),
        "--host-name",
        "h",
        "--as",
        "agent:h/s/me",
        "retire",
        "t-1",
    ]);
    if !host_heard {
        let out = cli.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{err}");
        assert!(err.contains("agent-fleet host"), "{err}");
        assert!(Instant::now() < until, "it waited");
        let state = http(&addr, "GET", shared.trim(), "").1;
        let state: serde_json::Value = serde_json::from_str(&state).unwrap();
        let none = state["retires"].as_object().is_none_or(|r| r.is_empty());
        assert!(none, "{state}");
        return;
    }
    let id = loop {
        if Instant::now() >= until || cli.try_wait().unwrap().is_some() {
            let _ = cli.kill();
            let out = cli.wait_with_output().unwrap();
            panic!(
                "no retire.requested: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let state = http(&addr, "GET", shared.trim(), "").1;
        let state: serde_json::Value = serde_json::from_str(&state).unwrap();
        let found = state["retires"].as_object().and_then(|r| r.keys().next());
        if let Some(id) = found {
            break id.clone();
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let answer = row(
        "01J0000000000000000000000E",
        "retire.result",
        "host:h",
        &format!(r#"{{"agent":"{agent}","ok":true,"outcome":"retired","text":"retired by h"}}"#),
        &format!(r#""re":"{id}","#),
    );
    let posted = http(&addr, "POST", shared.trim(), &answer);
    assert!(posted.0.contains("200"), "{posted:?}");
    let out = cli.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("retired by h"));
}

/// Writes an executable script from a child process: a write descriptor held here would be
/// inherited by a child another test thread forks, and running the script then fails with
/// "Text file busy".
fn write_script(path: &std::path::Path, body: &str) {
    let ok = std::process::Command::new("sh")
        .args([
            "-c",
            "printf %s \"$1\" > \"$2\" && chmod 755 \"$2\"",
            "sh",
            body,
        ])
        .arg(path)
        .status()
        .unwrap()
        .success();
    assert!(ok, "write {}", path.display());
}
