//! `agent-fleet dev clean` over two connected throwaway repositories and a fake `gh`.

use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

struct Kill(Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct DevCleanup {
    dir: std::path::PathBuf,
    home: std::path::PathBuf,
    config: std::path::PathBuf,
    claims: std::path::PathBuf,
    binary: std::path::PathBuf,
}
impl Drop for DevCleanup {
    fn drop(&mut self) {
        let _ = Command::new(&self.binary)
            .args(["--hub", "http://127.0.0.1:1", "dev", "down", "--release"])
            .current_dir(&self.dir)
            .env("AGENT_FLEET_HOME", &self.home)
            .env("AGENT_FLEET_CONFIG_DIR", &self.config)
            .env("AGENT_FLEET_DEV_SHARED", &self.claims)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// Controlled V2 transport: one archived session is still actively using its tree.
async fn v2(
    occupied: &Path,
) -> (
    String,
    tokio::task::JoinHandle<()>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    use axum::{Json, Router, routing::get};
    use serde_json::json;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let lists = Arc::new(AtomicUsize::new(0));
    let counted = lists.clone();
    let directory = occupied
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let app = Router::new()
        .route(
            "/api/info",
            get(|| async {
                Json(json!({"version":"test-v2","pid":1,"urls":[],"paths":{"tmp":"/tmp"}}))
            }),
        )
        .route(
            "/api/session",
            get(move || {
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"data":[{"id":"ses_occupied","title":"foreign","location":{"directory":directory},"time":{"archived":1}}],"cursor":{}}))
                }
            }),
        )
        .route(
            "/api/session/active",
            get(|| async { Json(json!({"data":{"ses_occupied":{}}})) }),
        )
        .route("/api/session/{id}/permission", get(|| async { Json(json!({"data":[]})) }))
        .route("/api/session/{id}/form", get(|| async { Json(json!({"data":[]})) }))
        .route(
            "/api/event",
            get(|| async {
                (
                    [("content-type", "text/event-stream")],
                    r#"data: {"type":"server.connected"}

"#,
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, server, lists)
}

async fn post(
    client: &reqwest::Client,
    hub: &str,
    token: &str,
    ty: &str,
    actor: &str,
    data: serde_json::Value,
    re: Option<&str>,
) -> String {
    let id = ulid::Ulid::new().to_string();
    let mut event = serde_json::json!({
        "id": id, "v": 1, "ts": chrono::Utc::now().to_rfc3339(),
        "actor": {"kind": actor.split(':').next().unwrap(), "id": actor},
        "project": "default", "type": ty, "data": data
    });
    if let Some(re) = re {
        event["re"] = re.into();
    }
    let response = client
        .post(format!("{hub}/events"))
        .bearer_auth(token)
        .json(&event)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{ty}: {status} {text}");
    id
}

async fn prove_creation(
    client: &reqwest::Client,
    hub: &str,
    token: &str,
    wt: &Path,
    name: &str,
    repo: &str,
) {
    let id = format!("agent:h/s/{name}");
    let gitdir = git(wt, &["rev-parse", "--absolute-git-dir"]);
    std::fs::write(Path::new(&gitdir).join("agent-fleet"), &id).unwrap();
    let req = post(
        client,
        hub,
        token,
        "spawn.requested",
        "agent:h/s/lead",
        serde_json::json!({"name":name,"agent":id,"host":"h","session":"s","repo":repo,
            "branch":name,"profile":"p","brief":"test","why":"test"}),
        None,
    )
    .await;
    post(
        client,
        hub,
        token,
        "spawn.result",
        "host:h",
        serde_json::json!({"agent":id,"ok":true,"worktree":wt.canonicalize().unwrap()}),
        Some(&req),
    )
    .await;
    let up = post(client, hub, token, "agent.up", "host:h",
        serde_json::json!({"agent":id,"host":"h","kind":"opencode","state":"idle","pane":format!("ses_{name}")}), None).await;
    post(
        client,
        hub,
        token,
        "agent.down",
        "host:h",
        serde_json::json!({"agent":id,"session":up,"reason":"finished"}),
        None,
    )
    .await;
}

fn ok(out: Output, what: &str) -> String {
    assert!(
        out.status.success(),
        "{what}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    ok(out, &format!("git {args:?}")).trim().to_string()
}

/// A clone of a new bare origin at `<t>/<name>`, with one commit on `main`, pushed.
fn repo(t: &Path, name: &str) -> std::path::PathBuf {
    let (origin, repo) = (t.join(format!("{name}.git")), t.join(name));
    git(
        t,
        &[
            "init",
            "-q",
            "--bare",
            "-b",
            "main",
            origin.to_str().unwrap(),
        ],
    );
    git(
        t,
        &[
            "clone",
            "-q",
            origin.to_str().unwrap(),
            repo.to_str().unwrap(),
        ],
    );
    git(&repo, &["switch", "-q", "-c", "main"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "root"]);
    git(&repo, &["push", "-q", "origin", "main"]);
    repo
}

/// A branch with one commit of its own, optionally in a worktree beside `repo` and pushed.
fn branch(repo: &Path, name: &str, worktree: bool, push: bool) -> String {
    let dir = if worktree {
        let wt = repo.parent().unwrap().join(name);
        git(
            repo,
            &["worktree", "add", "-q", "-b", name, wt.to_str().unwrap()],
        );
        wt
    } else {
        git(repo, &["switch", "-q", "-c", name]);
        repo.to_path_buf()
    };
    std::fs::write(dir.join(name), name).unwrap();
    git(&dir, &["add", name]);
    git(&dir, &["commit", "-q", "-m", name]);
    if push {
        git(&dir, &["push", "-q", "origin", name]);
    }
    let tip = git(&dir, &["rev-parse", "HEAD"]);
    if !worktree {
        git(repo, &["switch", "-q", "main"]);
    }
    tip
}

fn pr(branch: &str, state: &str, tip: &str, n: u32) -> String {
    format!(r#"{{"headRefName":"{branch}","state":"{state}","headRefOid":"{tip}","number":{n}}}"#)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clean_retires_finished_work_in_every_connected_repo_and_keeps_the_rest() {
    let t = tempfile::tempdir().unwrap();
    let t = t.path();
    // Hub follows replacement of its executable. Other cargo jobs share target/, so
    // run an immutable copy of this exact build, not a second private build directory.
    let binary = t.join("agent-fleet-test");
    std::fs::copy(env!("CARGO_BIN_EXE_agent-fleet"), &binary).unwrap();
    let a = repo(t, "a");
    let merged = branch(&a, "merged", true, true); // squash-merged PR: worktree retires
    let open = branch(&a, "open", true, true); // open PR: kept
    let dirty = branch(&a, "dirty", true, true); // merged PR, uncommitted file: kept
    std::fs::write(t.join("dirty/scratch"), "x").unwrap();
    let locked = branch(&a, "locked", true, true); // merged PR, its subagent's lock: kept
    let mut gone = Command::new("true").spawn().unwrap();
    let pid = gone.id();
    gone.wait().unwrap();
    let reason = format!("claude agent a1 (pid {pid} start 1)");
    let wt = t.join("locked");
    git(
        &a,
        &[
            "worktree",
            "lock",
            "--reason",
            &reason,
            wt.to_str().unwrap(),
        ],
    );
    let busy = branch(&a, "busy", true, true); // merged PR, process must remain running
    // Keep a child handle so fixture cleanup cannot leave the process running.
    let mut sleeper = Kill(
        Command::new("sleep")
            .arg("300")
            .current_dir(t.join("busy"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let sleeper_id = sleeper.0.id();
    // Merged PR with a live `dev up` service: its slot and service must remain.
    let port = loop {
        let p = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        if (20000..65000).contains(&p) {
            break p;
        }
    };
    let served_dir = t.join("served");
    git(
        &a,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "served",
            served_dir.to_str().unwrap(),
        ],
    );
    std::fs::create_dir_all(served_dir.join(".agent-fleet")).unwrap();
    std::fs::write(
        served_dir.join(".agent-fleet/dev.toml"),
        format!(
            "[slots]\nmax = 3\nstep = 1\nports = {{ app = {port} }}\n\
             [services.app]\nrun = \"exec sleep 300\"\n"
        ),
    )
    .unwrap();
    git(&served_dir, &["add", "."]);
    git(&served_dir, &["commit", "-q", "-m", "dev.toml"]);
    git(&served_dir, &["push", "-q", "origin", "served"]);
    let served = git(&served_dir, &["rev-parse", "HEAD"]);
    branch(&a, "local", false, false); // local-only commit: kept
    branch(&a, "pushed", false, true); // on origin: kept if any candidate is unconfirmed
    let b = repo(t, "b");
    let closed = branch(&b, "closed", true, true); // closed and pushed: retires
    let unpushed = branch(&a, "unpushed", true, false); // closed but unique work: kept
    let occupied = branch(&a, "occupied", true, true); // archived session still running: kept

    let a_prs = [
        pr("merged", "MERGED", &merged, 1),
        pr("open", "OPEN", &open, 2),
        pr("dirty", "MERGED", &dirty, 3),
        pr("locked", "MERGED", &locked, 4),
        pr("busy", "MERGED", &busy, 5),
        pr("served", "MERGED", &served, 6),
        pr("unpushed", "CLOSED", &unpushed, 10),
        pr("occupied", "MERGED", &occupied, 11),
    ];
    let gh = format!(
        "#!/bin/sh\ncase \"$*\" in\n*owner/a*) echo '[{}]' ;;\n*owner/b*) echo '[{}]' ;;\n\
         *) echo '[]' ;;\nesac\n",
        a_prs.join(","),
        pr("closed", "CLOSED", &closed, 9)
    );
    let gh_path = t.join("gh");
    write_script(&gh_path, &gh);

    let config = t.join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("fleet.toml"),
        format!(
            "brief = \"brief.md\"\n[profiles.impl]\nkind = \"opencode\"\n[[rules]]\nprofile = \"impl\"\n[repos]\n\"owner/a\" = \"{}\"\n\"owner/b\" = \"{}\"\n",
            a.display(),
            b.display()
        ),
    )
    .unwrap();
    let home = t.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let (v2_url, v2_task, v2_lists) = v2(&t.join("occupied")).await;
    let hub_log = t.join("hub.log");
    let host_log = t.join("host.log");
    let mut hub = Kill(
        Command::new(&binary)
            .args(["--host-name", "h", "hub", "--listen", "127.0.0.1:0"])
            .env("AGENT_FLEET_HOME", &home)
            .env_remove("AGENT_FLEET_INSTANCE")
            .env_remove("AGENT_FLEET_TOKEN_FILE")
            .env_remove("AGENT_FLEET_HUB")
            .env_remove("AGENT_FLEET_AGENT")
            .env_remove("AGENT_FLEET_OPENCODE_PASSWORD_FILE")
            .stdout(Stdio::null())
            .stderr(Stdio::from(std::fs::File::create(&hub_log).unwrap()))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let (hub_url, token) = loop {
        if let (Ok(url), Ok(token)) = (
            std::fs::read_to_string(home.join("hub")),
            std::fs::read_to_string(home.join("token")),
        ) {
            break (url.trim().to_string(), token.trim().to_string());
        }
        assert!(Instant::now() < deadline, "hub did not start");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let http = reqwest::Client::new();
    for (name, repo) in [
        ("merged", "owner/a"),
        ("closed", "owner/b"),
        ("unpushed", "owner/a"),
        ("occupied", "owner/a"),
    ] {
        prove_creation(&http, &hub_url, &token, &t.join(name), name, repo).await;
    }
    let mut host = Kill(
        Command::new(&binary)
            .args([
                "--hub",
                &hub_url,
                "--host-name",
                "h",
                "host",
                "--server",
                "s",
                "--opencode-url",
                &v2_url,
            ])
            .env("AGENT_FLEET_HOME", &home)
            .env("AGENT_FLEET_CONFIG_DIR", &config)
            .env("AGENT_FLEET_GH", &gh_path)
            .env("AGENT_FLEET_DEV_SHARED", t.join("claims"))
            .env_remove("AGENT_FLEET_INSTANCE")
            .env_remove("AGENT_FLEET_TOKEN_FILE")
            .env_remove("AGENT_FLEET_HUB")
            .env_remove("AGENT_FLEET_AGENT")
            .env_remove("AGENT_FLEET_OPENCODE_PASSWORD_FILE")
            .stdout(Stdio::null())
            .stderr(Stdio::from(std::fs::File::create(&host_log).unwrap()))
            .spawn()
            .unwrap(),
    );
    let run_in = |dir: &Path, args: &[&str]| {
        let out = Command::new(&binary)
            .args(["--hub", &hub_url, "--host-name", "h"])
            .args(args)
            .current_dir(dir)
            .env("AGENT_FLEET_HOME", &home)
            .env("AGENT_FLEET_DEV_SHARED", t.join("claims"))
            .env("AGENT_FLEET_CONFIG_DIR", &config)
            .env("AGENT_FLEET_GH", &gh_path)
            .env_remove("AGENT_FLEET_INSTANCE")
            .env_remove("AGENT_FLEET_TOKEN_FILE")
            .env_remove("AGENT_FLEET_HUB")
            .env_remove("AGENT_FLEET_AGENT")
            .env_remove("AGENT_FLEET_OPENCODE_PASSWORD_FILE")
            .output()
            .unwrap();
        ok(out, &format!("agent-fleet {args:?}"))
    };
    let fleet = |args: &[&str]| run_in(&a, args);
    run_in(&served_dir, &["dev", "up", "--app"]);
    let _dev_cleanup = DevCleanup {
        dir: served_dir.clone(),
        home: home.clone(),
        config: config.clone(),
        claims: t.join("claims"),
        binary: binary.clone(),
    };

    let ls = fleet(&["dev", "ls"]);
    assert!(ls.contains("owner/a") && ls.contains("owner/b"), "{ls}");
    assert!(ls.contains("#2 open"), "{ls}");
    assert!(
        ls.contains(&format!(
            "slot 1 (served), ports app {}, running app",
            port + 1
        )),
        "{ls}"
    );
    let dry = fleet(&["dev", "clean"]);
    assert!(dry.contains("dry run"), "{dry}");
    assert!(
        dry.contains("services (not stopped): slot 1 (served)"),
        "{dry}"
    );
    assert!(
        dry.contains(&format!("process {sleeper_id} sleep 300 (not stopped)")),
        "{dry}"
    );
    assert!(t.join("merged").exists(), "a dry run removes nothing");
    let only_b = fleet(&["dev", "clean", "--repo", "owner/b"]);
    assert!(!only_b.contains("owner/a"), "{only_b}");

    let out = fleet(&["dev", "clean", "--execute"]);
    assert!(
        hub.0.try_wait().unwrap().is_none() && host.0.try_wait().unwrap().is_none(),
        "hub or host exited; hub: {}; host: {}; output: {out}",
        std::fs::read_to_string(&hub_log).unwrap_or_default(),
        std::fs::read_to_string(&host_log).unwrap_or_default()
    );
    assert!(
        out.contains("automatic stopping is disabled; kept"),
        "{out}"
    );
    assert!(
        sleeper.0.try_wait().unwrap().is_none(),
        "busy process was stopped: {out}"
    );
    assert!(t.join("busy").exists() && served_dir.exists(), "{out}");
    let status = run_in(&served_dir, &["dev", "status"]);
    assert!(status.contains("running"), "service not running: {status}");
    let ls_after = fleet(&["dev", "ls"]);
    assert!(
        ls_after.contains(&format!(
            "slot 1 (served), ports app {}, running app",
            port + 1
        )),
        "{ls_after}"
    );
    assert!(
        out.contains("[merged: pr]") && out.contains("[closed: pr]"),
        "{out}"
    );
    assert!(out.contains("unpushed commits"), "{out}");
    assert!(
        out.contains("another session still uses the worktree"),
        "{out}"
    );
    assert!(t.join("occupied").exists(), "{out}");
    assert!(out.contains("delete pushed (pushed)"), "{out}");
    assert!(out.contains("uncommitted files"), "{out}");
    assert!(
        out.contains(&format!("locked, stale (pid {pid} gone): git -C ")),
        "{out}"
    );
    assert!(
        v2_lists.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "host did not query V2 sessions"
    );
    let state: serde_json::Value = http
        .get(format!("{hub_url}/state"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let paths = state["path_retires"].as_object().unwrap();
    assert_eq!(
        paths.len(),
        4,
        "expected one address-scoped request for each proved candidate: {state}"
    );
    assert!(
        !state["sweeps"].as_object().is_some_and(|s| !s.is_empty()),
        "no broad trees.requested: {state}"
    );
    for name in ["merged", "closed", "unpushed", "occupied"] {
        let canonical = t.canonicalize().unwrap().join(name);
        let record = paths
            .values()
            .find(|v| v["request"]["path"] == canonical.to_string_lossy().as_ref())
            .unwrap_or_else(|| panic!("missing {name}: {paths:?}"));
        assert_eq!(record["request"]["host"], "h");
        assert_eq!(record["request"]["server"], "s");
        assert_eq!(record["by"], "human:operator");
        assert_eq!(record["phase"]["phase"], "finished");
        assert_eq!(
            record["phase"]["result"]["ok"],
            name == "merged" || name == "closed"
        );
        assert!(
            record["phase"]["result"]["attempt"].is_string(),
            "claim missing: {record}"
        );
    }
    drop(host);
    drop(hub);
    v2_task.abort();
    let has = |repo: &Path, b: &str| {
        git(repo, &["branch", "--format=%(refname:short)"])
            .lines()
            .any(|l| l == b)
    };
    assert!(
        has(&a, "merged")
            && has(&a, "pushed")
            && !has(&b, "closed")
            && has(&a, "unpushed")
            && has(&a, "occupied"),
        "{out}"
    );
    for kept in ["open", "dirty", "locked", "local", "main"] {
        assert!(has(&a, kept), "{kept}: {out}");
    }
    assert!(!t.join("merged").exists() && !t.join("closed").exists());
    assert!(
        t.join("open").exists()
            && t.join("dirty").exists()
            && t.join("locked").exists()
            && t.join("unpushed").exists()
    );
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
