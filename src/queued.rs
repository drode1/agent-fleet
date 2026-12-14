//! Spawns refused for machine pressure (#374): `agent-fleet spawn` writes `spawn.queued` instead
//! of failing, and the host it ran on retries it here, oldest first, until the limits let it
//! start, its requester drops it (`agent-fleet unqueue`), or `MAX_WAIT` passes and the requester
//! is told. The decision is pure (`due`); `serve` runs it.

use std::sync::Arc;
use std::time::Duration as Wait;

use chrono::{DateTime, Duration, Utc};

use crate::event::{Known, MsgSent, SpawnUnqueued, Unqueued};
use crate::host::Host;
use crate::state::{Queued, State};

/// A queued spawn that still cannot start after this is reported to its requester and leaves
/// the queue.
pub const MAX_WAIT: Duration = Duration::hours(2);

/// How often the host retries its queue.
const EVERY: Duration = Duration::minutes(2);

/// `agent-fleet spawn --no-queue`'s exit status for a refusal over the limits (EX_TEMPFAIL):
/// the retry keeps the entry queued.
pub const EXIT_OVER_LIMITS: i32 = 75;

#[derive(Debug, PartialEq)]
pub enum Step {
    /// Waited past `MAX_WAIT`: tell the requester, take it out.
    Expire(String),
    /// Run the spawn again.
    Try(String),
}

/// What `host` does with its queue now, oldest first.
pub fn due(s: &State, host: &str, now: DateTime<Utc>) -> Vec<Step> {
    let mut q: Vec<(&String, &Queued)> = s
        .queued
        .iter()
        .filter(|(_, q)| q.request.host == host)
        .collect();
    q.sort_by_key(|(id, q)| (q.since, id.as_str()));
    q.into_iter()
        .map(|(id, q)| {
            if now - q.since > MAX_WAIT {
                Step::Expire(id.clone())
            } else {
                Step::Try(id.clone())
            }
        })
        .collect()
}

/// The 1-based place of the queued spawn `id` in its host's queue.
pub fn place(s: &State, id: &str) -> Option<usize> {
    let host = &s.queued.get(id)?.request.host;
    let mut q: Vec<(&String, &Queued)> = s
        .queued
        .iter()
        .filter(|(_, q)| &q.request.host == host)
        .collect();
    q.sort_by_key(|(id, q)| (q.since, id.as_str()));
    q.iter().position(|(i, _)| *i == id).map(|p| p + 1)
}

/// The command line a queued spawn keeps, from the arguments after the program: without what
/// the retry sets itself (`--as`, `--no-wait`, `--no-queue`), and with `--instance` and
/// `--project` pinned when they came from the environment, which the host does not share.
pub fn kept_args(
    raw: impl IntoIterator<Item = String>,
    instance: &str,
    project: &str,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut raw = raw.into_iter();
    while let Some(a) = raw.next() {
        match a.as_str() {
            "--no-wait" | "--no-queue" => {}
            "--as" => {
                raw.next();
            }
            _ if a.starts_with("--as=") => {}
            _ => out.push(a),
        }
    }
    let given = |flag: &str| {
        out.iter()
            .any(|a| a == flag || a.starts_with(&format!("{flag}=")))
    };
    let mut pin = Vec::new();
    if !given("--instance") {
        pin.extend(["--instance".to_string(), instance.to_string()]);
    }
    if !given("--project") {
        pin.extend(["--project".to_string(), project.to_string()]);
    }
    pin.extend(out);
    pin
}

/// Why a spawn refused for the limits is not queued (`Err`), or the queued spawn it repeats
/// (`Ok(Some(id))`), or `Ok(None)`: queue it. Only a host that is up retries its queue. Work with
/// no issue is not queued; that it needed a waiting `spawn` to assign its task no longer holds
/// since the host assigns it (#376), and #423 asks whether to queue it.
pub fn admit(
    s: &State,
    host: &str,
    target: &str,
    has_issue: bool,
    now: DateTime<Utc>,
) -> Result<Option<String>, String> {
    if !has_issue {
        return Err("work with no issue is not queued".into());
    }
    if !s
        .hosts
        .get(host)
        .is_some_and(|h| now - h.ts <= Duration::minutes(3))
    {
        return Err(format!("no `agent-fleet host` up on {host} to retry it"));
    }
    Ok(s.queued
        .iter()
        .find(|(_, q)| q.request.host == host && q.request.target == target)
        .map(|(id, _)| id.clone()))
}

/// Whether a queued entry is the shape `kept_args` writes: only `--instance`/`--project` with
/// values before the subcommand, the subcommand `spawn`, its target the entry's, no `--as` after.
/// The entry comes from the hub, and the host runs it as itself: anything else is never run.
pub fn shape(q: &Queued) -> Result<(), String> {
    let bad = |why: &str| Err(format!("not a queued spawn ({why}): {:?}", q.request.args));
    let mut a = q.request.args.iter();
    let sub = loop {
        let Some(w) = a.next() else {
            return bad("no subcommand");
        };
        match w.as_str() {
            "--instance" | "--project" => match a.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') && v != "spawn" => {}
                _ => return bad("flag without a value"),
            },
            _ if (w.starts_with("--instance=") || w.starts_with("--project="))
                && !w.ends_with('=') => {}
            _ => break w,
        }
    };
    if sub != "spawn" {
        return bad("subcommand is not spawn");
    }
    if a.next() != Some(&q.request.target) {
        return bad("target is not the entry's");
    }
    if a.any(|w| w == "--as" || w.starts_with("--as=")) {
        return bad("--as");
    }
    Ok(())
}

/// The arguments of the retry: the same spawn, written as its requester, never queued again.
fn retry_args(q: &Queued) -> Vec<String> {
    let mut a = vec!["--as".into(), q.by.clone()];
    a.extend(q.request.args.iter().cloned());
    a.extend(["--no-queue".into(), "--no-wait".into()]);
    a
}

/// What the host's queue pass has seen: when it last ran.
#[derive(Default)]
pub struct Seen {
    last: Option<DateTime<Utc>>,
}

async fn unqueue(host: &Host, id: &str, outcome: Unqueued, detail: String) {
    let e = host
        .presence(Known::SpawnUnqueued(SpawnUnqueued { outcome, detail }))
        .re(id);
    if !host.publish(e).await {
        eprintln!("agent-fleet host: queued spawn {id}: {outcome:?} was not written");
    }
}

async fn tell(host: &Host, s: &State, q: &Queued, text: String) -> bool {
    let to = s.outcome_recipient(&q.by);
    host.publish(host.presence(Known::MsgSent(MsgSent {
        to,
        kind: "SPAWN-FAILED".into(),
        reference: q.request.target.clone(),
        text,
        closes: Vec::new(),
        group: None,
    })))
    .await
}

/// One pass: expire what waited too long, then retry the rest oldest first. It stops at the
/// first start, so the next sees the load that one adds, and at the first refusal for the
/// limits, so nothing younger jumps the queue.
pub async fn serve(host: &Arc<Host>, s: &State, seen: &mut Seen) {
    let now = Utc::now();
    if seen.last.is_some_and(|t| now - t < EVERY) {
        return;
    }
    seen.last = Some(now);
    let mut done = false;
    for step in due(s, &host.cfg.host, now) {
        match step {
            Step::Expire(id) => {
                let q = &s.queued[&id];
                let text = format!(
                    "spawn of {} queued {} min ago still cannot start: {}; dropped from the queue — spawn it again when the host has room",
                    q.request.target,
                    (now - q.since).num_minutes(),
                    q.request.reason
                );
                // Never dropped unheard: an unwritten tell keeps it for the next pass.
                if tell(host, s, q, text.clone()).await {
                    unqueue(host, &id, Unqueued::Expired, text).await;
                }
            }
            Step::Try(_) if done => {}
            Step::Try(id) => {
                let q = &s.queued[&id];
                let checked = shape(q).and_then(|()| {
                    if std::path::Path::new(&q.request.dir).is_dir() {
                        Ok(())
                    } else {
                        Err(format!("no directory {:?} to run it in", q.request.dir))
                    }
                });
                if let Err(why) = checked {
                    let text = format!("queued spawn of {} not run: {why}", q.request.target);
                    tell(host, s, q, text.clone()).await;
                    unqueue(host, &id, Unqueued::Failed, text).await;
                    continue;
                }
                let exe = match std::env::current_exe() {
                    Ok(x) => x,
                    Err(e) => {
                        eprintln!("agent-fleet host: queued spawn: no own binary: {e}");
                        return;
                    }
                };
                let mut c = tokio::process::Command::new(exe);
                c.args(retry_args(q)).current_dir(&q.request.dir);
                match crate::kill::limited(c, Wait::from_secs(60)).await {
                    Ok(o) if o.status.success() => {
                        done = true;
                        let out = String::from_utf8_lossy(&o.stdout).trim().to_string();
                        eprintln!(
                            "agent-fleet host: queued spawn {} started",
                            q.request.target
                        );
                        unqueue(host, &id, Unqueued::Started, out).await;
                    }
                    Ok(o) if o.status.code() == Some(EXIT_OVER_LIMITS) => done = true,
                    // Not run, or cut off at the timeout (it may have started): the next pass
                    // looks again, and `MAX_WAIT` still bounds it.
                    Err(e) => {
                        done = true;
                        eprintln!(
                            "agent-fleet host: queued spawn {}: {e:#}; retry next pass",
                            q.request.target
                        );
                    }
                    Ok(o) => {
                        let why = String::from_utf8_lossy(&o.stderr).trim().to_string();
                        let text = format!("queued spawn of {} failed: {why}", q.request.target);
                        tell(host, s, q, text.clone()).await;
                        unqueue(host, &id, Unqueued::Failed, text).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::SpawnQueued;

    fn queued(host: &str, by: &str, mins_ago: i64, now: DateTime<Utc>) -> Queued {
        Queued {
            request: SpawnQueued {
                target: "o/r#1".into(),
                args: ["spawn", "o/r#1", "--scope", "docs only"]
                    .map(String::from)
                    .into(),
                host: host.into(),
                dir: "/w".into(),
                reason: "load".into(),
            },
            by: by.into(),
            project: "r".into(),
            since: now - Duration::minutes(mins_ago),
        }
    }

    #[test]
    fn a_queued_spawn_outcome_never_rings_an_unmanaged_pane() {
        let mut s = State::default();
        let q = queued("box", "agent:box/s/me", 1, Utc::now());
        // Not up at all: the tell still waits for it, as before.
        assert_eq!(s.outcome_recipient(&q.by), "agent:box/s/me");
        // Up but outside the fleet tree (no spawn record, no role): the coordinator hears.
        s.agents.insert(
            "agent:box/s/me".into(),
            crate::state::Agent {
                life: String::new(),
                host: "box".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Idle,
                since: Utc::now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        assert_eq!(s.outcome_recipient(&q.by), crate::event::COORDINATOR);
        // A role alone does not save it: the chain must reach the root.
        s.roles.insert(
            "agent:box/s/me".into(),
            crate::state::Role {
                level: crate::event::Level::Implementer,
                lead: None,
                domain: None,
                by: "x".into(),
                since: Utc::now(),
            },
        );
        assert_eq!(s.outcome_recipient(&q.by), crate::event::COORDINATOR);
        s.roles.insert(
            "agent:box/s/root".into(),
            crate::state::Role {
                level: crate::event::Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "x".into(),
                since: Utc::now(),
            },
        );
        s.roles.get_mut("agent:box/s/me").unwrap().lead = Some("agent:box/s/root".into());
        assert_eq!(s.outcome_recipient(&q.by), "agent:box/s/me");
    }

    #[test]
    fn a_host_retries_its_own_queue_oldest_first_and_expires_what_waited_too_long() {
        let now = Utc::now();
        let mut s = State::default();
        s.queued
            .insert("b".into(), queued("box", "agent:box/s/l", 10, now));
        s.queued
            .insert("a".into(), queued("box", "agent:box/s/l", 5, now));
        s.queued
            .insert("c".into(), queued("box", "agent:box/s/l", 121, now));
        s.queued
            .insert("x".into(), queued("other", "agent:box/s/l", 200, now));
        assert_eq!(
            due(&s, "box", now),
            [
                Step::Expire("c".into()),
                Step::Try("b".into()),
                Step::Try("a".into())
            ]
        );
        assert_eq!(place(&s, "a"), Some(3));
        assert_eq!(place(&s, "x"), Some(1));
        assert_eq!(place(&s, "gone"), None);
    }

    #[test]
    fn a_queued_spawn_keeps_its_arguments_but_not_the_ones_the_retry_sets() {
        let raw = [
            "spawn",
            "o/r#1",
            "--as",
            "agent:h/s/l",
            "--no-wait",
            "--scope",
            "docs",
            "--as=x",
            "--no-queue",
        ];
        assert_eq!(
            kept_args(raw.map(String::from), "side", "p"),
            [
                "--instance",
                "side",
                "--project",
                "p",
                "spawn",
                "o/r#1",
                "--scope",
                "docs"
            ]
        );
        // Flags given on the command line stay where they were, once.
        let raw = ["--instance=x", "--project", "q", "spawn", "o/r#1"];
        assert_eq!(kept_args(raw.map(String::from), "x", "q"), raw);
    }

    #[test]
    fn only_an_up_host_queues_and_a_repeat_names_the_spawn_already_queued() {
        let now = Utc::now();
        let mut s = State::default();
        let e = admit(&s, "box", "o/r#1", true, now).unwrap_err();
        assert!(e.contains("no `agent-fleet host` up on box"), "{e}");
        s.hosts.insert(
            "box".into(),
            crate::state::Host {
                disk_free: 1,
                disk_total: 2,
                agents: 0,
                machine: None,
                disk: None,
                repos: Vec::new(),
                claude_untrusted: None,
                commit: None,
                behind_since: None,
                ts: now - Duration::minutes(5),
                started: None,
            },
        );
        assert!(admit(&s, "box", "o/r#1", true, now).is_err(), "stale host");
        s.hosts.get_mut("box").unwrap().ts = now;
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(None));
        assert!(admit(&s, "box", "o/r", false, now).is_err(), "no issue");
        s.queued
            .insert("q1".into(), queued("box", "agent:box/s/l", 1, now));
        assert_eq!(admit(&s, "box", "o/r#1", true, now), Ok(Some("q1".into())));
        assert_eq!(admit(&s, "box", "o/r#2", true, now), Ok(None));
    }

    #[test]
    fn a_queued_entry_that_is_not_the_kept_spawn_shape_is_never_run() {
        let now = Utc::now();
        let with = |args: &[&str]| {
            let mut q = queued("box", "agent:box/s/l", 1, now);
            q.request.args = args.iter().map(|a| a.to_string()).collect();
            q
        };
        assert_eq!(shape(&with(&["spawn", "o/r#1", "--scope", "docs"])), Ok(()));
        assert_eq!(
            shape(&with(&["--instance", "x", "--project=p", "spawn", "o/r#1"])),
            Ok(())
        );
        for bad in [
            &["kill", "1234"][..],
            &["spawn", "o/r#2"],
            &["spawn"],
            &["--hub", "h", "spawn", "o/r#1"],
            &["--instance", "spawn", "o/r#1"],
            &["spawn", "o/r#1", "--as", "agent:x/s/y"],
            &["spawn", "o/r#1", "--as=agent:x/s/y"],
        ] {
            assert!(shape(&with(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_retry_is_the_same_spawn_written_as_its_requester_and_never_queued_again() {
        let q = queued("box", "agent:box/s/l", 1, Utc::now());
        assert_eq!(
            retry_args(&q),
            [
                "--as",
                "agent:box/s/l",
                "spawn",
                "o/r#1",
                "--scope",
                "docs only",
                "--no-queue",
                "--no-wait"
            ]
        );
    }
}
