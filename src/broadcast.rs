//! `agent-fleet broadcast`: one tell to an audience. Pure: audience resolution, who may
//! broadcast, the forward-to-lead for who may not, the same-text loop guard, and the host's
//! lock notices. Every function reads a `State`; none does I/O.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Duration, Utc};

use crate::event::{COORDINATOR, Level, MsgSent};
use crate::state::{Hold, State};

/// `owner/repo` → the connected checkout (the machine's `[repos]`).
pub type Checkouts = BTreeMap<String, PathBuf>;

/// The window and the head-count of the loop guard: the same sender+type+text to this many other
/// agents within this long is forwarded to the sender's lead instead of rung.
pub const LOOP_WINDOW: Duration = Duration::minutes(10);
pub const LOOP_LIMIT: usize = 3;

/// Who a broadcast reaches. Exactly one per broadcast.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Audience {
    /// Every agent that is up, `none`-repo ones included.
    All,
    /// The agents whose repo is this `owner/repo`.
    Repo(String),
    /// The holders and waiters of a resource, on `host` or on every host.
    Holders {
        resource: String,
        host: Option<String>,
    },
    /// The agents on one host.
    Host(String),
    /// The root coordinator and the domain and implementation leads that are up.
    Leads,
}

impl Audience {
    /// The flag that chose it, as the doorbell and the forwarded ASK show it.
    pub fn via(&self) -> String {
        match self {
            Self::All => "--all".into(),
            Self::Repo(r) => format!("--repo {r}"),
            Self::Holders {
                resource,
                host: None,
            } => format!("--holders {resource}"),
            Self::Holders {
                resource,
                host: Some(h),
            } => format!("--holders {resource} --host {h}"),
            Self::Host(h) => format!("--host {h}"),
            Self::Leads => "--leads".into(),
        }
    }
}

/// The tree an agent works in: where its spawn started it, else the directory a hand-started
/// agent first reported.
fn tree_of<'a>(s: &'a State, agent: &str) -> Option<&'a str> {
    s.spawn_of(agent)
        .and_then(|sp| sp.result.as_ref()?.worktree.as_deref())
        .filter(|w| !w.is_empty())
        .or_else(|| s.first_cwd.get(agent).map(String::as_str))
}

/// The agent's repo: its spawn's, else the connected repo whose checkout holds its tree or first
/// cwd (the innermost checkout), else `None`.
pub fn repo_of(s: &State, agent: &str, checkouts: &Checkouts) -> Option<String> {
    if let Some(sp) = s.spawn_of(agent) {
        return Some(sp.request.repo.clone());
    }
    let tree = Path::new(tree_of(s, agent)?);
    checkouts
        .iter()
        .filter(|(_, dir)| tree.starts_with(dir))
        .max_by_key(|(_, dir)| dir.components().count())
        .map(|(repo, _)| repo.clone())
}

/// The agent on `host` whose tree contains `cwd`.
fn agent_at<'a>(s: &'a State, host: &str, cwd: &str) -> Option<&'a String> {
    s.agents
        .iter()
        .filter(|(_, a)| a.host == host)
        .filter_map(|(id, _)| Some((id, Path::new(tree_of(s, id)?))))
        .filter(|(_, t)| Path::new(cwd).starts_with(t))
        .max_by_key(|(_, t)| t.components().count())
        .map(|(id, _)| id)
}

/// The agents holding or waiting for `resource` (on `host`, or on any), by their hold's cwd.
fn holders(s: &State, resource: &str, host: Option<&str>) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for r in s.resources.values().filter(|r| r.resource == resource) {
        if host.is_some_and(|h| r.host != h) {
            continue;
        }
        for h in r.holder.iter().chain(&r.waiting) {
            if let Some(a) = h.cwd.as_deref().and_then(|c| agent_at(s, &r.host, c)) {
                out.insert(a.clone());
            }
        }
    }
    out
}

/// What `resolve` found: `to`, the up in-tree agents `audience` names (the sender never one),
/// and `skipped`, how many up panes it named but dropped as outside the tree.
#[derive(Debug, Default)]
pub struct Out {
    pub to: Vec<String>,
    pub skipped: usize,
}

/// The up in-tree agents `audience` names, the sender never among them. A pane outside the
/// fleet tree (`agent.up` with no spawn record and no role, or whose lead chain never reaches
/// the root) is skipped and counted in `skipped`.
pub fn resolve(s: &State, audience: &Audience, sender: &str, checkouts: &Checkouts) -> Out {
    let hit: BTreeSet<String> = match audience {
        Audience::All => s.agents.keys().cloned().collect(),
        Audience::Repo(r) => s
            .agents
            .keys()
            .filter(|a| repo_of(s, a, checkouts).as_deref() == Some(r))
            .cloned()
            .collect(),
        Audience::Holders { resource, host } => holders(s, resource, host.as_deref()),
        Audience::Host(h) => s
            .agents
            .iter()
            .filter(|(_, a)| a.host == *h)
            .map(|(id, _)| id.clone())
            .collect(),
        Audience::Leads => s
            .roles
            .iter()
            .filter(|(id, r)| {
                s.agents.contains_key(id)
                    && matches!(
                        r.level,
                        Level::RootCoordinator | Level::DomainLead | Level::ImplementationLead
                    )
            })
            .map(|(id, _)| id.clone())
            .collect(),
    };
    // An agent with no repo (an in-place session of an unconnected project) is only in `--all`
    // or `--leads`.
    let wants_repo = matches!(
        audience,
        Audience::Repo(_) | Audience::Holders { .. } | Audience::Host(_)
    );
    let mut out = Out::default();
    for a in hit {
        if a == sender || !s.agents.contains_key(&a) {
            continue;
        }
        if !s.in_tree(&a) {
            out.skipped += 1;
            continue;
        }
        if wants_repo && repo_of(s, &a, checkouts).is_none() {
            continue;
        }
        out.to.push(a);
    }
    out
}

/// Root coordinator and domain lead broadcast; every other agent is forwarded to its lead.
pub fn may_broadcast(s: &State, actor: &str) -> bool {
    matches!(
        s.roles.get(actor).map(|r| r.level),
        Some(Level::RootCoordinator | Level::DomainLead)
    )
}

fn short(id: &str) -> &str {
    id.rsplit('/').next().unwrap_or(id)
}

/// What the doorbell and the digest show before the text: `1 of 4 via --repo o/r, by sender`.
pub fn label(n: usize, of: usize, via: &str, by: &str) -> String {
    format!("{n} of {of} via {via}, by {}", short(by))
}

/// One `msg.sent` per recipient, all sharing `group`.
pub fn letters(
    to: &[String],
    via: &str,
    by: &str,
    kind: &str,
    reference: &str,
    text: &str,
    group: &str,
) -> Vec<MsgSent> {
    let total = to.len();
    to.iter()
        .enumerate()
        .map(|(i, to)| MsgSent {
            to: to.clone(),
            kind: kind.into(),
            reference: reference.into(),
            text: format!("[{}] {text}", label(i + 1, total, via, by)),
            closes: Vec::new(),
            group: Some(group.into()),
        })
        .collect()
}

/// Where a tell from a sender who may not broadcast goes instead: its lead (else the
/// coordinator), as one `ASK` carrying the proposed audience, type and text.
pub fn forward(
    s: &State,
    sender: &str,
    via: &str,
    count: usize,
    kind: &str,
    reference: &str,
    text: &str,
) -> Option<MsgSent> {
    let to = s
        .roles
        .get(sender)
        .and_then(|r| r.lead.clone())
        .filter(|l| s.agents.contains_key(l))
        .or_else(|| s.coordinator().map(|_| COORDINATOR.to_string()))?;
    Some(MsgSent {
        to,
        kind: "ASK".into(),
        reference: reference.into(),
        text: format!(
            "{} proposes a broadcast to {count} agents ({via}): {kind} {text} -- re-send with `agent-fleet broadcast {via} {kind} {reference} <text>` if you agree",
            short(sender)
        ),
        closes: Vec::new(),
        group: None,
    })
}

/// The one `ASK` a looping plain tell becomes: the lead hears of the loop once per sender+text,
/// not once per extra recipient. `None` when no lead or coordinator is up, or it was already told.
pub fn loop_forward(
    s: &State,
    sender: &str,
    kind: &str,
    reference: &str,
    text: &str,
    now: DateTime<Utc>,
) -> Option<MsgSent> {
    let mut m = forward(s, sender, "", 0, kind, reference, text)?;
    m.text = format!(
        "{} sent the same {kind} to {LOOP_LIMIT}+ other agents in {} min and asked for more: {text} -- broadcast it with `agent-fleet broadcast <audience> {kind} {reference} <text>` if it should reach them",
        short(sender),
        LOOP_WINDOW.num_minutes()
    );
    let told = s.recent_tells.iter().any(|t| {
        t.from == sender && t.kind == "ASK" && t.text == m.text && now - t.ts <= LOOP_WINDOW
    });
    (!told).then_some(m)
}

/// Whether `a` and `b` work on one task: one leads the other, they share a lead (a PR's worker
/// and its reviewer), or they share a repo and issue.
pub fn same_task(s: &State, a: &str, b: &str) -> bool {
    let lead = |x: &str, y: &str| s.roles.get(x).and_then(|r| r.lead.as_deref()) == Some(y);
    if lead(a, b) || lead(b, a) {
        return true;
    }
    // A reviewer is spawned without an issue, so agents under one lead count too.
    let (la, lb) = (
        s.roles.get(a).and_then(|r| r.lead.as_deref()),
        s.roles.get(b).and_then(|r| r.lead.as_deref()),
    );
    if la.is_some() && la == lb {
        return true;
    }
    match (s.spawn_of(a), s.spawn_of(b)) {
        (Some(x), Some(y)) => {
            x.request.issue.is_some()
                && x.request.issue == y.request.issue
                && x.request.repo == y.request.repo
        }
        _ => false,
    }
}

/// A plain tell from `from` to `to` that must go to `from`'s lead instead: `from` may not
/// broadcast, `to` is neither its lead, the coordinator nor on its task, and the same
/// sender+type+ref+text already went to `LOOP_LIMIT` other such agents within `LOOP_WINDOW`.
pub fn is_loop(
    s: &State,
    from: &str,
    to: &str,
    kind: &str,
    reference: &str,
    text: &str,
    now: DateTime<Utc>,
) -> bool {
    if may_broadcast(s, from) {
        return false;
    }
    let exempt = |t: &str| {
        s.roles.get(from).and_then(|r| r.lead.as_deref()) == Some(t)
            || s.coordinator() == Some(t)
            || same_task(s, from, t)
    };
    let target = s.recipient(to).unwrap_or(to);
    if exempt(target) {
        return false;
    }
    let others: BTreeSet<&str> = s
        .recent_tells
        .iter()
        .filter(|t| {
            t.from == from
                && t.kind == kind
                && t.reference == reference
                && t.text == text
                && now - t.ts <= LOOP_WINDOW
        })
        .map(|t| t.to.as_str())
        .filter(|t| *t != target && !exempt(t))
        .collect();
    others.len() >= LOOP_LIMIT
}

/// The INFO a host rings when it grants `resource`: who gets it (holders and waiters of the
/// `notify` resources and agents of its `repo:` entries, minus the new holder's own agent and
/// the old one's: the replica may predate the grant), and the text. `None` when `notify` is
/// empty or nobody is to hear.
pub fn lock_notice(
    s: &State,
    host: &str,
    resource: &str,
    hold: &Hold,
    notify: &[String],
    checkouts: &Checkouts,
) -> Option<(Vec<String>, String)> {
    let mut to: BTreeSet<String> = BTreeSet::new();
    for n in notify {
        match n.strip_prefix("repo:") {
            Some(r) => to.extend(resolve(s, &Audience::Repo(r.into()), "", checkouts).to),
            None => to.extend(holders(s, n, Some(host))),
        }
    }
    to.retain(|a| s.in_tree(a) && repo_of(s, a, checkouts).is_some());
    let at = |h: &Hold| h.cwd.as_deref().and_then(|c| agent_at(s, host, c));
    let me = at(hold);
    let old = s
        .resources
        .get(&format!("{host}:{resource}"))
        .and_then(|r| r.holder.as_ref())
        .and_then(at);
    to.retain(|a| Some(a) != me && Some(a) != old);
    if to.is_empty() {
        return None;
    }
    let who = me.map_or(format!("pid {}", hold.pid), |a| short(a).to_string());
    let scope = hold.scope.as_deref().unwrap_or("-");
    let text = format!(
        "{resource} on {host} taken by {who}, scope {scope}, since {}",
        hold.since.format("%H:%M")
    );
    Some((to.into_iter().collect(), text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::AgentState;
    use crate::state::{Agent, Resource, Role};

    fn now() -> DateTime<Utc> {
        "2026-12-06T10:00:00Z".parse().unwrap()
    }

    fn up(s: &mut State, id: &str, repo: Option<(&str, u64, &str)>) {
        let host = id.trim_start_matches("agent:").split('/').next().unwrap();
        s.agents.insert(
            id.into(),
            Agent {
                life: String::new(),
                host: host.into(),
                kind: None,
                pane: None,
                state: AgentState::Idle,
                since: now(),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        if let Some((repo, issue, tree)) = repo {
            let req: crate::event::SpawnRequested = serde_json::from_value(serde_json::json!({
                "name": "n", "agent": id, "host": host, "session": "s", "repo": repo,
                "issue": issue, "branch": "b", "profile": "p", "brief": "", "why": "t"
            }))
            .unwrap();
            let res: crate::event::SpawnResult = serde_json::from_value(serde_json::json!({
                "agent": id, "ok": true, "worktree": tree
            }))
            .unwrap();
            s.spawns.insert(
                id.into(),
                crate::state::Spawn {
                    request: req,
                    by: "x".into(),
                    project: "p".into(),
                    result: Some(res),
                    since: now(),
                    answered: Some(now()),
                },
            );
        }
    }

    fn role(s: &mut State, id: &str, level: Level, lead: Option<&str>) {
        s.roles.insert(
            id.into(),
            Role {
                level,
                lead: lead.map(Into::into),
                domain: None,
                by: id.into(),
                since: now(),
            },
        );
    }

    fn fleet() -> State {
        let mut s = State::default();
        up(&mut s, "agent:h1/s/boss", None);
        role(&mut s, "agent:h1/s/boss", Level::RootCoordinator, None);
        up(&mut s, "agent:h1/s/a", Some(("o/r", 1, "/w/a")));
        up(&mut s, "agent:h1/s/b", Some(("o/r", 2, "/w/b")));
        up(&mut s, "agent:h2/s/c", Some(("o/other", 3, "/w/c")));
        up(&mut s, "agent:h2/s/obs", None); // no repo: `none`
        role(
            &mut s,
            "agent:h1/s/a",
            Level::Implementer,
            Some("agent:h1/s/boss"),
        );
        s
    }

    fn ids(v: Vec<String>) -> Vec<String> {
        v.into_iter()
            .map(|x| x.rsplit('/').next().unwrap().into())
            .collect()
    }

    #[test]
    fn an_unmanaged_pane_is_in_no_audience_and_the_sender_is_never_a_recipient() {
        let s = fleet();
        let c = Checkouts::new();
        let me = "agent:h1/s/boss";
        // obs is `agent.up` only: no spawn record, no role — a pane someone runs by hand.
        let out = resolve(&s, &Audience::Repo("o/r".into()), me, &c);
        assert_eq!(
            (ids(out.to), out.skipped),
            (vec!["a".to_string(), "b".to_string()], 0)
        );
        let out = resolve(&s, &Audience::All, me, &c);
        assert_eq!(
            (ids(out.to), out.skipped),
            (vec!["a".to_string(), "b".to_string(), "c".to_string()], 1)
        );
        let out = resolve(&s, &Audience::Host("h2".into()), me, &c);
        assert_eq!((ids(out.to), out.skipped), (vec!["c".to_string()], 1));
        let out = resolve(&s, &Audience::Repo("o/r".into()), "agent:h1/s/a", &c);
        assert_eq!((ids(out.to), out.skipped), (vec!["b".to_string()], 0));
        // A repo or a lock it sits in does not save it either.
        let mut s = fleet();
        s.first_cwd.insert("agent:h2/s/obs".into(), "/co/r".into());
        let c = Checkouts::from([("o/r".to_string(), PathBuf::from("/co/r"))]);
        let out = resolve(&s, &Audience::Repo("o/r".into()), "", &c);
        assert_eq!(
            (ids(out.to), out.skipped),
            (vec!["a".to_string(), "b".to_string()], 1)
        );
        let aud = Audience::Holders {
            resource: "sim".into(),
            host: None,
        };
        s.resources.insert(
            "h2:sim".into(),
            Resource {
                host: "h2".into(),
                resource: "sim".into(),
                holder: None,
                waiting: vec![Hold {
                    pid: 1,
                    cwd: Some("/co/r/x".into()),
                    scope: None,
                    since: now(),
                }],
            },
        );
        let out = resolve(&s, &aud, "", &c);
        assert_eq!((out.to.is_empty(), out.skipped), (true, 1));
        // A role whose chain reaches the root puts it in the tree: it joins --all again.
        role(
            &mut s,
            "agent:h2/s/obs",
            Level::Implementer,
            Some("agent:h1/s/boss"),
        );
        let out = resolve(&s, &Audience::All, "", &c);
        assert_eq!(
            (ids(out.to), out.skipped),
            (
                vec![
                    "a".to_string(),
                    "b".to_string(),
                    "boss".to_string(),
                    "c".to_string(),
                    "obs".to_string()
                ],
                0
            )
        );
    }

    #[test]
    fn leads_is_the_root_coordinator_and_the_domain_and_implementation_leads() {
        let mut s = fleet();
        role(
            &mut s,
            "agent:h1/s/b",
            Level::DomainLead,
            Some("agent:h1/s/boss"),
        );
        role(
            &mut s,
            "agent:h2/s/c",
            Level::ImplementationLead,
            Some("agent:h1/s/b"),
        );
        let c = Checkouts::new();
        let out = resolve(&s, &Audience::Leads, "", &c);
        assert_eq!(
            ids(out.to),
            ["b", "boss", "c"],
            "no implementer, no unmanaged pane"
        );
        // The sender is never a recipient; a lead that is down is out too.
        let out = resolve(&s, &Audience::Leads, "agent:h1/s/boss", &c);
        assert_eq!(ids(out.to), ["b", "c"]);
        s.agents.remove("agent:h2/s/c");
        let out = resolve(&s, &Audience::Leads, "", &c);
        assert_eq!(ids(out.to), ["b", "boss"]);
    }

    #[test]
    fn a_hand_started_agent_takes_its_repo_and_holds_from_its_first_cwd() {
        let mut s = fleet();
        // hand-started (no spawn record) but in the fleet: a chained role puts it in the tree.
        role(
            &mut s,
            "agent:h2/s/obs",
            Level::Implementer,
            Some("agent:h1/s/boss"),
        );
        s.first_cwd
            .insert("agent:h2/s/obs".into(), "/co/r/sub".into());
        s.first_cwd.insert("agent:h1/s/boss".into(), "/co/r".into());
        let c = Checkouts::from([
            ("o/r".into(), "/co/r".into()),
            ("o/sub".into(), "/co/r/sub".into()),
        ]);
        assert_eq!(
            repo_of(&s, "agent:h2/s/obs", &c).as_deref(),
            Some("o/sub"),
            "innermost"
        );
        assert_eq!(repo_of(&s, "agent:h1/s/boss", &c).as_deref(), Some("o/r"));
        assert_eq!(
            repo_of(&s, "agent:h2/s/c", &c).as_deref(),
            Some("o/other"),
            "spawn wins"
        );
        let hold = Hold {
            pid: 1,
            cwd: Some("/co/r/sub/x".into()),
            scope: None,
            since: now(),
        };
        s.resources.insert(
            "h2:sim".into(),
            Resource {
                host: "h2".into(),
                resource: "sim".into(),
                holder: Some(hold),
                waiting: vec![],
            },
        );
        let aud = Audience::Holders {
            resource: "sim".into(),
            host: None,
        };
        assert_eq!(ids(resolve(&s, &aud, "", &c).to), ["obs"]);
    }

    #[test]
    fn two_spawns_without_an_issue_are_not_one_task() {
        let mut s = fleet();
        up(&mut s, "agent:h1/s/p", Some(("o/r", 5, "/w/p")));
        up(&mut s, "agent:h1/s/q", Some(("o/other", 5, "/w/q")));
        assert!(
            !same_task(&s, "agent:h1/s/p", "agent:h1/s/q"),
            "same number, other repo"
        );
        for a in ["agent:h1/s/p", "agent:h1/s/q"] {
            s.spawns.get_mut(a).unwrap().request.issue = None;
            s.spawns.get_mut(a).unwrap().request.repo = "o/r".into();
        }
        assert!(!same_task(&s, "agent:h1/s/p", "agent:h1/s/q"), "no issue");
    }

    #[test]
    fn a_checkout_names_the_repo_of_an_agent_with_only_a_tree() {
        let mut s = fleet();
        s.spawns.remove("agent:h1/s/a");
        let c = Checkouts::from([("o/r".to_string(), PathBuf::from("/w"))]);
        // no spawn, no tree: none
        assert_eq!(repo_of(&s, "agent:h1/s/a", &c), None);
        assert_eq!(repo_of(&s, "agent:h1/s/b", &c).as_deref(), Some("o/r"));
    }

    #[test]
    fn holders_and_waiters_map_by_cwd_and_host() {
        let mut s = fleet();
        let hold = |cwd: &str| Hold {
            pid: 7,
            cwd: Some(cwd.into()),
            scope: None,
            since: now(),
        };
        s.resources.insert(
            "h1:sim".into(),
            Resource {
                host: "h1".into(),
                resource: "sim".into(),
                holder: Some(hold("/w/a/sub")),
                waiting: vec![hold("/w/b"), hold("/elsewhere")],
            },
        );
        let c = Checkouts::new();
        let aud = Audience::Holders {
            resource: "sim".into(),
            host: Some("h1".into()),
        };
        assert_eq!(ids(resolve(&s, &aud, "agent:h1/s/boss", &c).to), ["a", "b"]);
        let other = Audience::Holders {
            resource: "sim".into(),
            host: Some("h2".into()),
        };
        assert!(resolve(&s, &other, "agent:h1/s/boss", &c).to.is_empty());
    }

    #[test]
    fn only_the_coordinator_and_domain_leads_broadcast() {
        let mut s = fleet();
        assert!(may_broadcast(&s, "agent:h1/s/boss"));
        assert!(!may_broadcast(&s, "agent:h1/s/a"));
        role(&mut s, "agent:h1/s/b", Level::DomainLead, None);
        assert!(may_broadcast(&s, "agent:h1/s/b"));
    }

    #[test]
    fn letters_share_a_group_and_say_who_chose_them() {
        let to = vec!["agent:h1/s/a".to_string(), "agent:h1/s/b".to_string()];
        let l = letters(
            &to,
            "--repo o/r",
            "agent:h1/s/boss",
            "INFO",
            "x",
            "hi",
            "G1",
        );
        assert_eq!(l.len(), 2);
        assert!(l.iter().all(|m| m.group.as_deref() == Some("G1")));
        assert_eq!(l[1].text, "[2 of 2 via --repo o/r, by boss] hi");
    }

    #[test]
    fn a_non_broadcaster_is_forwarded_to_its_lead_else_the_coordinator() {
        let s = fleet();
        let m = forward(&s, "agent:h1/s/a", "--all", 4, "INFO", "x", "hi").unwrap();
        assert_eq!((m.to.as_str(), m.kind.as_str()), ("agent:h1/s/boss", "ASK"));
        assert!(
            m.text.contains("--all") && m.text.contains("INFO hi") && m.text.contains("4 agents")
        );
        let m = forward(&s, "agent:h1/s/b", "--all", 4, "INFO", "x", "hi").unwrap();
        assert_eq!(m.to, COORDINATOR);
    }

    fn told(s: &mut State, from: &str, to: &str, reference: &str, mins: i64) {
        s.recent_tells.push(crate::state::RecentTell {
            from: from.into(),
            to: to.into(),
            kind: "INFO".into(),
            reference: reference.into(),
            text: "hi".into(),
            ts: now() - Duration::minutes(mins),
        });
    }

    fn looped(s: &State, from: &str, to: &str, reference: &str, mins: i64) -> bool {
        is_loop(
            s,
            from,
            to,
            "INFO",
            reference,
            "hi",
            now() + Duration::minutes(mins),
        )
    }

    #[test]
    fn the_same_text_to_a_fourth_agent_is_a_loop() {
        let mut s = fleet();
        let from = "agent:h1/s/b";
        for to in ["x1", "x2", "x3"] {
            told(&mut s, from, &format!("agent:h2/s/{to}"), "x", 2);
        }
        assert!(looped(&s, from, "agent:h2/s/c", "x", 0));
        assert!(!is_loop(
            &s,
            from,
            "agent:h2/s/c",
            "INFO",
            "x",
            "other",
            now()
        ));
        assert!(!looped(&s, from, "agent:h2/s/c", "x", 20), "window over");
        assert!(
            !looped(&s, from, "agent:h2/s/c", "y", 0),
            "another ref is another tell"
        );
        assert!(
            !looped(&s, "agent:h1/s/boss", "agent:h2/s/c", "x", 0),
            "a broadcaster"
        );
        let ask = loop_forward(&s, from, "INFO", "x", "hi", now()).unwrap();
        assert_eq!(ask.kind, "ASK");
        assert!(!ask.text.contains("broadcast  "), "{}", ask.text);
        s.recent_tells.push(crate::state::RecentTell {
            from: from.into(),
            to: ask.to.clone(),
            kind: "ASK".into(),
            reference: "x".into(),
            text: ask.text.clone(),
            ts: now(),
        });
        assert!(
            loop_forward(&s, from, "INFO", "x", "hi", now()).is_none(),
            "once per text"
        );
    }

    #[test]
    fn the_lead_the_coordinator_and_the_agents_of_the_task_are_not_a_loop_and_not_counted() {
        let mut s = fleet();
        let from = "agent:h1/s/b";
        role(&mut s, from, Level::Implementer, Some("agent:h1/s/boss"));
        for to in ["x1", "x2"] {
            told(&mut s, from, &format!("agent:h2/s/{to}"), "x", 2);
        }
        // to the coordinator by id and by role: never a loop, and not a head in the count
        told(&mut s, from, "agent:h1/s/boss", "x", 1);
        assert!(!looped(&s, from, COORDINATOR, "x", 0));
        assert!(!looped(&s, from, "agent:h1/s/boss", "x", 0));
        assert!(
            !looped(&s, from, "agent:h2/s/c", "x", 0),
            "only 2 real others"
        );
        // a reviewer is spawned without an issue: it shares the worker's lead
        up(&mut s, "agent:h1/s/rev", Some(("o/r", 9, "/w/rev")));
        s.spawns.get_mut("agent:h1/s/rev").unwrap().request.issue = None;
        role(
            &mut s,
            "agent:h1/s/rev",
            Level::Implementer,
            Some("agent:h1/s/boss"),
        );
        told(&mut s, from, "agent:h2/s/x3", "x", 2);
        assert!(looped(&s, from, "agent:h2/s/c", "x", 0));
        assert!(
            !looped(&s, from, "agent:h1/s/rev", "x", 0),
            "same lead: same task"
        );
        assert!(same_task(&s, "agent:h1/s/rev", from));
    }

    #[test]
    fn an_agent_with_no_repo_is_only_in_all_even_when_it_holds_a_lock() {
        let mut s = fleet();
        // in the tree (a role chained to the root) but with no repo: still only --all reaches it.
        role(
            &mut s,
            "agent:h2/s/obs",
            Level::Implementer,
            Some("agent:h1/s/boss"),
        );
        s.first_cwd
            .insert("agent:h2/s/obs".into(), "/home/me".into());
        let hold = |cwd: &str| Hold {
            pid: 1,
            cwd: Some(cwd.into()),
            scope: None,
            since: now(),
        };
        s.resources.insert(
            "h2:sim".into(),
            Resource {
                host: "h2".into(),
                resource: "sim".into(),
                holder: Some(hold("/w/c")),
                waiting: vec![hold("/home/me/proj")],
            },
        );
        let c = Checkouts::new();
        let aud = Audience::Holders {
            resource: "sim".into(),
            host: None,
        };
        assert_eq!(ids(resolve(&s, &aud, "", &c).to), ["c"]);
        assert_eq!(
            ids(resolve(&s, &Audience::Host("h2".into()), "", &c).to),
            ["c"]
        );
        assert!(ids(resolve(&s, &Audience::All, "", &c).to).contains(&"obs".to_string()));
        let notify = vec!["sim".to_string()];
        // c is the old holder and obs has no repo: nobody is left to hear
        assert!(lock_notice(&s, "h2", "sim", &hold("/elsewhere"), &notify, &c).is_none());
    }

    #[test]
    fn a_lock_grant_rings_holders_waiters_and_repo_agents_but_not_the_new_holder() {
        let mut s = fleet();
        let hold = |pid, cwd: &str| Hold {
            pid,
            cwd: Some(cwd.into()),
            scope: Some("gate".into()),
            since: now(),
        };
        s.resources.insert(
            "h1:mac-sim".into(),
            Resource {
                host: "h1".into(),
                resource: "mac-sim".into(),
                holder: Some(hold(1, "/w/a")),
                waiting: vec![hold(2, "/w/b")],
            },
        );
        let notify = vec!["mac-sim".to_string(), "repo:o/other".to_string()];
        let (to, text) = lock_notice(
            &s,
            "h1",
            "mac-sim",
            &hold(1, "/w/a"),
            &notify,
            &Checkouts::new(),
        )
        .unwrap();
        assert_eq!(ids(to), ["b", "c"]);
        assert!(text.contains("mac-sim") && text.contains("by a") && text.contains("gate"));
        // the replica still shows the old holder (a): a grant to b does not ring a
        let (to, _) = lock_notice(
            &s,
            "h1",
            "mac-sim",
            &hold(2, "/w/b"),
            &notify,
            &Checkouts::new(),
        )
        .unwrap();
        assert_eq!(ids(to), ["c"]);
        assert!(
            lock_notice(
                &s,
                "h1",
                "mac-sim",
                &hold(1, "/w/a"),
                &[],
                &Checkouts::new()
            )
            .is_none()
        );
    }
}
