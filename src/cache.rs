//! Agent-named cache directories left outside the fleet's scratch dir.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::state::State;

/// The legacy per-user cache root agents wrote beside their fleet scratch: `~/.cache` on
/// Linux and macOS alike (the issue this cleans predates per-agent XDG cache homes), or
/// `AGENT_FLEET_CACHE_ROOT` when set and non-empty.
pub fn root() -> Option<PathBuf> {
    root_from(std::env::var_os("AGENT_FLEET_CACHE_ROOT"))
}

fn root_from(env: Option<std::ffi::OsString>) -> Option<PathBuf> {
    if let Some(r) = env.filter(|r| !r.is_empty()) {
        return Some(PathBuf::from(r));
    }
    if cfg!(test) {
        // A test's retire or doctor never scans, much less removes, the real user cache.
        let t = format!("{:?}", std::thread::current().id()).replace(['(', ')'], "");
        return Some(
            std::env::temp_dir().join(format!("agent-fleet-cache-test-{}-{t}", std::process::id())),
        );
    }
    directories::BaseDirs::new().map(|b| b.home_dir().join(".cache"))
}

/// Shared tool caches no agent name ever owns, whatever an agent is called (a prefix match).
const NEVER_AN_AGENTS: &[&str] = &[
    "agent-fleet",
    "cargo",
    "chromium",
    "claude",
    "codex",
    "devin",
    "go-build",
    "google-chrome",
    "huggingface",
    "ms-playwright",
    "node-gyp",
    "pip",
    "pnpm",
    "pre-commit",
    "puppeteer",
    "typescript",
    "uv",
    "yarn",
];

/// One cache directory attributed to a fleet-spawned agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owned {
    /// The full agent id its spawn record carries.
    pub agent: String,
    pub path: PathBuf,
}

/// An owned cache directory with its recursive byte size (files only, symlinks not followed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub agent: String,
    pub path: PathBuf,
    pub bytes: u64,
}

/// The agent name part of `agent:<host>/<session>/<name>`; `None` for a malformed id or one
/// whose last parts would escape a directory.
pub fn name_of(agent: &str) -> Option<&str> {
    let mut it = agent.rsplit('/');
    let (name, session) = (it.next()?, it.next()?);
    it.next()?;
    let ok = |s: &str| !s.is_empty() && s != "." && s != ".." && !s.contains('/');
    (ok(name) && ok(session)).then_some(name)
}

/// The one agent name a cache directory is attributed to among `names`. Two matching claimants —
/// possible when one agent's name is another's prefix (`dv-1` and `dv-1-shots` both match
/// `dv-1-shots`) — make the directory unowned: a removal must never guess which agent made it.
pub fn owner_name<'a>(dir_name: &str, names: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    let mut matching = names.into_iter().filter(|name| matches(dir_name, name));
    let one = matching.next()?;
    (matching.next().is_none()).then_some(one)
}

/// Whether a direct cache-dir name belongs to agent `name`: exact, or the name followed by
/// `-` or `.` (`dv-1`, `dv-1-shots`, `dv-1.old`; never `dv-10` or `dv-1x`).
pub fn matches(dir_name: &str, name: &str) -> bool {
    dir_name == name
        || dir_name
            .strip_prefix(name)
            .is_some_and(|rest| rest.starts_with('-') || rest.starts_with('.'))
}

/// Whether a linked worktree's directory name is agent `name`'s own: `matches`, or one that ends
/// `-<name>` (`<repo>-check-<name>`). A name without a `-` claims nothing (`spawn_names`).
pub fn tree_claims(dir_name: &str, name: &str) -> bool {
    name.contains('-') && (matches(dir_name, name) || dir_name.ends_with(&format!("-{name}")))
}

/// `tree_claims`, or the name's compact form (dashes dropped: `dv-1050` → `dv1050`) as a whole
/// `-`-separated token at the start or end of `dir_name` (`dv1050-check-<sha8>`). A compact form
/// under 4 chars claims nothing.
pub fn name_claims(dir_name: &str, name: &str) -> bool {
    if tree_claims(dir_name, name) {
        return true;
    }
    let c = name.replace('-', "");
    name.contains('-')
        && c.len() >= 4
        && (dir_name == c
            || dir_name
                .strip_prefix(&c)
                .is_some_and(|r| r.starts_with('-'))
            || dir_name.strip_suffix(&c).is_some_and(|r| r.ends_with('-')))
}

/// The agent a tree directory named `dir_name` belongs to: the one agent id the log knows (any
/// host, up or down, spawned or asked for) whose name `name_claims` it. Two claimants, the same
/// short name on two hosts too, make it nobody's.
pub fn tree_owner(s: &State, dir_name: &str) -> Option<String> {
    let ids: BTreeSet<&str> = s
        .spawns
        .values()
        .map(|sp| sp.request.agent.as_str())
        .chain(s.spawned.iter().map(String::as_str))
        .chain(s.agents.keys().map(String::as_str))
        .chain(s.agents.away_ids().map(String::as_str))
        .collect();
    let mut claim = ids
        .into_iter()
        .filter(|id| name_of(id).is_some_and(|n| name_claims(dir_name, n)));
    let one = claim.next()?;
    claim.next().is_none().then(|| one.to_string())
}

fn direct_dirs(root: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_dir()))
        .collect();
    out.sort();
    out
}

/// A removed cache dir: its bytes, and the user's processes the probe could not look into
/// (`scan::Probe::unseen`), which a caller names in its note.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Freed {
    pub bytes: u64,
    pub unseen: Vec<u32>,
}

impl Freed {
    /// The note a removal leaves when some process could not be looked into, else None.
    pub fn note(&self, dir: &Path) -> Option<String> {
        (!self.unseen.is_empty()).then(|| {
            let pids: Vec<String> = self.unseen.iter().map(u32::to_string).collect();
            format!(
                "{} removed; pids {} unreadable, not checked",
                dir.display(),
                pids.join(" ")
            )
        })
    }
}

/// Remove one cache directory when no live process has it or anything under it open.
/// `Ok(Some(_))` is a removal (0 bytes for one already gone), `Ok(None)` a busy directory left
/// alone. A symlink is never removed: attribution only ever names real direct directories.
pub async fn remove_unused(dir: &Path) -> Result<Option<Freed>, String> {
    remove_unused_with(dir, crate::scan::open_in).await
}

/// The probe runs twice: on the dir, then on it moved aside under a dot-name no agent matches.
/// The move closes the window the first probe leaves open (whatever opens the old name after
/// it gets a fresh dir), and the second probe sees any holder that got in before it: open fds
/// follow the rename. Busy or unproven then, it is moved back and left.
pub(crate) async fn remove_unused_with(
    dir: &Path,
    probe: impl AsyncFn(&Path) -> Result<crate::scan::Probe, String>,
) -> Result<Option<Freed>, String> {
    let meta = match std::fs::symlink_metadata(dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Some(Freed {
                bytes: 0,
                unseen: Vec::new(),
            }));
        }
        Err(e) => return Err(format!("stat {}: {e}", dir.display())),
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(format!("{} is not a real directory", dir.display()));
    }
    // A linked worktree's `.git` is a file: deleted bare, it would stay registered.
    if dir.join(".git").is_file() {
        return Err(format!(
            "{} is a linked git worktree, never deleted bare",
            dir.display()
        ));
    }
    // lsof escapes non-ASCII and control bytes in the names it prints: such a path could never
    // match its table, so "nobody has it open" would be unproven.
    let plain = dir
        .to_str()
        .is_some_and(|p| p.chars().all(|c| c.is_ascii() && !c.is_ascii_control()));
    let Some(name) = dir.file_name().and_then(|n| n.to_str()).filter(|_| plain) else {
        return Err(format!("{} is not plain ASCII", dir.display()));
    };
    let bytes = crate::tmpdir::size(dir);
    let first = probe(dir).await?;
    if !first.holders.is_empty() {
        return Ok(None);
    }
    // ponytail: a crash between the move and the removal leaves the dot-dir; nothing names it.
    let aside = dir.with_file_name(format!(".{name}.agent-fleet-removing"));
    std::fs::rename(dir, &aside).map_err(|e| format!("move {} aside: {e}", dir.display()))?;
    let back = || {
        std::fs::rename(&aside, dir).map_err(|e| {
            format!(
                "{} busy or unproven, and moving it back failed, left at {}: {e}",
                dir.display(),
                aside.display()
            )
        })
    };
    match probe(&aside).await {
        Ok(second) if second.holders.is_empty() => {
            let mut unseen = first.unseen;
            unseen.extend(second.unseen);
            unseen.sort_unstable();
            unseen.dedup();
            std::fs::remove_dir_all(&aside)
                .map(|()| Some(Freed { bytes, unseen }))
                .map_err(|e| format!("remove {}: {e}", aside.display()))
        }
        Ok(_) => back().map(|()| None),
        Err(e) => {
            back()?;
            Err(e)
        }
    }
}

/// Every short cache-dir name an agent on this host claims, mapped to the one agent id it is
/// attributed to, or None when it cannot be. Claimants are successful spawns (the record, or
/// the compact `spawned` proof that outlives it), spawns still in flight and live agents; only
/// a name exactly one claimant holds, and a successful spawn proves, is attributed. An
/// unattributed name still claims: a dir it matches is never pinned on an overlapping name.
/// A short agent name can be reused on a different server.
/// A name without a `-` claims nothing: `go`, `uv` or `node` would otherwise own the shared
/// `go-build`, `uv` or `node-gyp` tool caches.
pub fn spawn_names(s: &State, host: &str) -> BTreeMap<String, Option<String>> {
    names_on(s, Some(host))
}

fn names_on(s: &State, host: Option<&str>) -> BTreeMap<String, Option<String>> {
    let mut claims: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut proven: BTreeSet<&str> = BTreeSet::new();
    let on_host = |id: &str| host.is_none_or(|h| crate::state::agent_host(id) == Some(h));
    for sp in s
        .spawns
        .values()
        .filter(|sp| host.is_none_or(|h| sp.request.host == h))
    {
        match sp.result() {
            Some(r) if !r.ok => continue,
            Some(_) => {
                proven.insert(&sp.request.agent);
            }
            None => {}
        }
        claims_of(&mut claims, &sp.request.agent);
    }
    for id in s.spawned.iter().filter(|id| on_host(id)) {
        proven.insert(id);
        claims_of(&mut claims, id);
    }
    for id in s.agents.keys().filter(|id| on_host(id)) {
        claims_of(&mut claims, id);
    }
    claims
        .into_iter()
        .map(|(name, ids)| {
            let one = ids
                .iter()
                .next()
                .filter(|id| ids.len() == 1 && proven.contains(*id));
            (name.to_string(), one.map(|id| id.to_string()))
        })
        .collect()
}

fn claims_of<'a>(claims: &mut BTreeMap<&'a str, BTreeSet<&'a str>>, id: &'a str) {
    if let Some(name) = name_of(id).filter(|n| n.contains('-')) {
        claims.entry(name).or_default().insert(id);
    }
}

/// Whether `agent` is up or a spawn under its id is still in flight: its caches are in use,
/// or about to be reused by the respawn.
pub fn in_use(s: &State, agent: &str) -> bool {
    s.agents.contains_key(agent) || respawning(s, agent)
}

pub fn respawning(s: &State, agent: &str) -> bool {
    s.spawns.values().any(|sp| {
        // The short name too, as `spawn::find_spawn` matches it (#534).
        (sp.request.agent == agent || crate::spawn::short(&sp.request.agent) == agent)
            && sp.result().is_none()
    })
}

/// The cache dirs under `root` that `agent` alone is proven to own (`owned_in`): what a
/// retire takes. A dir another spawned agent's name also matches stays, and so does every dir
/// of an agent no spawn proves. Nothing while a respawn under the id is in flight, nor while
/// the agent is up unless `up_ok` (the retire of the agent itself, before its pane closes).
pub fn owned_by(s: &State, host: &str, root: &Path, agent: &str, up_ok: bool) -> Vec<PathBuf> {
    if respawning(s, agent) || (!up_ok && s.agents.contains_key(agent)) {
        return Vec::new();
    }
    owned_in(s, host, root)
        .into_iter()
        .filter(|o| o.agent == agent)
        .map(|o| o.path)
        .collect()
}

/// The fleet-spawned agents' cache dirs directly under `root`, attributed through successful
/// spawn records on `host`. A short name two sessions share is ambiguous and attributed to
/// neither: a cache removal must never guess which agent made it.
pub fn owned_in(s: &State, host: &str, root: &Path) -> Vec<Owned> {
    let names = spawn_names(s, host);
    // The fleet's own scratch base (`~/.cache/agent-fleet/tmp` on Linux) holds every live
    // agent's TMPDIR: no name ever owns the dir above it.
    let base = crate::tmpdir::base();
    direct_dirs(root)
        .into_iter()
        .filter(|path| !base.as_deref().is_some_and(|b| b.starts_with(path)))
        // A linked worktree (`<name>-gates`) is a retire's extra tree, never a cache dir.
        .filter(|path| !path.join(".git").is_file())
        .filter(|path| {
            path.file_name().is_some_and(|n| {
                let n = n.to_string_lossy();
                !NEVER_AN_AGENTS.iter().any(|d| n.starts_with(d))
            })
        })
        .filter_map(|path| {
            let dir = path.file_name()?.to_string_lossy();
            let name = owner_name(&dir, names.keys().map(String::as_str))?;
            Some(Owned {
                agent: names[name].clone()?,
                path: path.clone(),
            })
        })
        .collect()
}
/// Every owned cache directory under `root`, with its recursive file-byte size measured. An
/// empty one is still a leftover directory: doctor can name it and `--apply` reap it.
pub fn entries_in(s: &State, host: &str, root: &Path) -> Vec<Entry> {
    owned_in(s, host, root)
        .into_iter()
        .map(|o| {
            let bytes = crate::tmpdir::size(&o.path);
            Entry {
                agent: o.agent,
                path: o.path,
                bytes,
            }
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    #[test]
    fn a_short_name_is_guarded_like_its_id() {
        let mut s = crate::state::State::default();
        let mut sp = spawn("agent:h/s/a", "h", true);
        sp.set_answer_for_test(None, None);
        s.spawns.insert("p".into(), sp);
        assert!(super::in_use(&s, "a"));
    }

    use super::*;
    use crate::event::{SpawnRequested, SpawnResult};
    use crate::state::{Spawn, State};
    use chrono::Utc;
    use std::path::Path;

    pub(crate) fn spawn(agent: &str, host: &str, ok: bool) -> Spawn {
        let name = agent.rsplit('/').next().unwrap().to_string();
        let session = agent.rsplit('/').nth(1).unwrap().to_string();
        crate::state::Spawn::requested(
            SpawnRequested {
                model_role: None,
                name,
                agent: agent.into(),
                host: host.into(),
                session,
                repo: "owner/repo".into(),
                issue: Some(1),
                branch: "branch".into(),
                profile: "devin".into(),
                brief: "brief".into(),
                level: None,
                lead: None,
                worktree: None,
                in_place: false,
                replaces: None,
                handoff: None,
                expect: None,
                why: "test".into(),
            },
            "agent:h/s/coord".into(),
            "default".into(),
            Utc::now(),
        )
        .with_answer_for_test(
            Some(SpawnResult {
                detail: None,
                agent: agent.into(),
                ok,
                pane: Some("1:1".into()),
                worktree: Some("/w".into()),
                error: None,
            }),
            Some(Utc::now()),
        )
    }

    #[test]
    fn an_agent_cache_name_is_exact_or_dashed_or_dotted_after_the_name() {
        for (dir, agent, want) in [
            ("dv-1", "dv-1", true),
            ("dv-1-shots", "dv-1", true),
            ("dv-1-shots.2", "dv-1", true),
            ("dv-1.old", "dv-1", true),
            ("dv-10", "dv-1", false),
            ("dv-1x", "dv-1", false),
            ("other-dv-1", "dv-1", false),
            ("dv-1", "dv-10", false),
        ] {
            assert_eq!(matches(dir, agent), want, "{dir} vs {agent}");
        }
    }

    #[test]
    fn owned_dirs_are_proven_by_a_successful_spawn_record_on_this_host() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        for dir in [
            "dv-1-shots",
            "dv-1-shots.2",
            "dv-10",
            "dv-2-book",
            "dv-3-book",
            "google-chrome-headless",
        ] {
            std::fs::create_dir(root.join(dir)).unwrap();
        }
        std::fs::write(root.join("dv-1-flat"), "a file is not a cache dir").unwrap();
        std::os::unix::fs::symlink(root.join("dv-1-shots"), root.join("dv-1-link")).unwrap();

        let mut s = State::default();
        s.spawns
            .insert("a".into(), spawn("agent:h/s/dv-1", "h", true));
        s.spawns
            .insert("b".into(), spawn("agent:h/s/dv-2", "h", false));
        s.spawns
            .insert("c".into(), spawn("agent:h/s/dv-3", "other-host", true));

        let got: Vec<(String, String)> = owned_in(&s, "h", root)
            .into_iter()
            .map(|o| {
                (
                    o.agent,
                    o.path.file_name().unwrap().to_string_lossy().into_owned(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("agent:h/s/dv-1".to_string(), "dv-1-shots".to_string()),
                ("agent:h/s/dv-1".to_string(), "dv-1-shots.2".to_string()),
            ]
        );
    }

    #[test]
    fn overlapping_agent_names_make_a_cache_name_ambiguous() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawns
            .insert("a".into(), spawn("agent:h/s/dv-1", "h", true));
        s.spawns
            .insert("b".into(), spawn("agent:h/s/dv-1-shots", "h", true));
        assert!(
            owned_in(&s, "h", d.path()).is_empty(),
            "dv-1-shots can be dv-1's `-shots` cache or dv-1-shots' own: never guess"
        );
    }

    #[test]
    fn the_compact_spawned_proof_attributes_a_cache_after_the_record_prunes() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawned.insert("agent:h/s/dv-1".into());
        let got = owned_in(&s, "h", d.path());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].agent, "agent:h/s/dv-1");
    }

    #[test]
    fn a_short_name_shared_by_two_sessions_is_not_attributed() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawns
            .insert("a".into(), spawn("agent:h/one/dv-1", "h", true));
        s.spawns
            .insert("b".into(), spawn("agent:h/two/dv-1", "h", true));
        assert!(owned_in(&s, "h", d.path()).is_empty());
    }

    #[test]
    fn entries_include_an_empty_owned_dir_so_apply_can_reap_it() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawns
            .insert("a".into(), spawn("agent:h/s/dv-1", "h", true));
        let got = entries_in(&s, "h", d.path());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].bytes, 0);
    }

    #[tokio::test]
    async fn remove_unused_removes_a_cache_dir_and_reports_its_bytes() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-shots");
        std::fs::create_dir_all(cache.join("deep")).unwrap();
        std::fs::write(cache.join("deep/x"), vec![0u8; 17]).unwrap();
        assert_eq!(
            remove_unused(&cache).await.map(|f| f.map(|f| f.bytes)),
            Ok(Some(17))
        );
        assert!(!cache.exists());
        assert_eq!(
            remove_unused(&cache).await.map(|f| f.map(|f| f.bytes)),
            Ok(Some(0)),
            "already gone is fine"
        );
    }

    #[tokio::test]
    async fn remove_unused_leaves_a_dir_a_process_has_open() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-shots");
        std::fs::create_dir(&cache).unwrap();
        let file = cache.join("x");
        std::fs::write(&file, "x").unwrap();
        // The reader leaves by itself; the removal check runs while its input file is open.
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!("sleep 2 < '{}'", file.display()))
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(remove_unused(&cache).await, Ok(None), "{cache:?}");
        assert!(cache.exists(), "a busy cache is left alone");
        child.wait().unwrap();
    }

    #[tokio::test]
    async fn remove_unused_never_removes_what_the_process_probe_could_not_prove_unused() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-shots");
        std::fs::create_dir(&cache).unwrap();
        let err = remove_unused_with(&cache, async |_: &Path| Err("probe timed out".to_string()))
            .await
            .expect_err("an unknown process table is not permission to remove");
        assert!(err.contains("probe timed out"), "{err}");
        assert!(cache.exists(), "an unproven cache is left alone");
    }

    #[test]
    fn owned_by_takes_only_what_the_agent_alone_is_proven_to_own() {
        let d = tempfile::tempdir().unwrap();
        for dir in ["dv-1", "dv-1-a", "dv-1.a", "dv-10", "dv-1-shots"] {
            std::fs::create_dir(d.path().join(dir)).unwrap();
        }
        let mut s = State::default();
        s.spawns
            .insert("a".into(), spawn("agent:h/s/dv-1", "h", true));
        s.spawns
            .insert("b".into(), spawn("agent:h/s/dv-1-shots", "h", true));
        let names = |v: Vec<PathBuf>| -> Vec<String> {
            v.into_iter()
                .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
                .collect()
        };
        assert_eq!(
            names(owned_by(&s, "h", d.path(), "agent:h/s/dv-1", false)),
            vec!["dv-1", "dv-1-a", "dv-1.a"],
            "dv-1-shots may be the live dv-1-shots' own cache: never taken by dv-1's retire"
        );
        assert!(
            owned_by(&s, "h", d.path(), "agent:h/s/dv-9", false).is_empty(),
            "no spawn proof, nothing to take"
        );
        s.spawns
            .insert("c".into(), spawn("agent:h/two/dv-1", "h", true));
        assert!(
            owned_by(&s, "h", d.path(), "agent:h/s/dv-1", false).is_empty(),
            "a short name two sessions share is attributed to neither"
        );
        assert!(
            owned_by(
                &s,
                "h",
                Path::new("/definitely/missing"),
                "agent:h/s/dv-1",
                false
            )
            .is_empty()
        );
    }

    #[test]
    fn a_live_unspawned_agent_or_a_spawn_in_flight_makes_a_name_ambiguous() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawned.insert("agent:h/one/dv-1".into());
        assert_eq!(owned_in(&s, "h", d.path()).len(), 1);
        // An adopted agent (no spawn proof) with the same short name, in another session.
        s.agents.insert(
            "agent:h/two/dv-1".into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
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
        assert!(owned_in(&s, "h", d.path()).is_empty(), "live claimant");
        s.agents.clear();
        // A spawn of an overlapping name, not yet answered.
        let mut sp = spawn("agent:h/one/dv-1-shots", "h", true);
        sp.set_result_for_test(None);
        s.spawns.insert("p".into(), sp);
        assert!(owned_in(&s, "h", d.path()).is_empty(), "in-flight claimant");
    }

    #[test]
    fn owned_by_takes_nothing_from_an_agent_up_or_being_respawned() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawned.insert("agent:h/s/dv-1".into());
        let id = "agent:h/s/dv-1";
        assert_eq!(owned_by(&s, "h", d.path(), id, false).len(), 1);
        s.agents.insert(
            id.into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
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
        assert!(owned_by(&s, "h", d.path(), id, false).is_empty(), "up");
        assert_eq!(
            owned_by(&s, "h", d.path(), id, true).len(),
            1,
            "the retire of the agent itself, while its pane still stands"
        );
        let mut sp = spawn(id, "h", true);
        sp.set_result_for_test(None);
        s.spawns.insert("again".into(), sp);
        assert!(
            owned_by(&s, "h", d.path(), id, true).is_empty(),
            "a respawn under the same id is about to reuse it"
        );
    }

    #[test]
    fn well_known_tool_caches_are_never_an_agents() {
        let d = tempfile::tempdir().unwrap();
        for dir in [
            "ms-playwright",
            "go-build",
            "node-gyp",
            "pre-commit",
            "google-chrome-headless",
            "agent-fleet",
        ] {
            std::fs::create_dir(d.path().join(dir)).unwrap();
        }
        let mut s = State::default();
        for id in [
            "agent:h/s/ms-playwright",
            "agent:h/s/go-build",
            "agent:h/s/node-gyp",
            "agent:h/s/pre-commit",
            "agent:h/s/google-chrome",
            "agent:h/s/agent-fleet",
        ] {
            s.spawned.insert(id.into());
        }
        assert!(owned_in(&s, "h", d.path()).is_empty());
    }

    #[test]
    fn the_cache_root_env_override_wins() {
        assert_eq!(
            root_from(Some("/c/root".into())),
            Some(PathBuf::from("/c/root"))
        );
        assert_ne!(root_from(None), Some(PathBuf::from("/c/root")));
        assert_ne!(root_from(Some("".into())), Some(PathBuf::new()));
    }

    #[tokio::test]
    async fn a_process_the_probe_could_not_look_into_is_named_not_obeyed() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-shots");
        std::fs::create_dir(&cache).unwrap();
        let got = remove_unused_with(&cache, async |_: &Path| {
            Ok(crate::scan::Probe {
                holders: vec![],
                unseen: vec![41],
            })
        })
        .await
        .unwrap()
        .expect("removed");
        assert!(!cache.exists());
        let note = got.note(&cache).unwrap();
        assert!(note.contains("pids 41 unreadable"), "{note}");
        let busy = d.path().join("dv-1-book");
        std::fs::create_dir(&busy).unwrap();
        // The process that names the dir in its argv is a holder (scan's job): left alone.
        let got = remove_unused_with(&busy, async |_: &Path| {
            Ok(crate::scan::Probe {
                holders: vec![41],
                unseen: vec![],
            })
        })
        .await;
        assert_eq!(got, Ok(None));
        assert!(busy.exists());
    }

    #[tokio::test]
    async fn a_cache_busy_once_moved_aside_is_put_back_and_left() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-shots");
        std::fs::create_dir(&cache).unwrap();
        let seen = std::sync::Mutex::new(Vec::new());
        // Unused under its name; a holder shows up on the second look, at the aside path.
        let got = remove_unused_with(&cache, async |p: &Path| {
            let mut v = seen.lock().unwrap();
            v.push(p.to_path_buf());
            Ok(crate::scan::Probe {
                holders: if v.len() == 1 { vec![] } else { vec![7] },
                unseen: vec![],
            })
        })
        .await;
        assert_eq!(got, Ok(None));
        assert!(cache.exists(), "put back under its own name");
        let seen = seen.into_inner().unwrap();
        assert_eq!(seen.len(), 2, "probed before and after the move");
        assert_eq!(seen[0], cache);
        assert_ne!(seen[1], cache);
        assert_eq!(
            std::fs::read_dir(d.path()).unwrap().count(),
            1,
            "no aside left"
        );
    }

    #[test]
    fn a_name_without_a_dash_claims_no_shared_tool_cache() {
        let d = tempfile::tempdir().unwrap();
        for dir in ["go-build", "uv", "node-gyp"] {
            std::fs::create_dir(d.path().join(dir)).unwrap();
        }
        let mut s = State::default();
        for (k, a) in [
            ("a", "agent:h/s/go"),
            ("b", "agent:h/s/uv"),
            ("c", "agent:h/s/node"),
        ] {
            s.spawns.insert(k.into(), spawn(a, "h", true));
        }
        assert!(owned_in(&s, "h", d.path()).is_empty());
    }

    #[tokio::test]
    async fn remove_unused_refuses_a_path_the_probe_cannot_match_byte_for_byte() {
        let d = tempfile::tempdir().unwrap();
        let cache = d.path().join("dv-1-sh\u{e9}ts");
        std::fs::create_dir(&cache).unwrap();
        let err = remove_unused_with(&cache, async |_: &Path| Ok(crate::scan::Probe::default()))
            .await
            .expect_err("lsof escapes non-ASCII bytes: a match could never be proven");
        assert!(err.contains("not plain ASCII"), "{err}");
        assert!(cache.exists());
    }

    #[tokio::test]
    async fn remove_unused_refuses_a_symlink_or_a_file() {
        let d = tempfile::tempdir().unwrap();
        let real = d.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::write(real.join("x"), "x").unwrap();
        let link = d.path().join("dv-1-link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let file = d.path().join("dv-1-file");
        std::fs::write(&file, "x").unwrap();
        for p in [&link, &file] {
            assert!(
                remove_unused_with(p, async |_: &Path| Ok(crate::scan::Probe::default()))
                    .await
                    .is_err()
            );
            assert!(p.exists());
        }
        assert!(real.join("x").exists());
    }

    #[test]
    fn a_tree_is_the_one_agent_whose_full_or_compact_name_claims_it() {
        let mut s = State::default();
        for id in [
            "agent:a/s/dv-1050",
            "agent:a/s/dv-1",
            "agent:a/s/dv-10",
            "agent:a/s/x-1",
        ] {
            s.spawned.insert(id.into());
        }
        // The same short name on two hosts: neither owns what it claims.
        s.spawned.insert("agent:a/s/r-2000".into());
        s.agents.insert_away("agent:b/s/r-2000".into(), Utc::now());
        let owner = |dir: &str| tree_owner(&s, dir);
        for (dir, want) in [
            ("dv-1050-check", Some("agent:a/s/dv-1050")),
            ("co-check-dv-1050", Some("agent:a/s/dv-1050")),
            ("dv1050-check-1a2b3c4d", Some("agent:a/s/dv-1050")),
            ("dv1050", Some("agent:a/s/dv-1050")),
            ("co-check-dv1050", Some("agent:a/s/dv-1050")),
            ("dv-1-check", Some("agent:a/s/dv-1")),
            ("dv-10-check", Some("agent:a/s/dv-10")),
            ("dv10-check", Some("agent:a/s/dv-10")),
            // A compact name under 4 chars claims nothing (`dv1`, `x1`).
            ("dv1-check", None),
            ("x1-check", None),
            // Not a whole token at the start or end.
            ("dv10500-check", None),
            ("a-dv1050-b", None),
            ("r-2000-check", None),
            ("r2000-check", None),
        ] {
            assert_eq!(owner(dir).as_deref(), want, "{dir}");
        }
    }

    #[tokio::test]
    async fn remove_unused_never_bare_deletes_a_linked_worktree() {
        // `~/.cache/<name>-gates` can be a linked worktree: a bare delete leaves it registered
        // in its repository. A retire takes it with `git worktree remove` (`retire::extras`).
        let d = tempfile::tempdir().unwrap();
        let tree = d.path().join("dv-1-gates");
        std::fs::create_dir(&tree).unwrap();
        std::fs::write(
            tree.join(".git"),
            "gitdir: /elsewhere/.git/worktrees/dv-1-gates\n",
        )
        .unwrap();
        let err = remove_unused_with(&tree, async |_: &Path| Ok(crate::scan::Probe::default()))
            .await
            .expect_err("a linked worktree is not a cache dir to delete");
        assert!(err.contains("linked git worktree"), "{err}");
        assert!(tree.join(".git").exists());
    }

    #[test]
    fn a_linked_worktree_under_the_cache_root_is_no_agents_cache_dir() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dv-1-gates")).unwrap();
        std::fs::write(d.path().join("dv-1-gates/.git"), "gitdir: /x\n").unwrap();
        std::fs::create_dir(d.path().join("dv-1-shots")).unwrap();
        let mut s = State::default();
        s.spawned.insert("agent:h/one/dv-1".into());
        let got: Vec<_> = owned_in(&s, "h", d.path())
            .into_iter()
            .map(|o| o.path)
            .collect();
        assert_eq!(got, [d.path().join("dv-1-shots")]);
    }
}
