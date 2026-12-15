//! Claude Code's per-directory leftovers under `[retire] transcripts = "delete"` (#443): the
//! transcript folder `<config dir>/projects/<enc>` and the scratch dir `<scratch>/<enc>`,
//! where `<enc>` is the directory's canonical path with every character that is not an ASCII
//! letter or digit turned into `-` (so `_` and ` ` are `-` too, not only `/` and `.`).
//! The encoding loses which `-` was a separator: `-x-a-b` is `/x/a/b`, `/x/a-b`, `/x/a.b`,
//! `/x/a_b` and `/x/a b` alike — so a folder goes only when no decoding still exists, which is
//! proved by matching each level's real directory entries by their own encoding, never by
//! guessing.

use std::path::{Path, PathBuf};

/// Claude's truncation length: at it the folder name picks up a hash we cannot decode.
const MAX_NAME: usize = 200;

/// The folder name for `path` under `<config dir>/projects/` and the scratch root: every char
/// that is not an ASCII letter or digit a `-`.
pub fn encode(path: &str) -> String {
    path.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

/// The claude config dir the agent ran with: the profile's own `env`, else the inherited
/// `CLAUDE_CONFIG_DIR` unless the profile unsets it, else the default `~/.claude`.
pub fn config_dir(
    unset_env: &[String],
    profile_env: &std::collections::BTreeMap<String, String>,
    home: &Path,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> PathBuf {
    crate::spawn::profile_env_value(profile_env, unset_env, home, "CLAUDE_CONFIG_DIR", env)
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".claude"))
}

/// The per-uid scratch root claude names its per-directory scratch dirs under:
/// `/tmp/claude-<uid>`.
pub fn scratch_root() -> PathBuf {
    if cfg!(test) {
        // A test's sweep never reads, much less removes, the real scratchpads.
        return std::env::temp_dir()
            .join(format!("agent-fleet-scratch-test-{}", std::process::id()));
    }
    // SAFETY: getuid only reads the process's real user id.
    PathBuf::from(format!("/tmp/claude-{}", unsafe { libc::getuid() }))
}

/// The encodings a directory entry named `name` could have produced: the per-char one claude
/// documents, and for a non-ASCII name also the per-UTF-8-byte one — an accented byte-pair
/// gives `--`, so both spellings must be tried before a decoding is called absent.
fn encodings(name: &str) -> Vec<String> {
    if name.is_ascii() {
        return vec![encode(name)];
    }
    let per_byte: String = name
        .as_bytes()
        .iter()
        .map(|&b| {
            if b.is_ascii_alphanumeric() {
                b as char
            } else {
                '-'
            }
        })
        .collect();
    vec![encode(name), per_byte]
}

/// Whether any directory entry under `dir` encodes to `rest`, recursing a level whenever an
/// entry's encoding is a `-`-terminated prefix of `rest`. An unreadable directory answers
/// "found", and so does a non-UTF-8 entry name — its spelling cannot be disproved: a removal
/// that cannot prove a decoding absent keeps the folder.
fn decodes_in(dir: &Path, rest: &str) -> bool {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return true;
    };
    rd.flatten().any(|e| {
        let name = e.file_name();
        let Some(name) = name.to_str() else {
            return true;
        };
        let dir = e.path();
        encodings(name).iter().any(|enc| {
            enc == rest
                || (dir.is_dir()
                    && rest.len() > enc.len()
                    && rest.starts_with(enc.as_str())
                    && rest.as_bytes()[enc.len()] == b'-'
                    && decodes_in(&dir, &rest[enc.len() + 1..]))
        })
    })
}

/// Whether some existing path encodes to `name`: the leading `-` is `/`, then each `-` may be
/// a separator, a `.`, or a real dash or underscore — the directory listing settles which. A
/// name claude could not have written plainly — non-ASCII, or at the truncation length where a
/// hash joins — is unprovable and so counts as live: the folder stays.
pub fn exists(name: &str) -> bool {
    if !name.is_ascii() || name.len() >= MAX_NAME {
        return true;
    }
    name.strip_prefix('-')
        .is_some_and(|rest| !rest.is_empty() && decodes_in(Path::new("/"), rest))
}

/// The folder `dir` — an exact `<root>/<enc>` — removed, returning the bytes it held; `None`
/// when it is absent or a path the name encodes still exists (a main checkout, a dash-named
/// sibling, a live agent's tree).
pub fn remove_dead(dir: &Path) -> Option<u64> {
    let name = dir.file_name()?.to_string_lossy().into_owned();
    if !dir.is_dir() || exists(&name) {
        return None;
    }
    let bytes = crate::tmpdir::size(dir);
    std::fs::remove_dir_all(dir).ok().map(|_| bytes)
}

/// The leftovers a retire of `wt` takes under `[retire] transcripts = "delete"`: the exact
/// projects folder and scratch dir for `wt`'s canonical path. Empty for `keep`, a profile
/// the config does not name, or a non-claude kind.
pub fn for_agent(
    cfg: &crate::spawn::FleetConfig,
    profile: Option<&str>,
    wt: &str,
    home: &Path,
    scratch: &Path,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<PathBuf> {
    if !cfg.transcripts_delete() {
        return Vec::new();
    }
    let Some(prof) = profile.and_then(|p| cfg.profiles.get(p)) else {
        return Vec::new();
    };
    if prof.kind != "claude" {
        return Vec::new();
    }
    let name = encode(&crate::scan::real(wt));
    vec![
        config_dir(&prof.unset_env, &prof.env, home, env)
            .join("projects")
            .join(&name),
        scratch.join(&name),
    ]
}

/// The operator's home dir and the real scratch root in a live run; the per-test scratch in
/// tests so nothing real is touched.
fn live_dirs() -> (Option<PathBuf>, PathBuf) {
    if cfg!(test) {
        let t = crate::tmpdir::base();
        return (t.clone(), t.unwrap_or_else(|| PathBuf::from("/tmp")));
    }
    (
        directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf()),
        scratch_root(),
    )
}

/// `for_agent` with this process's resolution inputs (`live_dirs`) and environment, the
/// latter scrubbed under `cfg!(test)` as the spawn does.
pub fn for_agent_here(
    cfg: &crate::spawn::FleetConfig,
    profile: Option<&str>,
    wt: &str,
) -> Vec<PathBuf> {
    let (home, scratch) = live_dirs();
    let Some(home) = home else {
        return Vec::new();
    };
    for_agent(cfg, profile, wt, &home, &scratch, |v| {
        std::env::var_os(v).filter(|_| !cfg!(test))
    })
}

/// Every claude `projects` dir a sweep on this host scans: the default config dir's, plus
/// the one each claude-kind profile of each checkout's effective fleet.toml resolves to. A
/// checkout whose fleet.toml does not load contributes nothing — its folders are the next
/// sweep's business.
pub fn project_dirs<'a>(
    checkouts: impl IntoIterator<Item = &'a PathBuf>,
    machine: Option<&Path>,
    home: &Path,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<PathBuf> {
    let mut dirs = std::collections::BTreeSet::from([home.join(".claude")]);
    for c in checkouts {
        let Ok((cfg, _)) = crate::spawn::load_in(c, machine) else {
            continue;
        };
        for p in cfg.profiles.values().filter(|p| p.kind == "claude") {
            dirs.insert(config_dir(&p.unset_env, &p.env, home, &env));
        }
    }
    dirs.into_iter().map(|d| d.join("projects")).collect()
}

/// `project_dirs` with this process's home and environment (`live_dirs`, scrubbed in tests).
pub fn project_dirs_here<'a>(
    checkouts: impl IntoIterator<Item = &'a PathBuf>,
    machine: Option<&Path>,
) -> Vec<PathBuf> {
    let (home, _) = live_dirs();
    let Some(home) = home else {
        return Vec::new();
    };
    project_dirs(checkouts, machine, &home, |v| {
        std::env::var_os(v).filter(|_| !cfg!(test))
    })
}

/// What a transcript sweep removed: folder count and bytes freed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Swept {
    pub count: usize,
    pub bytes: u64,
}

/// The leftover pass of the disk sweep: each `dirs` entry is a claude `projects` dir to scan.
/// A folder goes when its name encodes a path under one of `roots` (the fleet tree roots:
/// `/tmp`, the temp dir, the cache root, the claude scratch root) whose decoding is gone,
/// `claimed` holds no live agent's encoded path for it, and `exists` proves no decoding
/// anywhere still lives.
pub fn sweep(
    dirs: &[PathBuf],
    roots: &[PathBuf],
    claimed: &std::collections::HashSet<String>,
) -> Swept {
    let mut out = Swept::default();
    let mut seen = std::collections::HashSet::new();
    for d in dirs {
        let Ok(rd) = std::fs::read_dir(d) else {
            continue;
        };
        for e in rd.flatten() {
            let path = e.path();
            if !seen.insert(path.clone()) || !path.is_dir() {
                continue;
            }
            let Some(name) = e.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if claimed.contains(&name) {
                continue;
            }
            // Fleet business only: the name encodes a relative path under a root, and that
            // decoding is gone. A folder decode-able only outside the roots stays.
            let dead = roots.iter().any(|r| {
                let enc = encode(&r.to_string_lossy());
                name.strip_prefix(&format!("{enc}-"))
                    .is_some_and(|rest| !rest.is_empty() && !decodes_in(r, rest))
            });
            if !dead {
                continue;
            }
            if let Some(b) = remove_dead(&path) {
                out.count += 1;
                out.bytes += b;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    /// `p` with the symlinks of its deepest existing ancestor resolved, the rest rejoined —
    /// the path a canonical worktree's path is spelled, for a `p` that may not exist.
    fn canon(p: &Path) -> PathBuf {
        let mut at = p.to_path_buf();
        let mut tail = Vec::new();
        while let (false, Some(parent)) = (at.exists(), at.parent().map(Path::to_path_buf)) {
            tail.push(at.file_name().unwrap().to_owned());
            at = parent;
        }
        let mut out = std::fs::canonicalize(&at).unwrap();
        for c in tail.iter().rev() {
            out.push(c);
        }
        out
    }

    /// A fleet config with a claude profile, a codex profile and the `[retire]` table `src`
    /// carries — `None` for a fleet file without one.
    fn cfg(src: Option<&str>) -> crate::spawn::FleetConfig {
        let mut f = r#"session = "s"
brief = "b.md"
[profiles.sonnet]
kind = "claude"
[profiles.x]
kind = "codex"
[[rules]]
profile = "sonnet"
"#
        .to_string();
        if let Some(t) = src {
            f.push_str(t);
        }
        crate::spawn::FleetConfig::parse(&f).unwrap()
    }

    #[test]
    fn for_agent_attaches_only_on_delete_and_a_claude_profile() {
        let keep = cfg(None); // the "keep" default: nothing is ever attached
        let del = cfg(Some("[retire]\ntranscripts = \"delete\"\n"));
        let t = tempdir().unwrap();
        let wt = canon(&t.path().join("w")).to_string_lossy().into_owned();
        for c in [&keep, &del] {
            // None and a codex-profile agent have no claude leftovers to take.
            assert!(for_agent(c, None, &wt, t.path(), t.path(), |_| None).is_empty());
            assert!(for_agent(c, Some("x"), &wt, t.path(), t.path(), |_| None).is_empty());
        }
        assert!(for_agent(&keep, Some("sonnet"), &wt, t.path(), t.path(), |_| None).is_empty());
        let got = for_agent(&del, Some("sonnet"), &wt, t.path(), t.path(), |_| None);
        let name = encode(&wt);
        assert_eq!(
            got,
            vec![
                t.path().join(".claude/projects").join(&name),
                t.path().join(&name)
            ]
        );
    }

    /// The encoded name `p`'s transcripts would use.
    fn enc(p: &Path) -> String {
        encode(&canon(p).to_string_lossy())
    }

    #[test]
    fn encode_turns_every_non_alphanumeric_into_a_dash() {
        assert_eq!(encode("/a/b.c/d-e"), "-a-b-c-d-e");
        assert_eq!(encode("/x"), "-x");
        assert_eq!(encode("a/b"), "a-b");
        // `/`, `.`, ` `, `_`, `:` — one `-` each, as claude writes them.
        assert_eq!(encode("/x/a b_c:d"), "-x-a-b-c-d");
    }

    #[test]
    fn the_config_dir_is_the_profile_env_then_the_inherited_env_unless_unset() {
        let home = Path::new("/home/x");
        let env = |v: &str| (v == "CLAUDE_CONFIG_DIR").then(|| "/cc".into());
        assert_eq!(
            config_dir(&[], &Default::default(), home, env),
            PathBuf::from("/cc")
        );
        let unset = vec!["CLAUDE_CONFIG_DIR".to_string()];
        assert_eq!(
            config_dir(&unset, &Default::default(), home, env),
            PathBuf::from("/home/x/.claude")
        );
        assert_eq!(
            config_dir(&[], &Default::default(), home, |_| None),
            PathBuf::from("/home/x/.claude")
        );
        let profile = [("CLAUDE_CONFIG_DIR".to_string(), "~/claude-work".to_string())]
            .into_iter()
            .collect();
        assert_eq!(
            config_dir(&[], &profile, home, env),
            PathBuf::from("/home/x/claude-work"),
            "the profile's own value wins over the inherited one"
        );
    }

    #[test]
    fn a_name_decodes_when_any_path_it_encodes_exists() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        for p in ["a-b", "c.d", "e/f", "g h", "i_j"] {
            std::fs::create_dir_all(root.join(p)).unwrap();
        }
        // `-…-a-b` decodes to `<root>/a-b` (a real dash), though `<root>/a/b` is absent.
        assert!(exists(&enc(&root.join("a-b"))));
        assert!(exists(&enc(&root.join("c.d"))));
        assert!(exists(&enc(&root.join("e/f"))));
        // A space or an underscore encodes to `-` like the separators do: the live `g h` and
        // `i_j` decode to their own names, `-…-g-h` and `-…-i-j`.
        assert!(exists(&enc(&root.join("g h"))));
        assert!(exists(&enc(&root.join("i_j"))));
        assert!(!exists(&enc(&root.join("gone"))));
        // A name with no leading dash is no absolute path's encoding.
        assert!(!exists("a-b"));
        assert!(!exists("-"));
        // A name too long for a plain decode (a hash joins at the limit), or one claude could
        // not have written in ASCII, counts as live.
        assert!(exists(&format!("-{}", "a".repeat(200))));
        assert!(exists(&format!("-{}-x", "a".repeat(199))));
        assert!(exists("-wé"));
    }

    #[test]
    fn a_live_underscore_or_space_path_keeps_the_shared_name() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let projects = root.join("projects");
        std::fs::create_dir_all(&projects).unwrap();
        // `<root>/a-b`, `<root>/a b`, `<root>/a_b`, `<root>/a/b` and `<root>/a.b` all encode
        // to one name; while any of them lives the folder stays.
        let folder = projects.join(enc(&root.join("a-b")));
        std::fs::create_dir_all(&folder).unwrap();
        for live in ["a_b", "a b"] {
            std::fs::create_dir_all(root.join(live)).unwrap();
            assert_eq!(remove_dead(&folder), None, "{live} lives: kept");
            std::fs::remove_dir_all(root.join(live)).unwrap();
        }
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        assert_eq!(remove_dead(&folder), None);
        std::fs::remove_dir_all(root.join("a")).unwrap();
        assert_eq!(remove_dead(&folder), Some(0), "every decoding gone");
    }

    #[test]
    fn remove_dead_takes_the_folder_only_when_every_decoding_is_gone() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let projects = root.join("projects");
        std::fs::create_dir_all(&projects).unwrap();
        let wt = root.join("a/b");
        std::fs::create_dir_all(&wt).unwrap();
        let folder = projects.join(enc(&wt));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("session.jsonl"), "x".repeat(100)).unwrap();
        // While the worktree itself lives, its transcripts stay.
        assert_eq!(remove_dead(&folder), None);
        assert!(folder.is_dir());
        // A dash-named sibling the same name encodes keeps it too.
        std::fs::remove_dir_all(&wt).unwrap();
        std::fs::create_dir_all(root.join("a-b")).unwrap();
        assert_eq!(remove_dead(&folder), None);
        std::fs::remove_dir_all(root.join("a-b")).unwrap();
        // Now every decoding is gone: the folder goes and its bytes are reported.
        assert_eq!(remove_dead(&folder), Some(100));
        assert!(!folder.exists());
        // Absent is a no-op.
        assert_eq!(remove_dead(&folder), None);
    }

    #[test]
    fn remove_dead_never_follows_a_name_prefix() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let projects = root.join("projects");
        std::fs::create_dir_all(&projects).unwrap();
        // Retiring `<root>/a` must never take the folder `<root>/a-b`, `<root>/a/b` and
        // `<root>/a.b` share under claude's encoding — one name, one folder.
        assert_eq!(enc(&root.join("a-b")), enc(&root.join("a/b")));
        assert_eq!(enc(&root.join("a-b")), enc(&root.join("a.b")));
        let gone = projects.join(enc(&root.join("a")));
        let shared = projects.join(enc(&root.join("a-b")));
        std::fs::create_dir_all(&gone).unwrap();
        std::fs::create_dir_all(&shared).unwrap();
        assert_eq!(remove_dead(&gone), Some(0));
        assert!(shared.is_dir());
    }

    #[test]
    fn sweep_takes_dead_folders_under_roots_and_keeps_the_rest() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let fleet_root = root.join("scratch");
        let projects = root.join("cfg/projects");
        std::fs::create_dir_all(&fleet_root).unwrap();
        std::fs::create_dir_all(&projects).unwrap();
        let put = |p: &Path, bytes: usize| {
            let f = projects.join(enc(p));
            std::fs::create_dir_all(&f).unwrap();
            std::fs::write(f.join("s.jsonl"), "x".repeat(bytes)).unwrap();
        };
        // Dead fleet tree under the root: removed.
        put(&fleet_root.join("dead-a"), 10);
        // Dead deeper path: removed.
        put(&fleet_root.join("dead/b"), 20);
        // Live tree under the root: kept.
        std::fs::create_dir_all(fleet_root.join("live")).unwrap();
        put(&fleet_root.join("live"), 30);
        // Dead, but no fleet root: kept (someone else's checkout).
        std::fs::create_dir_all(root.join("elsewhere")).unwrap();
        put(&root.join("elsewhere/dead"), 40);
        // A folder that is a file, not a dir: left alone, counted nowhere.
        std::fs::write(projects.join(encode("/tmp/a-file")), "x").unwrap();
        let got = sweep(
            std::slice::from_ref(&projects),
            std::slice::from_ref(&fleet_root),
            &std::collections::HashSet::new(),
        );
        assert_eq!(
            got,
            Swept {
                count: 2,
                bytes: 30
            }
        );
        assert!(!projects.join(enc(&fleet_root.join("dead-a"))).exists());
        assert!(!projects.join(enc(&fleet_root.join("dead/b"))).exists());
        assert!(projects.join(enc(&fleet_root.join("live"))).is_dir());
        assert!(projects.join(enc(&root.join("elsewhere/dead"))).is_dir());
    }

    #[test]
    fn a_root_ends_at_a_dash_boundary_never_a_prefix() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let fleet_root = root.join("scratch");
        let projects = root.join("cfg/projects");
        std::fs::create_dir_all(&fleet_root).unwrap();
        std::fs::create_dir_all(&projects).unwrap();
        // `<root>/scratchx` is outside root `<root>/scratch` though the names share a bare
        // prefix: only a `-` boundary decodes a path under the root.
        let inside = projects.join(enc(&fleet_root.join("dead")));
        let outside = projects.join(enc(&root.join("scratchx/dead")));
        for f in [&inside, &outside] {
            std::fs::create_dir_all(f).unwrap();
        }
        let got = sweep(
            std::slice::from_ref(&projects),
            std::slice::from_ref(&fleet_root),
            &std::collections::HashSet::new(),
        );
        assert_eq!(got, Swept { count: 1, bytes: 0 });
        assert!(!inside.exists());
        assert!(outside.is_dir(), "outside the root's dash boundary: kept");
    }

    #[test]
    fn sweep_keeps_a_claimed_name_and_a_decoding_outside_the_roots() {
        let d = tempdir().unwrap();
        let root = canon(d.path());
        let fleet_root = root.join("scratch");
        let projects = root.join("cfg/projects");
        std::fs::create_dir_all(&fleet_root).unwrap();
        std::fs::create_dir_all(&projects).unwrap();
        // The tree is gone, but a live agent still claims the path: kept.
        let dead = fleet_root.join("respawning");
        let folder = projects.join(enc(&dead));
        std::fs::create_dir_all(&folder).unwrap();
        let claimed: std::collections::HashSet<String> = [enc(&dead)].into_iter().collect();
        assert_eq!(
            sweep(
                std::slice::from_ref(&projects),
                std::slice::from_ref(&fleet_root),
                &claimed
            ),
            Swept::default()
        );
        // Dead under the root, alive elsewhere under another decoding: kept.
        let amb = fleet_root.join("dash/one");
        std::fs::create_dir_all(&amb).unwrap();
        let f2 = projects.join(enc(&amb));
        std::fs::create_dir_all(&f2).unwrap();
        std::fs::remove_dir_all(&amb).unwrap();
        std::fs::create_dir_all(root.join("scratch-dash-one")).unwrap();
        // `<fleet_root>/dash/one` and `<root>/scratch-dash-one` share the encoded name.
        assert_eq!(
            sweep(
                std::slice::from_ref(&projects),
                std::slice::from_ref(&fleet_root),
                &claimed
            ),
            Swept::default()
        );
        assert!(f2.is_dir());
    }
}
