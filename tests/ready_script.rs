//! `.agent-fleet/ready.sh`, this repository's `ready` hook (#590): each worktree keeps cargo's
//! own `target/` (never a shared one), kept small, and its `.cargo/` stays out of `git status`.

use std::path::{Path, PathBuf};
use std::process::Command;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A repository at `<t>/repo` with a linked worktree `<t>/wt`.
fn tree(t: &Path) -> PathBuf {
    let repo = t.join("repo");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "root"]);
    let wt = t.join("wt");
    git(
        &repo,
        &["worktree", "add", "-q", "-b", "wt", wt.to_str().unwrap()],
    );
    wt
}

fn ready(wt: &Path) -> String {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join(".agent-fleet/ready.sh");
    let out = Command::new(&script)
        .arg(wt)
        .current_dir(wt)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}: {}",
        script.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    std::fs::read_to_string(wt.join(".cargo/config.toml")).unwrap()
}

#[test]
fn a_worktree_keeps_its_own_target_and_a_shared_one_is_dropped() {
    let t = tempfile::tempdir().unwrap();
    let wt = tree(t.path());
    std::fs::create_dir(wt.join(".cargo")).unwrap();
    std::fs::write(
        wt.join(".cargo/config.toml"),
        "[build]\ntarget-dir = \"/shared/agent-fleet-target\"\n",
    )
    .unwrap();
    let cfg = ready(&wt);
    assert!(!cfg.contains("/shared/"), "{cfg}");
    let parsed: toml::Table = toml::from_str(&cfg).unwrap();
    // Relative to the tree: its own `target/`, over any shared one in ~/.cargo/config.toml.
    assert_eq!(parsed["build"]["target-dir"].as_str(), Some("target"));
    assert_eq!(parsed["build"]["incremental"].as_bool(), Some(false));
    for p in ["dev", "test"] {
        assert_eq!(
            parsed["profile"][p]["debug"].as_str(),
            Some("line-tables-only")
        );
    }
}

#[test]
fn the_cargo_dir_is_excluded_once_even_after_a_line_with_no_newline() {
    let t = tempfile::tempdir().unwrap();
    let wt = tree(t.path());
    let exclude = t.path().join("repo/.git/info/exclude");
    std::fs::write(&exclude, "x").unwrap();
    ready(&wt);
    ready(&wt);
    let ex = std::fs::read_to_string(&exclude).unwrap();
    assert_eq!(ex.lines().collect::<Vec<_>>(), ["x", ".cargo/"], "{ex:?}");
    assert_eq!(git(&wt, &["status", "--porcelain"]).trim(), "");
}
