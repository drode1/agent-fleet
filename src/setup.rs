//! The machine's own config dir: `agent-fleet init` writes `fleet.toml` and `brief.md` from the
//! templates in `docs/`, and `agent-fleet repo add|ls|rm` edit the `[repos]` table of that
//! `fleet.toml`: which checkout serves each connected repository on this machine.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// The agent programs `init` looks for, as profile kinds.
pub const KINDS: [&str; 5] = ["claude", "codex", "devin", "agy", "omp"];

/// The reference config is the template: what init writes is what the docs explain.
const FLEET: &str = include_str!("../docs/fleet.example.toml");
const BRIEF: &str = include_str!("../docs/brief.example.md");
/// The generic coordinator agent: what any fleet needs, no project in it.
const COORDINATOR: &str = include_str!("../agents/coordinator.md");

/// The kinds whose program is an executable on `PATH`.
pub fn kinds_on_path() -> Vec<&'static str> {
    kinds_in(&std::env::var_os("PATH").unwrap_or_default())
}

fn kinds_in(path: &std::ffi::OsStr) -> Vec<&'static str> {
    use std::os::unix::fs::PermissionsExt;
    KINDS
        .into_iter()
        .filter(|k| {
            std::env::split_paths(path).any(|d| {
                std::fs::metadata(d.join(k))
                    .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            })
        })
        .collect()
}

/// The value of a bare `key = "…"` line, parsed as TOML so a string is a string.
fn string_value(line: &str, key: &str) -> Option<String> {
    toml::from_str::<toml::Table>(line)
        .ok()?
        .get(key)?
        .as_str()
        .map(str::to_string)
}

/// The source cut into blocks: contiguous non-blank lines, each block closed by its blank line.
/// The template's profiles and rules are written one per block, so a dropped block takes its
/// comments along.
fn blocks(src: &str) -> Vec<Vec<&str>> {
    let mut out = Vec::new();
    let mut cur = Vec::new();
    for line in src.lines() {
        cur.push(line);
        if line.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// The reference routing reduced to the agent programs in `found`: a profile whose kind is not
/// there is dropped with its block, and every mention of it — a profile's `fallback`, a rule's
/// `profile` — resolves down the fallback chain to the first program that is there. A mention
/// with no installed substitute drops its rule; a fallback line with none is removed. If the
/// whole default chain is missing, use the standalone omp profile. None found: ship verbatim.
pub fn fleet_toml(found: &[&str]) -> String {
    // Pass 1: the profiles' kinds and the fallback chain, from the template's live blocks.
    let mut kind_of: BTreeMap<String, String> = BTreeMap::new();
    let mut fallback_of: BTreeMap<String, String> = BTreeMap::new();
    for block in blocks(FLEET) {
        let Some(name) = block[0]
            .strip_prefix("[profiles.")
            .and_then(|r| r.strip_suffix(']'))
        else {
            continue;
        };
        for line in &block {
            if let Some(k) = string_value(line, "kind") {
                kind_of.insert(name.to_string(), k);
            }
            if let Some(f) = string_value(line, "fallback") {
                fallback_of.insert(name.to_string(), f);
            }
        }
    }
    let kept = |name: &str| {
        found.is_empty()
            || kind_of
                .get(name)
                .is_some_and(|k| found.contains(&k.as_str()))
    };
    // The first installed profile in the chain starting at `name` (`name` itself when kept).
    let resolve = |name: &str| -> Option<String> {
        let mut at = name.to_string();
        let mut seen = BTreeSet::new();
        loop {
            if !kind_of.contains_key(&at) || !seen.insert(at.clone()) {
                return None;
            }
            if kept(&at) {
                return Some(at);
            }
            at = fallback_of.get(&at)?.clone();
        }
    };
    // Pass 2: drop or rewrite, block by block.
    let mut out = String::with_capacity(FLEET.len());
    for block in blocks(FLEET) {
        if let Some(name) = block[0]
            .strip_prefix("[profiles.")
            .and_then(|r| r.strip_suffix(']'))
        {
            if !kept(name) {
                continue;
            }
            for line in &block {
                if line.starts_with("fallback = ")
                    && let Some(target) = string_value(line, "fallback")
                    && !kept(&target)
                {
                    // The chain link is gone: shorten to the first substitute that is there.
                    if let Some(r) = resolve(&target) {
                        out.push_str(&format!("fallback = \"{r}\"\n"));
                    }
                    continue;
                }
                out.push_str(line);
                out.push('\n');
            }
            continue;
        }
        if block[0] == "[[rules]]" {
            let parsed = block
                .iter()
                .position(|l| l.starts_with("profile = "))
                .and_then(|i| {
                    let value = toml::from_str::<toml::Table>(block[i])
                        .ok()
                        .and_then(|t| t.get("profile").cloned());
                    match value {
                        Some(toml::Value::String(s)) => Some((i, vec![s], false)),
                        Some(toml::Value::Array(a)) => Some((
                            i,
                            a.iter()
                                .filter_map(|v| v.as_str().map(str::to_string))
                                .collect(),
                            true,
                        )),
                        _ => None,
                    }
                });
            let Some((i, names, listed)) = parsed else {
                // A rule this does not understand ships as written.
                for line in &block {
                    out.push_str(line);
                    out.push('\n');
                }
                continue;
            };
            let line = block[i];
            let mut resolved: Vec<String> = Vec::new();
            for n in &names {
                if let Some(r) = resolve(n)
                    && !resolved.contains(&r)
                {
                    resolved.push(r);
                }
            }
            if resolved.is_empty() {
                // Keep omp out of the fallback chain, even when another program runs out
                // of quota. Only replace the default rule when its whole chain is absent.
                if kept("omp") && !block.iter().any(|l| l.starts_with("match = ")) {
                    out.push_str("[[rules]]\nprofile = \"omp\"\n\n");
                }
                continue;
            }
            for line in &block[..i] {
                out.push_str(line);
                out.push('\n');
            }
            let unchanged = resolved == names;
            if unchanged {
                out.push_str(line);
            } else if listed {
                out.push_str(&format!(
                    "profile = [{}]",
                    resolved
                        .iter()
                        .map(|r| format!("\"{r}\""))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            } else {
                out.push_str(&format!("profile = \"{}\"", resolved[0]));
            }
            out.push('\n');
            for line in &block[i + 1..] {
                out.push_str(line);
                out.push('\n');
            }
            continue;
        }
        for line in &block {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// Writes `fleet.toml`, `brief.md` and `coordinator.md` into `dir`, each only if it does not exist yet.
/// Returns each file and whether it was written.
pub fn init(dir: &Path, found: &[&str]) -> Result<Vec<(PathBuf, bool)>> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let mut out = Vec::new();
    for (name, body) in [
        ("fleet.toml", fleet_toml(found)),
        ("brief.md", BRIEF.to_string()),
        ("coordinator.md", COORDINATOR.to_string()),
    ] {
        let p = dir.join(name);
        let wrote = match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&p)
        {
            Ok(mut f) => {
                f.write_all(body.as_bytes())
                    .with_context(|| format!("write {}", p.display()))?;
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(e) => return Err(e).with_context(|| format!("create {}", p.display())),
        };
        out.push((p, wrote));
    }
    Ok(out)
}

/// `[tells]` in the machine's fleet.toml: host-wide doorbell delivery. The coordinator digest
/// is fleet-wide, not per project, so only the machine's file sets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TellsConfig {
    /// Seconds a calm relayed tell to the coordinator may wait for its digest batch.
    #[serde(default = "default_tell_digest_sec")]
    pub digest_sec: u64,
}

/// The coordinator tell digest window when `[tells]` is absent.
pub const DEFAULT_TELL_DIGEST_SEC: u64 = 120;

fn default_tell_digest_sec() -> u64 {
    DEFAULT_TELL_DIGEST_SEC
}

impl Default for TellsConfig {
    fn default() -> Self {
        Self {
            digest_sec: default_tell_digest_sec(),
        }
    }
}

impl TellsConfig {
    pub fn check(&self) -> Result<()> {
        if self.digest_sec == 0 {
            bail!("tells.digest_sec must be positive");
        }
        Ok(())
    }
}

/// `[sweep]` in the machine's fleet.toml: when the host drops stale standing cargo target caches
/// under `~/.cache` (#428). Only the machine's file sets it.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SweepConfig {
    /// Caches go only while the host's free disk is under this many GB.
    #[serde(default = "default_target_cache_free_gb")]
    pub target_cache_free_gb: f64,
    /// A cache goes only when nothing in it is newer than this: `<n>d` or `<n>h`.
    #[serde(default = "default_target_cache_max_age")]
    pub target_cache_max_age: String,
    /// Directory names under the cache root that may go; `*` matches any run of characters.
    #[serde(default = "default_target_cache_globs")]
    pub target_cache_globs: Vec<String>,
    /// A connected repo's own cleanup: the argv the disk sweep runs in the checkout under
    /// disk pressure (#430). Honored only from a checkout's committed
    /// `.agent-fleet/fleet.toml`; in the machine file it is parsed but never run.
    #[serde(default)]
    pub clean: Vec<String>,
    /// How long a fleet-made worktree's agent must be down before the disk sweep may retire
    /// the tree (#438): `<n>d` or `<n>h`, at least 1h.
    #[serde(default = "default_dead_tree_after")]
    pub dead_tree_after: String,
    /// Directory names of detached check trees the orphan sweep may take outside the scratch
    /// and temp roots (#226), e.g. `merge-gate.*`; `*` matches any run of characters.
    #[serde(default)]
    pub detached_tree_globs: Vec<String>,
    /// Prune Docker's stopped containers and unused images, over a day old, when the disk under
    /// its data root is short (#515). Off unless set: it is machine-wide, and a locally built
    /// image is gone for good.
    #[serde(default)]
    pub docker_prune: bool,
    /// How often the regular disk sweep runs (#226): `<n>d` or `<n>h`, at least 1h. Every
    /// removal is proved however often it runs; the cost is a sweep's reads and its GitHub
    /// lookups, one per proven detached tree whose HEAD no remote branch holds.
    #[serde(default = "default_every")]
    pub every: String,
}

fn default_every() -> String {
    "3h".into()
}

fn default_target_cache_free_gb() -> f64 {
    15.0
}

fn default_target_cache_max_age() -> String {
    "2d".into()
}

fn default_target_cache_globs() -> Vec<String> {
    vec!["*-target".into()]
}

fn default_dead_tree_after() -> String {
    "6h".into()
}

impl Default for SweepConfig {
    fn default() -> Self {
        Self {
            target_cache_free_gb: default_target_cache_free_gb(),
            target_cache_max_age: default_target_cache_max_age(),
            target_cache_globs: default_target_cache_globs(),
            clean: Vec::new(),
            dead_tree_after: default_dead_tree_after(),
            detached_tree_globs: Vec::new(),
            docker_prune: false,
            every: default_every(),
        }
    }
}

impl SweepConfig {
    pub fn check(&self) -> Result<()> {
        if !self.target_cache_free_gb.is_finite() || self.target_cache_free_gb < 0.0 {
            bail!("sweep.target_cache_free_gb cannot be negative");
        }
        self.max_age()?;
        for g in &self.target_cache_globs {
            // A glob of only `*` would name every cache there is, `/` a path outside the root.
            if g.contains('/') || g.chars().all(|c| c == '*') {
                bail!("sweep.target_cache_globs {g:?}: a name with some literal text, no `/`");
            }
        }
        for g in &self.detached_tree_globs {
            if g.contains('/') || g.chars().all(|c| c == '*') {
                bail!("sweep.detached_tree_globs {g:?}: a name with some literal text, no `/`");
            }
        }
        if self.clean.iter().any(|w| w.is_empty()) {
            bail!("sweep.clean: no empty words");
        }
        self.dead_tree_after()?;
        self.every()?;
        Ok(())
    }

    /// A `<n>d`/`<n>h` string as a duration, with `what` naming the key in the error.
    fn age_of(what: &str, a: &str) -> Result<std::time::Duration> {
        let a = a.trim();
        let bad = || anyhow::anyhow!("sweep.{what} {a:?}: use <n>d or <n>h");
        let (n, secs) = match (a.strip_suffix('d'), a.strip_suffix('h')) {
            (Some(n), _) => (n, 86_400),
            (_, Some(n)) => (n, 3_600),
            _ => return Err(bad()),
        };
        let n: u64 = n.parse().map_err(|_| bad())?;
        let age = std::time::Duration::from_secs(n.saturating_mul(secs));
        if age < std::time::Duration::from_secs(3_600) {
            bail!("sweep.{what} {a:?}: at least 1h");
        }
        Ok(age)
    }

    /// How long a dead agent's worktree must stand before the sweep may take it.
    pub fn dead_tree_after(&self) -> Result<std::time::Duration> {
        Self::age_of("dead_tree_after", &self.dead_tree_after)
    }

    /// The settings an asked sweep (`agent-fleet sweep`, #226) uses: stale target caches go
    /// however much room the disk has; their age and in-use proofs stand.
    pub fn asked(&self) -> Self {
        Self {
            target_cache_free_gb: f64::INFINITY,
            ..self.clone()
        }
    }

    /// The regular disk sweep's interval.
    pub fn every(&self) -> Result<std::time::Duration> {
        Self::age_of("every", &self.every)
    }

    pub fn max_age(&self) -> Result<std::time::Duration> {
        // The floor: an hour-old cache may still be a build in the making.
        Self::age_of("target_cache_max_age", &self.target_cache_max_age)
    }

    /// Whether a host with `free` of `total` bytes is short enough for a target-cache sweep.
    pub fn short_on_disk(&self, free: u64, total: u64) -> bool {
        total > 0 && (free as f64) < self.target_cache_free_gb * 1e9
    }
}

/// `[coordinator]` in the machine's fleet.toml: the root coordinator's own upkeep. The trigger
/// is fleet-wide, not per project, so only the machine's file sets it; everything is off unless set.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct CoordinatorConfig {
    /// Context tokens at which the host tells the coordinator to rotate. Off when absent: the
    /// coordinator prompt still asks for a rotation at about 150k, but nothing enforces it.
    #[serde(default)]
    pub rotate_at_tokens: Option<u64>,
    /// The model every Claude coordinator starts on (`--model`), by hand or by a rotation.
    /// Absent: the program's own default, which the operator's settings may set to another.
    #[serde(default)]
    pub model: Option<String>,
}

impl CoordinatorConfig {
    pub fn check(&self) -> Result<()> {
        if self.rotate_at_tokens == Some(0) {
            bail!("coordinator.rotate_at_tokens must be positive");
        }
        Ok(())
    }
}

/// `[coordinator_tick]` in the machine's fleet.toml: the cheap scheduled probe. `prs` asks
/// GitHub about open PRs in every connected repository; each probe is a shell command whose
/// output is part of the state diff. Project-specific checks belong here, never in the binary.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TickConfig {
    #[serde(default = "default_tick_prs")]
    pub prs: bool,
    #[serde(default)]
    pub probes: BTreeMap<String, String>,
}

fn default_tick_prs() -> bool {
    true
}

impl Default for TickConfig {
    fn default() -> Self {
        Self {
            prs: default_tick_prs(),
            probes: BTreeMap::new(),
        }
    }
}

impl TickConfig {
    pub fn check(&self) -> Result<()> {
        for (name, command) in &self.probes {
            if name.trim().is_empty() {
                bail!("coordinator_tick probes need non-empty names");
            }
            if name.chars().any(|c| c.is_whitespace() || c == '.') {
                bail!("coordinator_tick probe name {name:?}: no whitespace or dots");
            }
            if command.trim().is_empty() {
                bail!("coordinator_tick probe {name}: empty command");
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Machine {
    #[serde(default)]
    repos: BTreeMap<String, PathBuf>,
    #[serde(default)]
    tells: TellsConfig,
    #[serde(default)]
    coordinator: CoordinatorConfig,
    #[serde(default)]
    coordinator_tick: TickConfig,
    #[serde(default)]
    sweep: SweepConfig,
    #[serde(default)]
    locks: Vec<LockEntry>,
    /// `retire` as a raw value: the scalar hook path or the `[retire]` table. Kept loose so a
    /// shape `FleetConfig` would reject does not break the machine-only readers.
    #[serde(default)]
    retire: Option<toml::Value>,
}

impl Machine {
    /// The machine file's `[retire] transcripts` switch: `true` only for `"delete"`, an error
    /// for a present but unknown value; the scalar `retire` form and an absent key keep.
    fn transcripts_delete(&self) -> Result<bool> {
        let Some(toml::Value::Table(t)) = &self.retire else {
            return Ok(false);
        };
        match t.get("transcripts") {
            None => Ok(false),
            Some(toml::Value::String(s)) if s == "keep" => Ok(false),
            Some(toml::Value::String(s)) if s == "delete" => Ok(true),
            Some(v) => {
                bail!("fleet.toml: retire.transcripts must be \"keep\" or \"delete\", got {v}")
            }
        }
    }
}

/// `[retire] transcripts = "delete"` in the machine's fleet.toml: whether the disk sweep takes
/// claude transcript leftovers. Default keep; a bad file or value is an error, as for
/// `sweep_config`.
pub fn retire_transcripts_delete(dir: &Path) -> Result<bool> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    m.transcripts_delete()
}

/// A `[[locks]]` entry: `notify` lists who hears when the host grants the lock called `name`.
#[derive(Deserialize)]
struct LockEntry {
    name: String,
    #[serde(default)]
    notify: Vec<String>,
}

/// The `notify` list of each `[[locks]]` entry of the machine's `fleet.toml` in `dir`, by lock
/// name. No file, no entry or no `notify`: no broadcast.
pub fn lock_notify(dir: &Path) -> Result<BTreeMap<String, Vec<String>>> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    Ok(m.locks
        .into_iter()
        .filter(|l| !l.notify.is_empty())
        .map(|l| (l.name, l.notify))
        .collect())
}

/// The machine's coordinator rotation threshold in context tokens, when `[coordinator]`
/// sets one; no fleet.toml or no section is off.
pub fn coordinator_rotate_at_tokens(dir: &Path) -> Result<Option<u64>> {
    Ok(coordinator_config(dir)?.rotate_at_tokens)
}

/// The machine's `[coordinator] model`, or none when unset or there is no fleet.toml.
pub fn coordinator_model(dir: &Path) -> Result<Option<String>> {
    Ok(coordinator_config(dir)?.model)
}

fn coordinator_config(dir: &Path) -> Result<CoordinatorConfig> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    m.coordinator.check()?;
    Ok(m.coordinator)
}

/// The machine's coordinator tick configuration, or its default when there is no fleet.toml.
pub fn tick_config(dir: &Path) -> Result<TickConfig> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(TickConfig::default()),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    m.coordinator_tick.check()?;
    Ok(m.coordinator_tick)
}

/// The machine's coordinator tell digest window, or its default when there is no fleet.toml.
pub fn tell_digest_sec(dir: &Path) -> Result<u64> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(DEFAULT_TELL_DIGEST_SEC),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    m.tells.check()?;
    Ok(m.tells.digest_sec)
}

/// The machine's `[sweep]`, or its defaults when there is no fleet.toml.
pub fn sweep_config(dir: &Path) -> Result<SweepConfig> {
    let p = dir.join("fleet.toml");
    let src = match std::fs::read_to_string(&p) {
        Ok(src) => src,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(SweepConfig::default()),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let m: Machine = toml::from_str(&src).with_context(|| format!("{}", p.display()))?;
    m.sweep.check()?;
    Ok(m.sweep)
}

fn repos_of(src: &str) -> Result<BTreeMap<String, PathBuf>> {
    Ok(toml::from_str::<Machine>(src)?.repos)
}

/// The `[repos]` of the machine's `fleet.toml` in `dir`: `owner/repo` → checkout. No file, none.
pub fn registered(dir: &Path) -> Result<BTreeMap<String, PathBuf>> {
    let p = dir.join("fleet.toml");
    match std::fs::read_to_string(&p) {
        Ok(src) => repos_of(&src).with_context(|| format!("{}", p.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e).with_context(|| format!("read {}", p.display())),
    }
}

/// The one key of a `key = value` line, if it is one.
fn key_of(line: &str) -> Option<String> {
    let t: toml::Table = toml::from_str(line).ok()?;
    let mut keys = t.into_iter().map(|(k, _)| k);
    keys.next().filter(|_| keys.next().is_none())
}

fn is_header(line: &str, name: Option<&str>) -> bool {
    let t = line.split('#').next().unwrap_or_default().trim();
    match name {
        Some(n) => t == format!("[{n}]"),
        None => t.starts_with('['),
    }
}

/// `src` with `slug` set to `dir` in its `[repos]` table, or removed when `dir` is `None`.
/// Every other line, comments included, is kept as it is; the result is re-read and must say
/// exactly that, or nothing is changed.
pub fn set_repo(src: &str, slug: &str, dir: Option<&Path>) -> Result<String> {
    let mut want = repos_of(src)?;
    let entry = match dir {
        Some(d) => {
            let s = d
                .to_str()
                .with_context(|| format!("{} is not valid UTF-8", d.display()))?;
            want.insert(slug.to_string(), d.to_path_buf());
            Some(format!(
                "{} = {}",
                toml::Value::String(slug.into()),
                toml::Value::String(s.into())
            ))
        }
        None => {
            want.remove(slug);
            None
        }
    };
    let mut lines: Vec<String> = src.lines().map(String::from).collect();
    match lines.iter().position(|l| is_header(l, Some("repos"))) {
        Some(h) => {
            let end = (h + 1..lines.len())
                .find(|&i| is_header(&lines[i], None))
                .unwrap_or(lines.len());
            let keys: Vec<(usize, String)> = (h + 1..end)
                .filter_map(|i| key_of(&lines[i]).map(|k| (i, k)))
                .collect();
            match (keys.iter().find(|(_, k)| k == slug), entry) {
                (Some(&(i, _)), Some(e)) => lines[i] = e,
                (Some(&(i, _)), None) => {
                    lines.remove(i);
                }
                // A new entry goes after the table's last key, before any comment that leads
                // into the next table.
                (None, Some(e)) => lines.insert(keys.last().map_or(h, |(i, _)| *i) + 1, e),
                (None, None) => {}
            }
        }
        None => {
            if let Some(e) = entry {
                lines.extend(["".into(), "[repos]".into(), e]);
            }
        }
    }
    let mut out = lines.join("\n");
    if src.ends_with('\n') || src.is_empty() {
        out.push('\n');
    }
    if repos_of(&out).ok().as_ref() != Some(&want) {
        bail!("cannot edit [repos] in place; edit it by hand");
    }
    Ok(out)
}

/// `owner/repo`: two non-empty parts.
fn check_slug(slug: &str) -> Result<()> {
    match slug.split_once('/') {
        Some((o, r)) if !o.is_empty() && !r.is_empty() && !r.contains('/') => Ok(()),
        _ => bail!("{slug:?} is not owner/repo"),
    }
}

/// The toplevel of the git checkout holding `dir`.
pub fn toplevel(dir: &Path) -> Option<PathBuf> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| PathBuf::from(String::from_utf8_lossy(&out.stdout).trim()))
}

fn read_machine(cfg_dir: &Path) -> Result<(PathBuf, String)> {
    let p = cfg_dir.join("fleet.toml");
    match std::fs::read_to_string(&p) {
        Ok(s) => Ok((p, s)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            bail!("no {}: run `agent-fleet init` first", p.display())
        }
        Err(e) => Err(e).with_context(|| format!("read {}", p.display())),
    }
}

/// Write through a temp file and a rename: a reader never sees half a file.
fn replace(p: &Path, body: &str) -> Result<()> {
    let tmp = p.with_extension("toml.tmp");
    std::fs::write(&tmp, body).with_context(|| format!("write {}", tmp.display()))?;
    std::fs::rename(&tmp, p).with_context(|| format!("replace {}", p.display()))
}

/// Records `dir`'s checkout as `slug`'s. Refuses a directory outside a git checkout, and a
/// checkout whose `origin` is not `slug`: the host would make that repository's worktrees and
/// branches for `slug`'s issues. Returns the checkout and whether the file changed.
pub fn add(cfg_dir: &Path, slug: &str, dir: &Path) -> Result<(PathBuf, bool)> {
    check_slug(slug)?;
    let Some(top) = toplevel(dir) else {
        bail!(
            "{} is not a git checkout: clone {slug} first, then `agent-fleet repo add {slug} <checkout>`",
            dir.display()
        );
    };
    match crate::spawn::slug_of(&top) {
        Some(o) if o.eq_ignore_ascii_case(slug) => {}
        Some(o) => bail!(
            "{}'s origin is {o}, not {slug}: the host would make {o}'s worktrees and branches for {slug}'s issues",
            top.display()
        ),
        None => bail!(
            "{} has no GitHub origin remote; spawn needs one to fetch and push",
            top.display()
        ),
    }
    let (p, src) = read_machine(cfg_dir)?;
    install_coordinator(cfg_dir)?;
    let new = set_repo(&src, slug, Some(&top)).with_context(|| format!("{}", p.display()))?;
    if new == src {
        return Ok((top, false));
    }
    replace(&p, &new)?;
    Ok((top, true))
}

/// Writes the machine's `coordinator.md` unless one is there (a config older than the file).
fn install_coordinator(cfg_dir: &Path) -> Result<()> {
    let p = cfg_dir.join("coordinator.md");
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&p)
    {
        Ok(mut f) => f
            .write_all(COORDINATOR.as_bytes())
            .with_context(|| format!("write {}", p.display())),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e).with_context(|| format!("create {}", p.display())),
    }
}

/// Where a connected repository keeps rules that extend the generic coordinator, in reading
/// order; only the files that exist.
pub fn project_rules(checkout: &Path) -> Vec<PathBuf> {
    [".agent-fleet/coordinator.md", "AGENTS.md"]
        .iter()
        .map(|r| checkout.join(r))
        .filter(|p| p.is_file())
        .collect()
}

/// The one coordinator prompt for this machine's hub: the generic agent (the machine's own
/// `coordinator.md` when it has one), then each connected repository with the project rules to
/// read for it. Paths, not contents: the coordinator reads them fresh each time.
pub fn coordinator_prompt(cfg_dir: &Path) -> Result<String> {
    let mut out = match std::fs::read_to_string(cfg_dir.join("coordinator.md")) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => COORDINATOR.to_string(),
        Err(e) => return Err(e).context("read coordinator.md"),
    };
    out.push_str("\n\n## Connected repositories\n\n");
    let repos = registered(cfg_dir)?;
    if repos.is_empty() {
        out.push_str("There are no connected repositories yet (`agent-fleet init`, then `agent-fleet repo add`).\n");
    }
    for (slug, co) in repos {
        let rules = project_rules(&co);
        if rules.is_empty() {
            out.push_str(&format!("- {slug} ({}): no project rules\n", co.display()));
            continue;
        }
        out.push_str(&format!("- {slug} ({}): read first\n", co.display()));
        for r in rules {
            out.push_str(&format!("  - {}\n", r.display()));
        }
    }
    Ok(out)
}

/// The first message a started coordinator gets: what to do before the tick loop.
pub const COORDINATOR_OPENING: &str = "Run `agent-fleet role me root-coordinator`, then `agent-fleet repo ls`, then start your first tick.";

/// The coordinator's system prompt, as a file in the config dir: herdr cannot type a multi-line
/// argument into a shell (#402), so the prompt goes by path.
pub const PROMPT_FILE: &str = "coordinator-prompt.md";

/// Writes `prompt` to `file` in `cfg_dir`, readable by its owner only.
pub fn write_prompt(cfg_dir: &Path, file: &str, prompt: &str) -> Result<PathBuf> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let p = cfg_dir.join(file);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&p)
        .with_context(|| format!("write {}", p.display()))?;
    // `mode` applies only to a new file.
    f.set_permissions(std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("chmod 600 {}", p.display()))?;
    f.write_all(prompt.as_bytes())
        .with_context(|| format!("write {}", p.display()))?;
    Ok(p)
}

/// Start a coordinator with the layered prompt and the same first assignment on either program.
pub fn coordinator_argv(
    program: &str,
    cfg_dir: &Path,
    prompt: String,
    pane: Option<(&str, &str)>,
) -> Result<Vec<String>> {
    match program {
        "claude" => Ok(claude_argv(
            &write_prompt(cfg_dir, PROMPT_FILE, &prompt)?,
            pane,
            COORDINATOR_OPENING,
            coordinator_model(cfg_dir)?.as_deref(),
        )),
        "omp" if pane.is_some() => {
            bail!("coordinator omp: --pane is not supported; run it in the current terminal")
        }
        "omp" => Ok(vec![
            program.into(),
            "--append-system-prompt".into(),
            prompt,
            COORDINATOR_OPENING.into(),
        ]),
        _ => bail!("coordinator: `{program}` is not supported; use `claude` or `omp`"),
    }
}

/// Claude takes the prompt by file, including for a rotation. In a pane, herdr types the
/// command into a shell, so `opening` must be one line.
pub fn claude_argv(
    prompt_file: &Path,
    pane: Option<(&str, &str)>,
    opening: &str,
    model: Option<&str>,
) -> Vec<String> {
    let file = prompt_file.to_string_lossy();
    // The session's display name (#466): every Claude coordinator session is `coordinator`.
    let mut args: Vec<String> = [
        "--name",
        "coordinator",
        "--append-system-prompt-file",
        &file,
    ]
    .map(String::from)
    .into();
    if let Some(m) = model {
        args.extend(["--model".into(), m.into()]);
    }
    args.push(opening.into());
    let mut argv: Vec<String> = match pane {
        Some((p, name)) => [
            "herdr", "agent", "start", name, "--kind", "claude", "--pane", p, "--",
        ]
        .map(String::from)
        .into(),
        None => vec!["claude".into()],
    };
    argv.extend(args);
    argv
}

/// The brief a spawn at `level` gets: a root-coordinator's is the coordinator prompt over every
/// connected repository, anyone else's is the rendered `brief`.
pub fn brief_for(level: crate::event::Level, brief: String, cfg_dir: &Path) -> Result<String> {
    match level {
        crate::event::Level::RootCoordinator => coordinator_prompt(cfg_dir),
        _ => Ok(brief),
    }
}

/// Drops `slug` from `[repos]`; the checkout itself is left alone.
pub fn rm(cfg_dir: &Path, slug: &str) -> Result<()> {
    let (p, src) = read_machine(cfg_dir)?;
    if !repos_of(&src)
        .with_context(|| format!("{}", p.display()))?
        .contains_key(slug)
    {
        bail!("{slug} is not connected (agent-fleet repo ls)");
    }
    let new = set_repo(&src, slug, None).with_context(|| format!("{}", p.display()))?;
    replace(&p, &new)
}

/// Words that mark a skill as one that drives terminals and other agents' panes, as herdr does.
const TERMINAL_WORDS: [&str; 3] = ["herdr", "tmux", "cmux"];

/// Each agent program's user-level skills dir: `$CLAUDE_CONFIG_DIR` or `~/.claude`, and
/// `$CODEX_HOME` or `~/.codex`, each with `/skills`.
pub fn user_skill_dirs() -> Vec<(&'static str, PathBuf)> {
    skill_dirs_from(|v| std::env::var_os(v))
}

fn skill_dirs_from(
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<(&'static str, PathBuf)> {
    let home = env("HOME").map(PathBuf::from);
    let dir = |var: &str, dot: &str| {
        env(var)
            .map(PathBuf::from)
            .or_else(|| home.as_ref().map(|h| h.join(dot)))
    };
    [
        ("claude", dir("CLAUDE_CONFIG_DIR", ".claude")),
        ("codex", dir("CODEX_HOME", ".codex")),
    ]
    .into_iter()
    .filter_map(|(k, d)| Some((k, d?.join("skills"))))
    .collect()
}

/// A checkout's project-level skills dirs.
pub fn project_skill_dirs(checkout: &Path) -> Vec<(&'static str, PathBuf)> {
    vec![
        ("claude", checkout.join(".claude/skills")),
        ("codex", checkout.join(".codex/skills")),
    ]
}

/// The `<dir>/<skill>/SKILL.md` files that name a terminal multiplexer: (program, file, word).
/// A dir that cannot be read has none.
pub fn terminal_skills(
    dirs: &[(&'static str, PathBuf)],
) -> Vec<(&'static str, PathBuf, &'static str)> {
    let mut out = Vec::new();
    for (kind, dir) in dirs {
        let Ok(rd) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut files: Vec<PathBuf> = rd
            .flatten()
            .map(|e| e.path().join("SKILL.md"))
            .filter(|p| p.is_file())
            .collect();
        files.sort();
        for f in files {
            let Ok(text) = std::fs::read_to_string(&f) else {
                continue;
            };
            if let Some(w) = TERMINAL_WORDS
                .into_iter()
                .find(|w| crate::spawn::has_word(&text, w))
            {
                out.push((*kind, f, w));
            }
        }
    }
    out
}

/// What `init` and `repo add` print about such skills: nothing when there are none.
pub fn skills_report(found: &[(&'static str, PathBuf, &'static str)]) -> String {
    if found.is_empty() {
        return String::new();
    }
    let mut out = String::from("\nSkills that drive terminals and other agents' panes:\n");
    for (kind, f, w) in found {
        out += &format!("  {kind:<7}{} ({w})\n", f.display());
    }
    out += "In a fleet, agents message each other with `agent-fleet tell` and start agents with \
            `agent-fleet spawn`. Check that these skills do not tell an agent to type into another \
            agent's pane or start agents by hand instead.\n";
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_notify_reads_the_locks_that_set_it() {
        let d = tempfile::tempdir().unwrap();
        assert!(lock_notify(d.path()).unwrap().is_empty());
        std::fs::write(
            d.path().join("fleet.toml"),
            "[[locks]]\nname = \"mac-sim\"\nnotify = [\"build-slot\", \"repo:o/r\"]\n[[locks]]\nname = \"quiet\"\n",
        )
        .unwrap();
        let n = lock_notify(d.path()).unwrap();
        assert_eq!(n.len(), 1);
        assert_eq!(n["mac-sim"], ["build-slot", "repo:o/r"]);
    }

    #[test]
    fn the_coordinator_starts_on_the_model_the_machine_names() {
        let dir = tempfile::tempdir().unwrap();
        // Unset: claude's own default model, whatever the operator's settings say.
        assert_eq!(coordinator_model(dir.path()).unwrap(), None);
        std::fs::write(
            dir.path().join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 400000\nmodel = \"opus\"\n",
        )
        .unwrap();
        let model = coordinator_model(dir.path()).unwrap();
        assert_eq!(model.as_deref(), Some("opus"));
        let f = Path::new("/cfg/coordinator-prompt.md");
        let a = claude_argv(f, Some(("p1", "c")), "GO", model.as_deref());
        assert_eq!(a[a.len() - 3..], ["--model", "opus", "GO"]);
        let a = claude_argv(f, None, "GO", None);
        assert!(!a.iter().any(|x| x == "--model"), "{a:?}");
    }

    #[test]
    fn the_coordinator_rotation_threshold_is_off_unless_the_machine_sets_it() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(coordinator_rotate_at_tokens(dir.path()).unwrap(), None);
        std::fs::write(dir.path().join("fleet.toml"), "").unwrap();
        assert_eq!(coordinator_rotate_at_tokens(dir.path()).unwrap(), None);
        std::fs::write(
            dir.path().join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 150000\n",
        )
        .unwrap();
        assert_eq!(
            coordinator_rotate_at_tokens(dir.path()).unwrap(),
            Some(150_000)
        );
        std::fs::write(
            dir.path().join("fleet.toml"),
            "[coordinator]\nrotate_at_tokens = 0\n",
        )
        .unwrap();
        assert!(
            coordinator_rotate_at_tokens(dir.path())
                .unwrap_err()
                .to_string()
                .contains("coordinator.rotate_at_tokens")
        );
    }

    #[test]
    fn the_machine_tell_digest_window_defaults_parses_and_must_be_positive() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            tell_digest_sec(dir.path()).unwrap(),
            DEFAULT_TELL_DIGEST_SEC
        );
        std::fs::write(
            dir.path().join("fleet.toml"),
            "[tells]
digest_sec = 30
",
        )
        .unwrap();
        assert_eq!(tell_digest_sec(dir.path()).unwrap(), 30);
        std::fs::write(
            dir.path().join("fleet.toml"),
            "[tells]
digest_sec = 0
",
        )
        .unwrap();
        assert!(
            tell_digest_sec(dir.path())
                .unwrap_err()
                .to_string()
                .contains("tells.digest_sec")
        );
    }

    #[test]
    fn the_machine_sweep_config_defaults_parses_and_is_checked() {
        let dir = tempfile::tempdir().unwrap();
        let d = sweep_config(dir.path()).unwrap();
        assert_eq!(d, SweepConfig::default());
        assert_eq!(d.max_age().unwrap().as_secs(), 2 * 86_400);
        assert_eq!(d.dead_tree_after().unwrap().as_secs(), 6 * 3_600);
        assert_eq!(d.every().unwrap().as_secs(), 3 * 3_600);
        let asked = d.asked();
        assert!(
            asked.short_on_disk(u64::MAX, u64::MAX),
            "an ask takes caches with room to spare"
        );
        assert_eq!(
            asked.max_age().unwrap(),
            d.max_age().unwrap(),
            "the age proof stands"
        );
        let put = |t: &str| std::fs::write(dir.path().join("fleet.toml"), t).unwrap();
        put(
            "[sweep]\ntarget_cache_free_gb = 30\ntarget_cache_max_age = \"12h\"\ntarget_cache_globs = [\"x-*\"]\n",
        );
        let c = sweep_config(dir.path()).unwrap();
        put("[sweep]\nevery = \"1h\"\n");
        assert_eq!(
            sweep_config(dir.path()).unwrap().every().unwrap().as_secs(),
            3_600
        );
        assert_eq!(c.target_cache_free_gb, 30.0);
        assert_eq!(c.max_age().unwrap().as_secs(), 12 * 3_600);
        assert!(c.short_on_disk(29_999_999_999, 1), "just under 30 GB");
        assert!(!c.short_on_disk(30_000_000_000, 1), "at the limit");
        assert!(!c.short_on_disk(0, 0), "no disk sample yet");
        for bad in [
            "target_cache_free_gb = -1",
            "target_cache_max_age = \"soon\"",
            "target_cache_max_age = \"2д\"",
            "target_cache_max_age = \"\"",
            "target_cache_max_age = \"d\"",
            "target_cache_max_age = \"0h\"",
            "target_cache_max_age = \"0d\"",
            "dead_tree_after = \"soon\"",
            "dead_tree_after = \"30m\"",
            "every = \"30m\"",
            "every = \"0h\"",
            "target_cache_globs = [\"*\"]",
            "target_cache_globs = [\"../x-*\"]",
            "detached_tree_globs = [\"*\"]",
            "detached_tree_globs = [\"a/b-*\"]",
        ] {
            put(&format!("[sweep]\n{bad}\n"));
            assert!(sweep_config(dir.path()).is_err(), "{bad}");
        }
    }

    fn git(dir: &Path, args: &[&str]) {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .unwrap()
            .status
            .success();
        assert!(ok, "git {args:?}");
    }

    /// A checkout whose origin is `url` (none when empty).
    fn checkout(url: &str) -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        git(d.path(), &["init", "-q"]);
        if !url.is_empty() {
            git(d.path(), &["remote", "add", "origin", url]);
        }
        d
    }

    fn top(d: &tempfile::TempDir) -> PathBuf {
        toplevel(d.path()).unwrap()
    }

    fn parsed(src: &str) -> crate::spawn::FleetConfig {
        crate::spawn::FleetConfig::parse(src).unwrap()
    }

    fn words(m: &[String]) -> Vec<&str> {
        m.iter().map(String::as_str).collect()
    }

    #[test]
    fn the_shipped_example_is_the_routing_a_production_fleet_settled_on() {
        // The template as shipped parses and validates: a default rule exists, no fallback cycle.
        let cfg = parsed(FLEET);
        // Nothing found on PATH: init writes the template verbatim.
        assert_eq!(fleet_toml(&[]), FLEET);
        for (p, kind) in [
            ("devin", "devin"),
            ("sonnet", "claude"),
            ("haiku", "claude"),
            ("codex", "codex"),
            ("agy", "agy"),
            ("omp", "omp"),
            ("opus", "claude"),
        ] {
            assert_eq!(cfg.profiles[p].kind, kind, "{p}");
        }
        // The chain devin → sonnet → haiku → codex → agy; agy ends it.
        for (p, f) in [
            ("devin", "sonnet"),
            ("sonnet", "haiku"),
            ("haiku", "codex"),
            ("codex", "agy"),
        ] {
            assert_eq!(cfg.profiles[p].fallback.as_deref(), Some(f), "{p}");
        }
        assert_eq!(cfg.profiles["agy"].fallback, None);
        assert_eq!(cfg.profiles["opus"].fallback, None);
        // Caps seat the implementers, in chain order; opus stands uncapped.
        for (p, cap) in [
            ("devin", 5),
            ("sonnet", 3),
            ("haiku", 2),
            ("codex", 2),
            ("agy", 2),
        ] {
            assert_eq!(cfg.profiles[p].cap, Some(cap), "{p}");
        }
        assert_eq!(cfg.profiles["opus"].cap, None);
        // A public template pins no host, in profiles or rules.
        assert!(cfg.profiles.values().all(|p| p.host.is_none()));
        assert!(cfg.rules.iter().all(|r| r.host.is_empty()));

        let rules: Vec<(Vec<String>, Vec<String>)> = cfg
            .rules
            .iter()
            .map(|r| (r.keywords.clone().unwrap_or_default(), r.profile.clone()))
            .collect();
        // A label pins its program.
        for (label, p) in [
            ("label:agy", "agy"),
            ("label:codex", "codex"),
            ("label:sonnet", "sonnet"),
            ("label:haiku", "haiku"),
        ] {
            assert!(
                rules
                    .iter()
                    .any(|(m, ps)| words(m) == [label] && words(ps) == [p]),
                "{label} → {p}"
            );
        }
        // No shipped rule matches a bare word: keywords pin labels, because a bare word in a
        // title is not intent — "review" in "App Review rejected" is implementation work.
        for (m, _) in rules.iter().filter(|(m, _)| !m.is_empty()) {
            assert!(
                m.iter().all(|k| k.starts_with("label:")),
                "bare word in {m:?}"
            );
        }
        // label:design is implementation; the research, audit and review labels are opus's.
        let design = rules
            .iter()
            .position(|(m, _)| words(m) == ["label:design"])
            .unwrap();
        let opus = rules
            .iter()
            .position(|(_, ps)| words(ps) == ["opus"])
            .unwrap();
        assert_eq!(words(&rules[design].1), ["devin"]);
        assert_eq!(
            words(&rules[opus].0),
            ["label:research", "label:audit", "label:review"]
        );
        // The default rule, last: the least-loaded implementer with a seat and quota.
        let last = rules.last().unwrap();
        assert!(last.0.is_empty(), "the default rule has no match");
        assert_eq!(words(&last.1), ["devin", "sonnet", "haiku"]);
        assert_eq!(rules.iter().filter(|(m, _)| m.is_empty()).count(), 1);
    }

    #[test]
    fn init_writes_a_valid_fleet_toml_for_every_set_of_programs_on_path() {
        for mask in 0..(1usize << KINDS.len()) {
            let found: Vec<&str> = KINDS
                .into_iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, k)| k)
                .collect();
            let src = fleet_toml(&found);
            crate::spawn::FleetConfig::parse(&src)
                .unwrap_or_else(|e| panic!("{found:?}: {e}\n{src}"));
        }
    }

    #[test]
    fn a_missing_programs_mentions_resolve_down_the_fallback_chain() {
        // claude only: sonnet, haiku and opus stay; the chain ends at haiku, and work meant
        // for a missing program lands on the chain's first installed substitute.
        let cfg = parsed(&fleet_toml(&["claude"]));
        assert_eq!(
            cfg.profiles.keys().collect::<Vec<_>>(),
            ["haiku", "opus", "sonnet"]
        );
        assert_eq!(cfg.profiles["sonnet"].fallback.as_deref(), Some("haiku"));
        assert_eq!(cfg.profiles["haiku"].fallback, None, "codex is gone");
        let design = cfg
            .rules
            .iter()
            .find(|r| r.keywords.as_deref() == Some(&["label:design".into()][..]))
            .unwrap();
        assert_eq!(design.profile, ["sonnet"], "devin's chain substitute");
        assert_eq!(cfg.rules.last().unwrap().profile, ["sonnet", "haiku"]);
        assert!(
            !cfg.rules
                .iter()
                .any(|r| r.profile.iter().any(|p| p == "agy" || p == "codex")),
            "no mention of a program that is not there"
        );

        // devin + codex: devin's fallback chain shortens to codex, and codex ends it.
        let cfg = parsed(&fleet_toml(&["codex", "devin"]));
        assert_eq!(cfg.profiles.keys().collect::<Vec<_>>(), ["codex", "devin"]);
        assert_eq!(cfg.profiles["devin"].fallback.as_deref(), Some("codex"));
        assert_eq!(cfg.profiles["codex"].fallback, None);
        assert_eq!(cfg.rules.last().unwrap().profile, ["devin", "codex"]);

        // agy alone: everything resolves down to it.
        let cfg = parsed(&fleet_toml(&["agy"]));
        assert_eq!(cfg.profiles.keys().collect::<Vec<_>>(), ["agy"]);
        assert_eq!(cfg.rules.last().unwrap().profile, ["agy"]);
    }

    #[test]
    fn a_dropped_profile_takes_its_comments_along() {
        assert!(!fleet_toml(&["claude"]).contains("trust this folder"));
        assert!(fleet_toml(&["agy"]).contains("trust this folder"));
    }

    #[test]
    fn init_writes_the_routing_reduced_to_the_found_kinds_and_never_overwrites() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("agent-fleet");
        let wrote = init(&dir, &["codex", "devin"]).unwrap();
        assert!(wrote.iter().all(|(_, w)| *w), "{wrote:?}");
        let src = std::fs::read_to_string(dir.join("fleet.toml")).unwrap();
        let cfg = crate::spawn::FleetConfig::parse(&src).unwrap();
        assert_eq!(cfg.profiles.keys().collect::<Vec<_>>(), ["codex", "devin"]);
        assert_eq!(cfg.rules.last().unwrap().profile, ["devin", "codex"]);
        assert!(cfg.repos.is_empty());
        assert!(
            src.contains("#   handoff_min "),
            "the comments explain every key"
        );
        let brief = std::fs::read_to_string(dir.join("brief.md")).unwrap();
        assert!(brief.contains("@@TASK@@"));

        std::fs::write(dir.join("fleet.toml"), "mine").unwrap();
        std::fs::remove_file(dir.join("brief.md")).unwrap();
        let again = init(&dir, &["claude"]).unwrap();
        assert_eq!(
            again.iter().map(|(_, w)| *w).collect::<Vec<_>>(),
            [false, true, false]
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("fleet.toml")).unwrap(),
            "mine"
        );
    }

    #[test]
    fn init_writes_the_generic_coordinator_and_it_names_no_project() {
        let d = tempfile::tempdir().unwrap();
        init(d.path(), &["claude"]).unwrap();
        let c = std::fs::read_to_string(d.path().join("coordinator.md")).unwrap();
        assert!(c.starts_with("---\nname: coordinator\n"), "agent format");
        assert!(c.contains("agent-fleet merge"));
        for private in ["/users/", "/home/", "http://", "https://"] {
            assert!(
                !c.to_lowercase().contains(private),
                "{private} in a public file"
            );
        }
    }

    #[test]
    fn coordinator_prompt_layers_each_repos_own_rules_and_a_bare_repo_still_works() {
        let cfg = tempfile::tempdir().unwrap();
        init(cfg.path(), &["claude"]).unwrap();
        let (a, b) = (
            checkout("git@github.com:o/a.git"),
            checkout("git@github.com:o/b.git"),
        );
        std::fs::create_dir_all(a.path().join(".agent-fleet")).unwrap();
        std::fs::write(a.path().join(".agent-fleet/coordinator.md"), "A rules").unwrap();
        std::fs::write(a.path().join("AGENTS.md"), "A agents").unwrap();
        add(cfg.path(), "o/a", a.path()).unwrap();
        add(cfg.path(), "o/b", b.path()).unwrap();

        let out = coordinator_prompt(cfg.path()).unwrap();
        assert!(
            out.contains("name: coordinator"),
            "the generic agent comes first"
        );
        let (ta, tb) = (top(&a), top(&b));
        let rules = ta.join(".agent-fleet/coordinator.md");
        assert!(out.contains("o/a"), "{out}");
        assert!(out.contains(&rules.display().to_string()), "{out}");
        assert!(out.contains(&ta.join("AGENTS.md").display().to_string()));
        // o/b has no project rules: listed, nothing invented.
        assert!(out.contains("o/b"));
        assert!(!out.contains(&tb.join("AGENTS.md").display().to_string()));
        assert!(out.contains("no project rules"));
        // The rules extend the generic text, never replace it.
        assert!(out.find("name: coordinator").unwrap() < out.find("o/a").unwrap());
    }

    #[test]
    fn coordinator_prompt_with_no_repos_is_the_generic_agent_and_prefers_the_machines_copy() {
        let cfg = tempfile::tempdir().unwrap();
        init(cfg.path(), &["claude"]).unwrap();
        let none = coordinator_prompt(cfg.path()).unwrap();
        assert!(none.contains("name: coordinator") && none.contains("no connected repositor"));
        std::fs::write(cfg.path().join("coordinator.md"), "my own coordinator").unwrap();
        assert!(
            coordinator_prompt(cfg.path())
                .unwrap()
                .starts_with("my own coordinator")
        );
    }

    #[test]
    fn project_rules_are_the_files_that_exist_in_reading_order() {
        let d = tempfile::tempdir().unwrap();
        assert!(project_rules(d.path()).is_empty());
        std::fs::write(d.path().join("AGENTS.md"), "a").unwrap();
        assert_eq!(project_rules(d.path()), [d.path().join("AGENTS.md")]);
        std::fs::create_dir(d.path().join(".agent-fleet")).unwrap();
        std::fs::write(d.path().join(".agent-fleet/coordinator.md"), "c").unwrap();
        std::fs::create_dir_all(d.path().join("docs")).unwrap();
        std::fs::write(d.path().join("docs/coordinator.md"), "x").unwrap();
        assert_eq!(
            project_rules(d.path()),
            [
                d.path().join(".agent-fleet/coordinator.md"),
                d.path().join("AGENTS.md")
            ],
            "project layout beyond the convention is not read"
        );
    }

    #[test]
    fn install_coordinator_creates_once_and_never_overwrites() {
        let d = tempfile::tempdir().unwrap();
        install_coordinator(d.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(d.path().join("coordinator.md")).unwrap(),
            COORDINATOR
        );
        std::fs::write(d.path().join("coordinator.md"), "mine").unwrap();
        install_coordinator(d.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(d.path().join("coordinator.md")).unwrap(),
            "mine"
        );
    }

    #[test]
    fn claude_takes_the_prompt_by_file_and_in_a_pane_through_herdr() {
        let f = Path::new("/cfg/coordinator-prompt.md");
        let a = claude_argv(f, None, COORDINATOR_OPENING, None);
        // Every coordinator session is named `coordinator` (#466): /resume and the app list it so.
        let file = [
            "--name",
            "coordinator",
            "--append-system-prompt-file",
            "/cfg/coordinator-prompt.md",
        ];
        assert_eq!(a[0], "claude");
        assert_eq!(a[1..5], file);
        assert_eq!(a[5], COORDINATOR_OPENING);
        let a = claude_argv(f, Some(("p1", "coordinator")), "GO", None);
        let head = [
            "herdr",
            "agent",
            "start",
            "coordinator",
            "--kind",
            "claude",
            "--pane",
            "p1",
            "--",
        ];
        assert_eq!(a[..9], head);
        assert_eq!(a[9..13], file);
        assert_eq!(a[13..], ["GO"]);
        // herdr 0.9.5 refuses an agent argument with a newline (#402); tried live, it takes
        // quotes, backticks, `;` and spaces. No argument may carry one.
        for opening in [COORDINATOR_OPENING, crate::rotate::ROTATED_OPENING] {
            let a = claude_argv(f, Some(("p1", "c")), opening, None);
            assert!(a.iter().all(|x| !x.contains('\n')), "{a:?}");
        }
    }

    #[test]
    fn the_prompt_file_holds_the_prompt_and_only_its_owner_reads_it() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join(PROMPT_FILE), "an older, longer prompt").unwrap();
        let p = write_prompt(d.path(), PROMPT_FILE, "RULES\nline two").unwrap();
        assert_eq!(p, d.path().join(PROMPT_FILE));
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "RULES\nline two");
        let mode = std::fs::metadata(&p).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn the_shipped_rules_carry_the_general_lessons_and_no_project_specific_string() {
        let c = COORDINATOR.to_lowercase();
        for lesson in [
            "same step",
            "only the human drops",
            "one card",
            "read back",
            "page link",
            "one design",
            "root-cause",
            "least-loaded",
            "unread stop or hold",
            "route around",
            "natural spoken phrasing",
        ] {
            assert!(c.contains(lesson), "missing rule: {lesson}");
        }
        for private in [
            "testflight",
            "app store",
            "simulator",
            "/users/",
            "/home/",
            "http://",
            "https://",
            "claude.ai",
            "@",
        ] {
            assert!(!c.contains(private), "project-specific string: {private}");
        }
    }

    #[test]
    fn a_root_coordinator_spawn_gets_the_coordinator_prompt_and_others_their_brief() {
        let cfg = tempfile::tempdir().unwrap();
        init(cfg.path(), &["claude"]).unwrap();
        let l = crate::event::Level::RootCoordinator;
        let got = brief_for(l, "implementer brief".into(), cfg.path()).unwrap();
        assert!(got.contains("name: coordinator") && !got.contains("implementer brief"));
        let l = crate::event::Level::Implementer;
        assert_eq!(
            brief_for(l, "implementer brief".into(), cfg.path()).unwrap(),
            "implementer brief"
        );
    }

    #[test]
    fn the_repo_ships_the_coordinator_for_other_harnesses_as_links_to_the_one_file() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        for link in [".agents/coordinator.md", ".claude/agents/coordinator.md"] {
            let got = std::fs::read_to_string(root.join(link)).unwrap();
            assert_eq!(got, COORDINATOR, "{link}");
        }
    }

    #[test]
    fn repo_add_installs_the_coordinator_an_older_config_lacks() {
        let cfg = tempfile::tempdir().unwrap();
        init(cfg.path(), &["claude"]).unwrap();
        std::fs::remove_file(cfg.path().join("coordinator.md")).unwrap();
        let co = checkout("git@github.com:o/r.git");
        add(cfg.path(), "o/r", co.path()).unwrap();
        assert!(cfg.path().join("coordinator.md").is_file());
        std::fs::write(cfg.path().join("coordinator.md"), "mine").unwrap();
        add(cfg.path(), "o/r", co.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(cfg.path().join("coordinator.md")).unwrap(),
            "mine"
        );
    }

    #[test]
    fn repo_add_records_a_checkout_keeps_comments_and_is_idempotent() {
        let cfg = tempfile::tempdir().unwrap();
        init(cfg.path(), &["claude"]).unwrap();
        let co = checkout("git@github.com:o/r.git");
        std::fs::create_dir(co.path().join("sub")).unwrap();
        let before = std::fs::read_to_string(cfg.path().join("fleet.toml")).unwrap();

        // A subdirectory records its checkout's toplevel.
        let (got, changed) = add(cfg.path(), "o/r", &co.path().join("sub")).unwrap();
        assert!(changed);
        assert_eq!(got, top(&co));
        let after = std::fs::read_to_string(cfg.path().join("fleet.toml")).unwrap();
        assert!(after.starts_with(&before), "only a line is added:\n{after}");
        assert_eq!(
            registered(cfg.path()).unwrap(),
            BTreeMap::from([("o/r".into(), top(&co))])
        );
        crate::spawn::FleetConfig::parse(&after).unwrap();

        assert!(
            !add(cfg.path(), "o/r", co.path()).unwrap().1,
            "the same again: no change"
        );
        assert_eq!(
            std::fs::read_to_string(cfg.path().join("fleet.toml")).unwrap(),
            after
        );

        let two = checkout("https://github.com/o/s");
        add(cfg.path(), "o/s", two.path()).unwrap();
        rm(cfg.path(), "o/r").unwrap();
        assert_eq!(
            registered(cfg.path()).unwrap(),
            BTreeMap::from([("o/s".into(), top(&two))])
        );
        assert!(rm(cfg.path(), "o/r").is_err(), "not connected");
        rm(cfg.path(), "o/s").unwrap();
        assert_eq!(
            std::fs::read_to_string(cfg.path().join("fleet.toml")).unwrap(),
            before
        );
    }

    #[test]
    fn repo_add_refuses_a_non_checkout_a_wrong_origin_and_a_missing_init() {
        let cfg = tempfile::tempdir().unwrap();
        let co = checkout("https://github.com/o/r.git");
        let e = add(cfg.path(), "o/r", co.path()).unwrap_err().to_string();
        assert!(e.contains("agent-fleet init"), "{e}");
        init(cfg.path(), &[]).unwrap();

        let plain = tempfile::tempdir().unwrap();
        let e = add(cfg.path(), "o/r", plain.path())
            .unwrap_err()
            .to_string();
        assert!(e.contains("not a git checkout"), "{e}");
        let e = add(cfg.path(), "o/other", co.path())
            .unwrap_err()
            .to_string();
        assert!(e.contains("origin is o/r"), "{e}");
        let e = add(cfg.path(), "o/r", checkout("").path())
            .unwrap_err()
            .to_string();
        assert!(e.contains("no GitHub origin"), "{e}");
        assert!(add(cfg.path(), "nope", co.path()).is_err());
        assert!(registered(cfg.path()).unwrap().is_empty());
    }

    #[test]
    fn set_repo_edits_only_the_repos_table() {
        let src = "a = 1\n[repos] # mine\n\"o/r\" = \"/x\" # keep\n\n# next\n[other]\nb = 2\n";
        let out = set_repo(src, "o/s", Some(Path::new("/y"))).unwrap();
        assert_eq!(
            out,
            "a = 1\n[repos] # mine\n\"o/r\" = \"/x\" # keep\n\"o/s\" = \"/y\"\n\n# next\n[other]\nb = 2\n"
        );
        let out = set_repo(&out, "o/r", Some(Path::new("/z"))).unwrap();
        assert!(
            out.contains("\"o/r\" = \"/z\"") && !out.contains("/x"),
            "{out}"
        );
        assert_eq!(set_repo("a = 1\n", "o/r", None).unwrap(), "a = 1\n");
        assert_eq!(
            set_repo("a = 1\n", "o/r", Some(Path::new("/x"))).unwrap(),
            "a = 1\n\n[repos]\n\"o/r\" = \"/x\"\n"
        );
        // An inline table cannot be edited by lines: refused, never mangled.
        assert!(
            set_repo(
                "repos = { \"o/r\" = \"/x\" }\n",
                "o/s",
                Some(Path::new("/y"))
            )
            .is_err()
        );
    }

    fn host_cfg(config_dir: &Path, flags: &[(&str, &str)]) -> crate::host::Config {
        crate::host::Config {
            host: "h".into(),
            session: "s".into(),
            herdr_socket: "/nonexistent".into(),
            replica: config_dir.join("replica.db"),
            data_dir: config_dir.to_path_buf(),
            repos: Vec::new(),
            checkouts: flags
                .iter()
                .map(|(r, d)| (r.to_string(), PathBuf::from(d)))
                .collect(),
            config_dir: Some(config_dir.to_path_buf()),
            locks: Vec::new(),
            stall_min: 15,
            waiting_min: 10,
            stuck_act: false,
        }
    }

    #[test]
    fn the_host_picks_up_a_repo_connected_after_it_started_and_its_flags_win() {
        let cfg = tempfile::tempdir().unwrap();
        let host = host_cfg(cfg.path(), &[("o/flag", "/f"), ("o/both", "/from-flag")]);
        // No machine config yet: the flags alone.
        assert_eq!(host.checkouts_now().unwrap().len(), 2);
        init(cfg.path(), &["claude"]).unwrap();
        let p = cfg.path().join("fleet.toml");
        let src = std::fs::read_to_string(&p).unwrap();
        let src = set_repo(&src, "o/late", Some(Path::new("/late"))).unwrap();
        let src = set_repo(&src, "o/both", Some(Path::new("/from-config"))).unwrap();
        std::fs::write(&p, src).unwrap();
        assert_eq!(
            host.checkouts_now().unwrap(),
            BTreeMap::from([
                ("o/both".into(), PathBuf::from("/from-flag")),
                ("o/flag".into(), PathBuf::from("/f")),
                ("o/late".into(), PathBuf::from("/late")),
            ])
        );
    }

    #[test]
    fn a_repos_own_fleet_toml_replaces_the_machines_rules() {
        let machine = tempfile::tempdir().unwrap();
        init(machine.path(), &["codex"]).unwrap();
        let co = tempfile::tempdir().unwrap();
        let (cfg, dir) = crate::spawn::load_in(co.path(), Some(machine.path())).unwrap();
        assert_eq!(dir, machine.path());
        assert!(cfg.profiles.contains_key("codex"));

        let own = co.path().join(".agent-fleet");
        std::fs::create_dir(&own).unwrap();
        std::fs::write(
            own.join("fleet.toml"),
            "brief = \"b.md\"\n[profiles.p]\nkind = \"claude\"\n[[rules]]\nprofile = \"p\"\n",
        )
        .unwrap();
        let (cfg, dir) = crate::spawn::load_in(co.path(), Some(machine.path())).unwrap();
        assert_eq!(dir, own);
        assert_eq!(cfg.profiles.keys().collect::<Vec<_>>(), ["p"]);
        // An error names the file that was read.
        std::fs::write(own.join("fleet.toml"), "nope = 1").unwrap();
        let e = format!(
            "{:#}",
            crate::spawn::load_in(co.path(), Some(machine.path())).unwrap_err()
        );
        assert!(
            e.contains(&own.join("fleet.toml").display().to_string()),
            "{e}"
        );
    }

    #[test]
    fn orphan_prs_default_to_the_connected_repos() {
        let machine = tempfile::tempdir().unwrap();
        init(machine.path(), &["claude"]).unwrap();
        let co = checkout("https://github.com/o/r");
        add(machine.path(), "o/r", co.path()).unwrap();
        let c = crate::orphanpr::config_in(co.path(), Some(machine.path()))
            .unwrap()
            .unwrap();
        assert_eq!(c.repos(), ["o/r"]);

        // An explicit list still wins, and `[]` turns the check off.
        let p = machine.path().join("fleet.toml");
        let src = std::fs::read_to_string(&p).unwrap();
        for (list, want) in [("[\"o/x\"]", vec!["o/x"]), ("[]", vec![])] {
            std::fs::write(&p, format!("{src}\n[orphan_pr]\nrepos = {list}\n")).unwrap();
            let c = crate::orphanpr::config_in(co.path(), Some(machine.path()))
                .unwrap()
                .unwrap();
            assert_eq!(c.repos(), want);
        }
    }

    #[test]
    fn programs_are_found_only_as_executables_on_path() {
        use std::os::unix::fs::PermissionsExt;
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let file = |d: &Path, name: &str, mode: u32| {
            let p = d.join(name);
            std::fs::write(&p, "#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        file(a.path(), "codex", 0o755);
        file(a.path(), "devin", 0o644); // not executable
        std::fs::create_dir(a.path().join("claude")).unwrap(); // a dir, not a program
        file(b.path(), "claude", 0o700);
        file(b.path(), "agy", 0o755);
        file(b.path(), "omp", 0o755);
        let path = std::env::join_paths([a.path(), Path::new("/no/such/dir"), b.path()]).unwrap();
        assert_eq!(kinds_in(&path), ["claude", "codex", "agy", "omp"]);
        assert!(kinds_in(std::ffi::OsStr::new("")).is_empty());
    }

    #[test]
    fn skill_dirs_honour_claude_config_dir_and_codex_home() {
        let env = |vars: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                vars.iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| std::ffi::OsString::from(v))
            }
        };
        assert_eq!(
            skill_dirs_from(env(&[("HOME", "/h")])),
            [
                ("claude", PathBuf::from("/h/.claude/skills")),
                ("codex", PathBuf::from("/h/.codex/skills")),
            ]
        );
        assert_eq!(
            skill_dirs_from(env(&[("CLAUDE_CONFIG_DIR", "/c"), ("CODEX_HOME", "/x")])),
            [
                ("claude", PathBuf::from("/c/skills")),
                ("codex", PathBuf::from("/x/skills")),
            ]
        );
        assert!(skill_dirs_from(env(&[])).is_empty());
    }

    #[test]
    fn terminal_skills_are_found_per_program_and_reported() {
        let d = tempfile::tempdir().unwrap();
        let skill = |root: &str, name: &str, body: &str| {
            let s = d.path().join(root).join(name);
            std::fs::create_dir_all(&s).unwrap();
            std::fs::write(s.join("SKILL.md"), body).unwrap();
        };
        skill(
            "claude",
            "herdr",
            "---\nname: herdr\n---\nControl Herdr panes.",
        );
        skill(
            "claude",
            "other",
            "Write docs. Not herdrish, no tmuxy words.",
        );
        skill("codex", "mux", "Drives tmux send-keys.");
        std::fs::write(d.path().join("claude/README"), "herdr").unwrap();
        let dirs = vec![
            ("claude", d.path().join("claude")),
            ("codex", d.path().join("codex")),
            ("codex", d.path().join("missing")),
        ];
        let found = terminal_skills(&dirs);
        assert_eq!(
            found,
            [
                ("claude", d.path().join("claude/herdr/SKILL.md"), "herdr"),
                ("codex", d.path().join("codex/mux/SKILL.md"), "tmux"),
            ]
        );
        let r = skills_report(&found);
        assert!(
            r.contains("herdr/SKILL.md (herdr)") && r.contains("agent-fleet tell"),
            "{r}"
        );
        assert_eq!(skills_report(&[]), "");
        assert_eq!(
            project_skill_dirs(Path::new("/co"))[0].1,
            Path::new("/co/.claude/skills")
        );
    }

    #[test]
    fn coordinator_tick_config_defaults_to_prs_without_probes() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(tick_config(d.path()).unwrap(), TickConfig::default());
        std::fs::write(
            d.path().join("fleet.toml"),
            "[coordinator_tick]\nprs = false\n[coordinator_tick.probes]\ndecisions = \"bin/watermark\"\n",
        )
        .unwrap();
        let c = tick_config(d.path()).unwrap();
        assert!(!c.prs);
        assert_eq!(c.probes["decisions"], "bin/watermark");
    }

    #[test]
    fn the_tick_table_keeps_the_machine_fleet_config_spawnable() {
        let d = tempfile::tempdir().unwrap();
        init(d.path(), &["claude"]).unwrap();
        let p = d.path().join("fleet.toml");
        let src = std::fs::read_to_string(&p).unwrap();
        std::fs::write(
            &p,
            format!("{src}\n[coordinator_tick]\nprs = false\n[coordinator_tick.probes]\ndecisions = \"true\"\n"),
        )
        .unwrap();
        crate::spawn::FleetConfig::parse(&std::fs::read_to_string(&p).unwrap()).unwrap();
    }

    #[test]
    fn coordinator_tick_probe_names_and_commands_must_be_usable() {
        let d = tempfile::tempdir().unwrap();
        for (name, command, error) in [
            ("bad name", "true", "no whitespace"),
            ("bad.name", "true", "no whitespace"),
            ("ok", "", "empty command"),
        ] {
            std::fs::write(
                d.path().join("fleet.toml"),
                format!("[coordinator_tick.probes]\n{name:?} = {command:?}\n"),
            )
            .unwrap();
            let e = tick_config(d.path()).unwrap_err().to_string();
            assert!(e.contains(error), "{e}");
        }
    }
}
