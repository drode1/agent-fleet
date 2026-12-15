//! The watch tick: every process an agent started, classified `working`, `waiting`, `hung` or
//! `orphan`. One classifier, pure: the host feeds it a process table each tick and what it
//! read off the machine. The host logs `hung` as `proc.hung`; doctor, `kill` and
//! `agent-fleet proc` read that, the host's `proc.orphaned` proofs and the lock queues.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};

use crate::event::{Body, Event, Known, MsgSent, ProcessHung};
use crate::host::Host;
use crate::scan::{Proc, Procs};
use crate::state::State;

/// How often the host runs the watch tick.
pub const EVERY: std::time::Duration = std::time::Duration::from_secs(120);
/// Younger processes are not classified: a command that short is not stuck.
pub const MIN_AGE: Duration = Duration::minutes(2);
/// Idle this many ticks in a row is hung.
pub const HUNG_TICKS: u32 = 2;
/// A wait this long is reported: nothing waits more than 30 min.
pub const WAIT_MAX: Duration = Duration::minutes(30);

/// Readers at the end of a pipe: idle by design while their writer lives.
const FILTERS: &[&str] = &[
    "grep", "egrep", "fgrep", "ugrep", "rg", "awk", "gawk", "sed", "head", "tail", "cut", "tr",
    "tee", "jq", "cat",
];

/// The shells an agent runs its commands in; their subtrees are what the agent started.
const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh", "fish"];

#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    Working,
    /// In a known queue: `on` is the resource, `since` when it joined.
    Waiting {
        on: String,
        since: DateTime<Utc>,
    },
    /// Idle this tick, but not yet for `HUNG_TICKS` ticks or not provably (no `output_at`).
    Idle,
    Hung(Evidence),
    /// Proved orphaned; `why` is the proof.
    Orphan {
        why: String,
    },
}

/// Why a process is hung: its CPU over the last interval, when its output file last
/// changed (`None`: its output is no file), and its deepest descendant's command.
#[derive(Debug, Clone, PartialEq)]
pub struct Evidence {
    pub cpu_pct: u32,
    pub output_at: Option<DateTime<Utc>>,
    pub deepest: Option<String>,
}

impl Evidence {
    pub fn text(&self, ticks_min: i64) -> String {
        let out = self.output_at.map_or("output not a file".to_string(), |t| {
            format!("no output since {}", t.format("%H:%M"))
        });
        let deepest = self
            .deepest
            .as_deref()
            .map(|d| format!("; deepest: {}", short_cmd(d)))
            .unwrap_or_default();
        format!(
            "{}% CPU, {out}, no working child for {ticks_min}m{deepest}",
            self.cpu_pct
        )
    }
}

/// A command line cut to fit a one-line notice.
pub fn short_cmd(c: &str) -> String {
    const MAX: usize = 120;
    match c.char_indices().nth(MAX) {
        Some((i, _)) => format!("{}…", &c[..i]),
        None => c.to_string(),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Classified {
    pub pid: u32,
    /// The agent that started it; `None` for an orphan no worktree claims.
    pub agent: Option<String>,
    pub verdict: Verdict,
}

/// A booted simulator as `simctl list` reports it. `os` is the heading's version (`18.2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimDevice {
    pub id: String,
    pub name: String,
    pub os: Option<String>,
}

/// What the host read off the machine for one tick, beside the process table.
#[derive(Debug, Default)]
pub struct Seen {
    /// Agent id → the agent program's pid.
    pub agents: Vec<(String, u32)>,
    /// Lock waiters: pid → (resource, since).
    pub waiting: HashMap<u32, (String, DateTime<Utc>)>,
    /// Proved orphans: pid → (why, the agent whose worktree it runs in).
    pub orphans: HashMap<u32, (String, Option<String>)>,
    /// `run --detach` jobs whose leader is still the recorded process: (agent, leader pid).
    /// The leader's whole tree is the agent's for the watch (#449).
    pub detached: Vec<(String, u32)>,
    /// Processes with a listening TCP socket: servers, kept on purpose.
    pub listening: HashSet<u32>,
    /// Processes with an established TCP connection: a command holding one waits on the network.
    pub connected: HashSet<u32>,
    /// When each process's stdout/stderr file last changed; `None` when it could not be read,
    /// and then nothing is proved hung.
    pub output_at: Option<HashMap<u32, DateTime<Utc>>>,
    /// Booted simulators, used to resolve a destination that names a device rather than its UDID.
    pub simulators: Vec<SimDevice>,
    /// The `ios` check preset is on (`[checks] ios = true`): its device tools work while they
    /// run. Off, no process is a device tool.
    pub ios: bool,
}

/// The classifier's memory between ticks: the last table and each process's idle streak.
#[derive(Debug, Default)]
pub struct Watch {
    prev: Option<(Procs, DateTime<Utc>)>,
    idle: HashMap<(u32, Option<DateTime<Utc>>), u32>,
    /// The last step only remembered its table: it classified nothing.
    fresh: bool,
}

impl Watch {
    /// The table the last tick read, when that tick classified it.
    pub fn last(&self) -> Option<&Procs> {
        self.prev.as_ref().filter(|_| !self.fresh).map(|(p, _)| p)
    }

    /// One tick. The first only remembers the table: CPU needs two. So does a tick after a
    /// gap of more than two intervals (the machine slept): idle streaks only count real ticks.
    pub fn step(&mut self, now: Procs, at: DateTime<Utc>, seen: &Seen) -> Vec<Classified> {
        let Some((before, then)) = self
            .prev
            .take()
            .filter(|(_, then)| at - *then <= Duration::from_std(EVERY * 2).unwrap_or(MIN_AGE))
        else {
            (self.prev, self.fresh) = (Some((now, at)), true);
            self.idle.clear();
            return Vec::new();
        };
        self.fresh = false;
        let ms = (at - then).num_milliseconds().max(1) as u64;
        let mut t = Tick::new(&now, &before, then, at, ms, seen, &self.idle);
        for (agent, apid) in &seen.agents {
            for &shell in t.kids(*apid).to_vec().iter() {
                if SHELLS.contains(&now.0[&shell].name.as_str()) {
                    // A tool shell runs one command; a connection anywhere in it (`gh … --watch
                    // | tail`) makes all of it a network wait, not classified, its streaks ended.
                    if now.tree(shell).iter().any(|p| seen.connected.contains(p)) {
                        t.skip(shell);
                        continue;
                    }
                    // A pipeline's members are siblings: the reader is not hung while its
                    // producer works, so one busy member makes the whole command busy.
                    let mut ranges = Vec::new();
                    let members = t.kids(shell).to_vec();
                    for &c in &members {
                        let begin = t.out.len();
                        t.worked = false;
                        t.visit(c, agent);
                        ranges.push((begin, t.out.len(), t.worked));
                    }
                    // A reader judged hung beside a live writer (another member of its
                    // group that is not hung itself: too young, or waiting) is not hung: the
                    // writer is the one to judge. The same rule applies at every level of
                    // the walk; this is the pipeline directly under the tool shell.
                    let member_ranges = members
                        .iter()
                        .zip(&ranges)
                        .map(|(&pid, r)| (pid, r.0, r.1))
                        .collect::<Vec<_>>();
                    t.revive_pipeline_readers(&member_ranges);
                    let busy = ranges.iter().any(|r| r.2);
                    let start = ranges.first().map_or(t.out.len(), |r| r.0);
                    if busy {
                        // Only members that did no work themselves: a busy member's own
                        // subtree stays judged per process.
                        for &(a, z, _) in ranges.iter().filter(|r| !r.2) {
                            t.revive(a, z);
                        }
                    } else {
                        t.spare_followers(start);
                    }
                }
            }
        }
        // A `run --detach` job's tree is its owner's however it reparents: the watch walks
        // it like a pane's, so a hung or runaway member names the agent to ask (#449).
        for (agent, pid) in &seen.detached {
            let Some(p) = now.0.get(pid) else {
                continue;
            };
            if p.zombie || t.visited.contains(&(*pid, p.started)) {
                continue;
            }
            t.visit(*pid, agent);
        }
        for (&pid, (why, agent)) in &seen.orphans {
            if now.0.get(&pid).is_some_and(|p| !p.zombie) && !t.out.iter().any(|c| c.pid == pid) {
                t.out.push(Classified {
                    pid,
                    agent: agent.clone(),
                    verdict: Verdict::Orphan { why: why.clone() },
                });
            }
        }
        let (mut out, mut next, visited) = (t.out, t.next, t.visited);
        // A live process this tick did not walk (its pane unreadable) keeps its streak.
        for (k, n) in &self.idle {
            if !visited.contains(k) && now.0.get(&k.0).is_some_and(|p| p.started == k.1) {
                next.insert(*k, *n);
            }
        }
        out.sort_by_key(|c| c.pid);
        self.idle = next;
        self.prev = Some((now, at));
        out
    }
}

/// One tick's walk over the agents' trees.
struct Tick<'a> {
    now: &'a Procs,
    before: &'a Procs,
    then: DateTime<Utc>,
    at: DateTime<Utc>,
    ms: u64,
    seen: &'a Seen,
    children: HashMap<u32, Vec<u32>>,
    streaks: &'a HashMap<(u32, Option<DateTime<Utc>>), u32>,
    next: HashMap<(u32, Option<DateTime<Utc>>), u32>,
    visited: HashSet<(u32, Option<DateTime<Utc>>)>,
    out: Vec<Classified>,
    /// Set when a process did work itself (`works`); a listener or a lock wait keeps its
    /// parent busy but is not work a pipeline reader waits on.
    worked: bool,
}

/// One `-destination` value's device selectors. `ps` loses argv quoting, so values are
/// reassembled as words; a trailing positional action (`… name=iPhone 16 test`) is stripped
/// before the exact device-name match below.
#[derive(Default)]
struct Destination {
    ids: HashSet<String>,
    name: Option<String>,
    os: Option<String>,
}

/// Positional xcodebuild actions `ps` can leave after an unquoted destination value.
const XCODEBUILD_ACTIONS: &[&str] = &[
    "analyze",
    "archive",
    "build",
    "build-for-testing",
    "clean",
    "install",
    "installsrc",
    "test",
    "test-without-building",
];

/// The device name in a destination, without a trailing xcodebuild action that `ps` unquoting
/// folded into it. Nothing else is stripped: the device name itself must match exactly.
fn destination_name(value: &str) -> String {
    let mut words: Vec<&str> = value.split_whitespace().collect();
    while words.last().is_some_and(|word| {
        XCODEBUILD_ACTIONS
            .iter()
            .any(|action| word.eq_ignore_ascii_case(action))
    }) {
        words.pop();
    }
    words.join(" ")
}

/// Every `-destination` in an argv.
fn destinations(args: &str) -> Vec<Destination> {
    let w: Vec<&str> = args.split_whitespace().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < w.len() {
        let destination = if w[i] == "-destination" {
            Some(String::new())
        } else {
            w[i].strip_prefix("-destination=").map(str::to_string)
        };
        let is_destination = destination.is_some();
        let (value, next) = if let Some(mut value) = destination {
            let mut j = i + 1;
            while j < w.len() && !w[j].starts_with('-') {
                if !value.is_empty() {
                    value.push(' ');
                }
                value.push_str(w[j]);
                j += 1;
            }
            (value, j)
        } else {
            (String::new(), i + 1)
        };
        if is_destination {
            let mut d = Destination::default();
            for piece in value.split(',') {
                let piece = piece.trim().trim_matches(|c| c == '"' || c == '\'');
                let Some((key, value)) = piece.split_once('=') else {
                    continue;
                };
                let value = value.trim().trim_matches(|c| c == '"' || c == '\'');
                match key.to_ascii_lowercase().as_str() {
                    "id" => {
                        let ids = crate::scan::embedded_udids(value);
                        if ids.len() == 1 {
                            d.ids.extend(ids);
                        }
                    }
                    "name" => {
                        let name = destination_name(value);
                        if !name.is_empty() {
                            d.name = Some(name);
                        }
                    }
                    "os" => d.os = value.split_whitespace().next().map(str::to_string),
                    _ => {}
                }
            }
            out.push(d);
        }
        i = next;
    }
    out
}

/// The UDIDs named by every `-destination` value.
#[cfg(test)]
fn destination_ids(args: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    for d in destinations(args) {
        out.extend(d.ids);
    }
    out
}

fn words_key(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn version(s: &str) -> Option<Vec<u64>> {
    let mut parts = Vec::new();
    for piece in s.split('.') {
        let digits: String = piece.chars().take_while(|c| c.is_ascii_digit()).collect();
        if digits.is_empty() {
            return None;
        }
        parts.push(digits.parse().ok()?);
    }
    (!parts.is_empty()).then_some(parts)
}

fn version_pad(v: &[u64], n: usize) -> Vec<u64> {
    let mut v = v.to_vec();
    v.resize(n, 0);
    v
}

/// The single booted device a named destination resolves to. After known xcodebuild actions
/// are stripped from the reassembled value, the device name must match exactly; more than one
/// surviving device is ambiguous.
fn resolve_destination(d: &Destination, booted: &[SimDevice]) -> Option<String> {
    let name = words_key(d.name.as_deref()?);
    let mut candidates: Vec<&SimDevice> = booted
        .iter()
        .filter(|device| words_key(&device.name) == name)
        .collect();
    if let Some(wanted) = d.os.as_deref() {
        if wanted.eq_ignore_ascii_case("latest") {
            let versions: Vec<Vec<u64>> = candidates
                .iter()
                .filter_map(|device| device.os.as_deref().and_then(version))
                .collect();
            let width = versions.iter().map(Vec::len).max()?;
            let latest = versions.iter().map(|v| version_pad(v, width)).max()?;
            candidates.retain(|device| {
                device
                    .os
                    .as_deref()
                    .and_then(version)
                    .is_some_and(|v| version_pad(&v, width) == latest)
            });
        } else {
            let wanted = version(wanted)?;
            candidates.retain(|device| {
                device.os.as_deref().and_then(version).is_some_and(|have| {
                    let width = have.len().max(wanted.len());
                    version_pad(&have, width) == version_pad(&wanted, width)
                })
            });
        }
    }
    let ids: HashSet<String> = candidates.iter().map(|device| device.id.clone()).collect();
    (ids.len() == 1).then(|| ids.into_iter().next())?
}

/// UDIDs given as their own argv words or through `--udid`/`-d`; unlike simulator paths, a
/// UDID-shaped component inside another argument is not evidence the driver targets it.
fn argv_device_ids(args: &str) -> HashSet<String> {
    let w: Vec<&str> = args.split_whitespace().collect();
    let mut out = HashSet::new();
    for (i, t) in w.iter().enumerate() {
        let id = if matches!(*t, "--udid" | "-d") {
            w.get(i + 1).copied()
        } else {
            t.strip_prefix("--udid=")
                .or(Some(*t).filter(|t| crate::scan::udid_shaped(t)))
        };
        if let Some(id) = id.filter(|id| crate::scan::udid_shaped(id)) {
            out.insert(id.to_ascii_lowercase());
        }
    }
    out
}

/// The device or devices an `xcodebuild` argv proves it tests on: destination ids, named
/// destinations that resolve to exactly one booted device, or exactly one explicit UDID
/// argument. Anything less certain is ambiguous and earns no credit.
fn driver_devices(args: &str, booted: &[SimDevice]) -> HashSet<String> {
    let mut out = HashSet::new();
    for d in destinations(args) {
        out.extend(d.ids.iter().cloned());
        if let Some(id) = resolve_destination(&d, booted) {
            out.insert(id);
        }
    }
    if !out.is_empty() {
        return out;
    }
    let explicit = argv_device_ids(args);
    if explicit.len() == 1 {
        explicit
    } else {
        HashSet::new()
    }
}

fn simulator_runner(p: &Proc) -> bool {
    p.name == "xctest" || p.name.ends_with("-Runner") || p.name.starts_with("WebDriverAgentRunner")
}

/// Installed apps run below the device UDID's own `data/Containers`, whether the device is a
/// regular one (`Devices/<UDID>`) or a parallel-test clone (`XCTestDevices/<UDID>`).
fn simulator_container(p: &Proc, device: &str) -> bool {
    let container = format!("/{device}/data/containers/");
    p.args
        .as_deref()
        .is_some_and(|a| a.to_ascii_lowercase().contains(&container))
}

/// A simulator process that is the test runner or the app under test, not one of the
/// booted device's always-on daemons.
fn simulator_test_workload(p: &Proc, device: &str) -> bool {
    simulator_runner(p) || simulator_container(p, device)
}

/// The app under test itself, rather than its runner: the first containerized process is the
/// baseline after which WebKit XPC services count as the same test's work.
fn simulator_app(p: &Proc, device: &str) -> bool {
    simulator_container(p, device) && !simulator_runner(p)
}

fn xcodebuild_test(p: &Proc) -> bool {
    p.name == "xcodebuild"
        && p.args.as_deref().is_some_and(|a| {
            a.split_whitespace()
                .any(|w| matches!(w, "test" | "test-without-building"))
        })
}

/// The one driver a parallel-testing clone belongs to: exactly one live xcodebuild test must
/// have started before the clone's launchd. Two or more overlapping candidates own nothing;
/// a driver that started after it can never own it.
fn clone_driver(now: &Procs, launchd_started: DateTime<Utc>) -> Option<u32> {
    let mut owner = None;
    let mut candidates = 0usize;
    for (&pid, p) in &now.0 {
        if p.zombie || !xcodebuild_test(p) {
            continue;
        }
        if p.started.is_some_and(|started| started < launchd_started) {
            owner = Some(pid);
            candidates += 1;
        }
    }
    if candidates == 1 { owner } else { None }
}

impl<'a> Tick<'a> {
    /// `ms` is the CPU sample (`before` to `now`); `then` is how far back output and new
    /// children count as work.
    fn new(
        now: &'a Procs,
        before: &'a Procs,
        then: DateTime<Utc>,
        at: DateTime<Utc>,
        ms: u64,
        seen: &'a Seen,
        streaks: &'a HashMap<(u32, Option<DateTime<Utc>>), u32>,
    ) -> Self {
        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        for (&pid, p) in &now.0 {
            // A zombie (STAT Z) has exited: nothing to classify, kill or wait on, and no child
            // that started. Only its parent can reap it.
            if p.zombie {
                continue;
            }
            children.entry(p.ppid).or_default().push(pid);
        }
        Tick {
            now,
            before,
            then,
            at,
            ms,
            seen,
            children,
            streaks,
            next: HashMap::new(),
            visited: HashSet::new(),
            out: Vec::new(),
            worked: false,
        }
    }

    fn kids(&self, pid: u32) -> &[u32] {
        self.children.get(&pid).map_or(&[], Vec::as_slice)
    }

    /// CPU ms `pid` used since the last tick; all of it when it started since.
    fn used(&self, pid: u32) -> u64 {
        let p = &self.now.0[&pid];
        let was = self.before.0.get(&pid).filter(|b| same(b, p));
        p.cpu_ms.saturating_sub(was.map_or(0, |b| b.cpu_ms))
    }

    fn fresh(&self, pid: u32) -> bool {
        self.before
            .0
            .get(&pid)
            .is_none_or(|b| !same(b, &self.now.0[&pid]))
    }

    fn wrote(&self, pid: u32) -> Option<DateTime<Utc>> {
        self.seen.output_at.as_ref()?.get(&pid).copied()
    }

    /// An `xcodebuild` test run whose own simulator-hosted test work is making progress.
    /// Credit is tied to the destination UDID's `launchd_sim`, or to a parallel-testing clone
    /// uniquely assigned to this driver by launch order, never to another simulator on the host.
    /// The runner, app, and post-app WebKit work count, summed over the interval at the usual
    /// 1% line; a newly started one proves launch for that tick even before CPU.
    fn simulator_progress(&self, pid: u32) -> Option<String> {
        let p = &self.now.0[&pid];
        if !xcodebuild_test(p) {
            return None;
        }
        let (started, args) = (p.started?, p.args.as_deref()?);
        let devices = driver_devices(args, &self.seen.simulators);
        let mut roots: Vec<(u32, String)> = Vec::new();
        for (&root, proc) in &self.now.0 {
            if proc.name != "launchd_sim" || proc.zombie {
                continue;
            }
            let Some(root_args) = proc.args.as_deref() else {
                continue;
            };
            let ids = crate::scan::embedded_udids(root_args);
            if ids.len() != 1 {
                continue;
            }
            let device = ids.into_iter().next().unwrap();
            let explicit = devices.contains(&device);
            // Parallel-testing clones are made inside xcodebuild, not by a persistent simctl
            // child. CoreSimulator lays them out under XCTestDevices; launch order assigns a
            // clone only when exactly one live test driver started before it.
            let clone_layout = root_args
                .to_ascii_lowercase()
                .contains(&format!("/xctestdevices/{device}/"));
            let clone = !explicit
                && clone_layout
                && proc
                    .started
                    .is_some_and(|s| clone_driver(self.now, s) == Some(pid));
            if explicit || clone {
                roots.push((root, device));
            }
        }
        if roots.is_empty() {
            return None;
        }

        // The app under test is the time boundary for WebKit XPC work: booted daemons predate
        // it even when xcodebuild booted the device, while WebContent and its peers start after.
        let mut apps: HashMap<String, DateTime<Utc>> = HashMap::new();
        for (root, device) in &roots {
            for q in self.now.tree(*root) {
                if q == *root {
                    continue;
                }
                let proc = &self.now.0[&q];
                let Some(started_at) = proc.started else {
                    continue;
                };
                if !proc.zombie && started_at >= started && simulator_app(proc, device) {
                    apps.entry(device.clone())
                        .and_modify(|at| *at = (*at).min(started_at))
                        .or_insert(started_at);
                }
            }
        }

        let mut used = 0_u64;
        let mut fresh = None;
        for (root, device) in roots {
            for q in self.now.tree(root) {
                if q == root {
                    continue;
                }
                let proc = &self.now.0[&q];
                let Some(process_started) = proc.started else {
                    continue;
                };
                let webkit_after_app = proc.name.starts_with("com.apple.WebKit.")
                    && apps.get(&device).is_some_and(|app| process_started >= *app);
                if proc.zombie
                    || process_started < started
                    || !(simulator_test_workload(proc, &device) || webkit_after_app)
                {
                    continue;
                }
                used = used.saturating_add(self.used(q));
                if self.fresh(q) {
                    fresh = Some(q);
                }
            }
        }
        if let Some(q) = fresh {
            Some(format!("simulator test process {q} started"))
        } else if used.saturating_mul(100) > self.ms {
            Some(format!(
                "simulator test processes used {used} ms of CPU in {} ms",
                self.ms
            ))
        } else {
            None
        }
    }

    /// Why `pid` is working on its own, if it is: an `ios` preset device tool other than
    /// `simctl bootstatus`, an `xcodebuild` test whose simulator-hosted worker progresses,
    /// over 1% CPU, its output file changed, or a child started since the last tick.
    fn works(&self, pid: u32) -> Option<String> {
        let p = &self.now.0[&pid];
        let bootstatus = p.args.as_deref().is_some_and(|a| a.contains("bootstatus"));
        let used = self.used(pid);
        if self.seen.ios && crate::scan::device_tool(p) && !bootstatus {
            Some("is a device tool".into())
        } else if let Some(why) = self.simulator_progress(pid) {
            Some(why)
        } else if used.saturating_mul(100) > self.ms {
            Some(format!("used {used} ms of CPU in {} ms", self.ms))
        } else if let Some(t) = self.wrote(pid).filter(|t| *t > self.then) {
            Some(format!("wrote output at {}", t.format("%H:%M:%S")))
        } else {
            let c = self.kids(pid).iter().find(|&&c| self.fresh(c))?;
            Some(format!("started child {c}"))
        }
    }

    /// Mark `pid`'s subtree walked without classifying it.
    fn skip(&mut self, pid: u32) {
        for p in self.now.tree(pid) {
            self.visited.insert((p, self.now.0[&p].started));
        }
    }

    fn hung_range(&self, a: usize, z: usize) -> bool {
        self.out[a..z]
            .iter()
            .any(|c| matches!(c.verdict, Verdict::Hung(_)))
    }

    /// Pipeline members are siblings in one process group. A filter whose sibling subtree is
    /// not hung has a live writer somewhere in that subtree, so the writer is the one to judge.
    fn revive_pipeline_readers(&mut self, members: &[(u32, usize, usize)]) {
        for (i, &(pid, a, z)) in members.iter().enumerate() {
            let group = self.now.0[&pid].pgid;
            let live_writer = members.iter().enumerate().any(|(j, &(other, b, y))| {
                j != i && self.now.0[&other].pgid == group && !self.hung_range(b, y)
            });
            let reader = FILTERS.contains(&self.now.0[&pid].name.as_str());
            if group.is_some() && reader && live_writer && self.hung_range(a, z) {
                self.revive(a, z);
            }
        }
    }

    /// The command is busy: what `visit` classified in `out[a..z]` (an idle member's subtree)
    /// as idle or hung is waiting on a working sibling, and its streak ends.
    fn revive(&mut self, a: usize, z: usize) {
        for c in &mut self.out[a..z] {
            if matches!(c.verdict, Verdict::Idle | Verdict::Hung(_)) {
                c.verdict = Verdict::Working;
                let p = &self.now.0[&c.pid];
                self.next.remove(&(c.pid, p.started));
            }
        }
    }

    /// Idle by design, never HUNG: a follower of a file (`tail -f/-F/--follow`, `less +F`,
    /// `journalctl -f/--follow`) has no producer process to wait on, Xcode's simulator
    /// service daemons sit idle for as long as their device is booted, and `git fsmonitor--daemon
    /// run` waits on file events.
    // ponytail: daemons are spared by name without asking whether a device is booted; add the
    // `simctl list` check if one is ever seen hung with its device shut down.
    fn idle_by_design(p: &Proc) -> bool {
        let words = || p.args.as_deref().unwrap_or("").split_whitespace();
        let flag = |w: &str, long: &str, short: &[char]| {
            w == long
                || w.starts_with(&format!("{long}="))
                || (w.starts_with('-') && !w.starts_with("--") && w.contains(short))
        };
        match p.name.as_str() {
            "tail" => words().any(|w| flag(w, "--follow", &['f', 'F'])),
            "journalctl" => words().any(|w| flag(w, "--follow", &['f'])),
            "less" => words().any(|w| w == "+F" || w == "--follow-name"),
            "DTServiceHub" | "launchd_sim" | "SimulatorTrampoline" => true,
            // Claude Code's git file-system watcher waits on file events, and the stopper
            // subshell of its `sh -c … "$@"` wrapper (a fork, same argv) on its stdin (#463).
            "git" | "sh" => words()
                .collect::<Vec<_>>()
                .windows(2)
                .any(|w| w == ["fsmonitor--daemon", "run"]),
            _ => false,
        }
    }

    /// `sleep 270` / `timeout 270 cmd`, still inside its own duration plus one watch interval:
    /// it waits for its clock, not for anything that can hang. Past that slack the process is
    /// overdue and judged as any other. `sleep infinity` has no end to be past, so it waits by
    /// design. A fleet command that waits by design (#316) is timed the same way by its own
    /// deadline: a merge on pending checks (its hub wait plus a gate), a spawn on its agent, a
    /// self-update on its build and lock.
    fn timed_wait(&self, p: &Proc) -> bool {
        let Some(started) = p.started else {
            return false;
        };
        let mut words = p.args.as_deref().unwrap_or("").split_whitespace();
        let secs = |w: &str| -> Option<f64> {
            let (num, unit) = match w.char_indices().last()? {
                (i, 's' | 'm' | 'h' | 'd') => w.split_at(i),
                _ => (w, "s"),
            };
            let n: f64 = num
                .parse()
                .ok()
                .filter(|n: &f64| n.is_finite() && *n >= 0.0)?;
            Some(
                n * match unit {
                    "m" => 60.0,
                    "h" => 3600.0,
                    "d" => 86400.0,
                    _ => 1.0,
                },
            )
        };
        let total = match p.name.as_str() {
            "sleep" => {
                words.next();
                let w: Vec<&str> = words.collect();
                if w == ["infinity"] {
                    return true;
                }
                w.iter().map(|w| secs(w)).sum::<Option<f64>>()
            }
            // The first word that is not a flag is the duration (`-s KILL` takes a value).
            "timeout" => {
                words.next();
                let mut prev_takes_value = false;
                words
                    .find(|w| {
                        let skip = prev_takes_value || w.starts_with('-');
                        prev_takes_value = matches!(*w, "-s" | "--signal" | "-k" | "--kill-after");
                        !skip
                    })
                    .and_then(secs)
            }
            "agent-fleet" => match p.args.as_deref().and_then(crate::kill::fleet_subcommand) {
                Some("merge") => Some(crate::merge::WAIT + crate::merge::GATE_MAX),
                Some("spawn") => Some(crate::spawn::WAIT),
                Some("self-update") => Some(crate::update::WAIT + crate::update::LOCK_WAIT),
                _ => None,
            }
            .map(|d| d.as_secs_f64()),
            _ => None,
        };
        total.is_some_and(|t| {
            (self.at - started).num_milliseconds() as f64 / 1000.0 < t + EVERY.as_secs_f64()
        })
    }

    /// A command whose hung members are all idle by design is not hung. A wrapper (`bash -c
    /// 'tail -f x'`) is hung beside its follower and is spared with it, when every hung process
    /// under it is one. Any other lone filter blocked on a pipe nobody writes is a real hang.
    fn spare_followers(&mut self, start: usize) {
        let hung = |c: &Classified| matches!(c.verdict, Verdict::Hung(_));
        let members: HashSet<u32> = self.out[start..]
            .iter()
            .filter(|c| hung(c))
            .map(|c| c.pid)
            .collect();
        // A process idle by design is classified `Idle` outright, yet a wrapper over it is
        // still waiting on it: count it in the shape of the tree without asking whether it hung.
        let designed: HashSet<u32> = self.out[start..]
            .iter()
            .filter(|c| Self::idle_by_design(&self.now.0[&c.pid]))
            .map(|c| c.pid)
            .collect();
        let counted: HashSet<u32> = members.union(&designed).copied().collect();
        let spared = |pid: u32| {
            let by_design =
                |q: u32| Self::idle_by_design(&self.now.0[&q]) || self.timed_wait(&self.now.0[&q]);
            // A launcher that only runs another command: a shell, or an exec-style wrapper.
            let wrapper = |q: u32| {
                let n = self.now.0[&q].name.as_str();
                SHELLS.contains(&n)
                    || ["timeout", "env", "nohup", "nice", "script", "xargs"].contains(&n)
            };
            let under = |q: u32| -> Vec<u32> {
                self.now
                    .tree(q)
                    .into_iter()
                    .filter(|d| *d != q && counted.contains(d))
                    .collect()
            };
            // The reader of a pipe whose producer is a follower (`tail -f X | grep …`) or a
            // fleet command that waits (`agent-fleet merge … | grep`): one process group, and
            // the producer waits by design.
            // ponytail: a non-job-control shell puts every sibling in one group, so only a known
            // filter counts as a reader; match the pipe's inode to cover any other reader.
            let piped = |r: u32| {
                let pgid = self.now.0[&r].pgid;
                under(r).is_empty()
                    && FILTERS.contains(&self.now.0[&r].name.as_str())
                    && pgid.is_some()
                    && counted
                        .iter()
                        .any(|&q| q != r && self.now.0[&q].pgid == pgid && by_design(q))
            };
            let below = under(pid);
            by_design(pid)
                || piped(pid)
                || (wrapper(pid)
                    && !below.is_empty()
                    && below.iter().all(|&q| {
                        if under(q).is_empty() {
                            by_design(q) || piped(q)
                        } else {
                            wrapper(q)
                        }
                    }))
        };
        if members.iter().all(|&p| spared(p)) {
            for c in &mut self.out[start..] {
                if hung(c) {
                    c.verdict = Verdict::Idle;
                }
            }
        }
    }

    fn deepest(&self, pid: u32) -> Option<(usize, u32)> {
        self.kids(pid)
            .iter()
            .map(|&c| self.deepest(c).map_or((1, c), |(d, p)| (d + 1, p)))
            .max_by_key(|&(d, p)| (d, std::cmp::Reverse(p)))
    }

    /// Classify `pid` and its subtree; `true` when anything in it is busy.
    fn visit(&mut self, pid: u32, agent: &str) -> bool {
        let p = &self.now.0[&pid];
        let old = p.started.is_some_and(|s| self.at - s >= MIN_AGE);
        let key = (pid, p.started);
        // Walked: a streak it does not renew this tick ends (a wait or a listen breaks it).
        self.visited.insert(key);
        let push = |t: &mut Self, verdict| {
            t.out.push(Classified {
                pid,
                agent: Some(agent.to_string()),
                verdict,
            })
        };
        if let Some((on, since)) = self.seen.waiting.get(&pid) {
            self.skip(pid);
            if old {
                let verdict = Verdict::Waiting {
                    on: on.clone(),
                    since: *since,
                };
                push(self, verdict);
            }
            return true;
        }
        // An MCP server is skipped, not busy: its parent can still be hung. A listener is a
        // server it keeps, and keeps its parent busy. A skipped subtree's streaks end.
        let mcp = is_mcp(p);
        if mcp || self.seen.listening.contains(&pid) {
            self.skip(pid);
            return !mcp;
        }
        let mut busy = false;
        let mut ranges = Vec::new();
        for c in self.kids(pid).to_vec() {
            let begin = self.out.len();
            busy |= self.visit(c, agent);
            ranges.push((c, begin, self.out.len()));
        }
        self.revive_pipeline_readers(&ranges);
        let works = self.works(pid).is_some();
        self.worked |= works;
        busy |= works;
        if !old {
            return busy;
        }
        if busy {
            push(self, Verdict::Working);
            return true;
        }
        if Self::idle_by_design(p) {
            push(self, Verdict::Idle);
            return false;
        }
        // A tick that cannot see output proves nothing: the streak holds, it does not grow.
        let was = self.streaks.get(&key).copied().unwrap_or(0);
        let streak = was + u32::from(self.seen.output_at.is_some());
        self.next.insert(key, streak);
        let verdict = match &self.seen.output_at {
            Some(_) if streak >= HUNG_TICKS => Verdict::Hung(Evidence {
                cpu_pct: (self.used(pid).saturating_mul(100) / self.ms) as u32,
                output_at: self.wrote(pid),
                deepest: self.deepest(pid).and_then(|(_, d)| {
                    let d = &self.now.0[&d];
                    d.args.clone().or_else(|| Some(d.name.clone()))
                }),
            }),
            _ => Verdict::Idle,
        };
        push(self, verdict);
        false
    }
}

/// ponytail: "mcp" in a non-flag argv word marks an MCP server started through a shell
/// (`npx -y some-mcp`, `docker run … github-mcp-server`); a task naming mcp counts too.
fn is_mcp(p: &Proc) -> bool {
    p.args.as_deref().is_some_and(|a| {
        a.split_whitespace()
            .any(|w| !w.starts_with('-') && w.to_lowercase().contains("mcp"))
    })
}

// ---------- the host's tick ----------

/// What the log says of `pid`: `hung` (a `proc.hung` report), `kept` (a `proc.kept` still
/// covering it — `started` is the process's own start and `None` fails closed), `orphan`
/// (a `proc.orphaned` proof), `waiting` (in a lock's queue), else `no report`; with its
/// evidence.
pub fn verdict_of(
    s: &State,
    host: &str,
    pid: u32,
    started: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> (&'static str, Option<String>) {
    if let Some(h) = s
        .hung
        .values()
        .find(|h| h.host == host && (h.pid == pid || h.pids.contains(&pid)))
    {
        return ("hung", h.evidence.clone());
    }
    if let Some(k) = s.keep_of(host, pid, started, now) {
        return ("kept", Some(format!("{} — {}", k.why, k.agent)));
    }
    if let Some(unit) = s.service_of(host, pid, started) {
        return ("kept", Some(format!("service {unit}")));
    }
    if let Some(o) = s
        .orphan(host, pid)
        .filter(|o| crate::proof::same_start(o.started, started))
    {
        return ("orphan", Some(o.why.clone()));
    }
    for r in s.resources.values().filter(|r| r.host == host) {
        if let Some(w) = r.waiting.iter().find(|w| w.pid == pid) {
            let d = format!("for {} since {}", r.resource, crate::ui::ago(now, w.since));
            return ("waiting", Some(d));
        }
    }
    ("no report", None)
}

/// The agent and the lead that owns it, deduplicated: everyone a process notice can reach once
/// it escalates. The root coordinator only when there is no lead in the fleet tree (#456: host
/// notices are the owning lead's; the coordinator keeps decisions, blockers and READY PRs).
pub fn recipients(s: &State, agent: Option<&str>) -> Vec<String> {
    let lead = agent
        .and_then(|a| crate::doctor::escalate(s, a))
        .filter(|l| s.in_tree(l))
        .or_else(|| s.coordinator());
    let mut out: Vec<String> = Vec::new();
    for to in [agent, lead].into_iter().flatten() {
        if !out.iter().any(|o| o == to) {
            out.push(to.to_string());
        }
    }
    out
}

/// Who hears about a process at this tick. A live owner is asked alone first; after it has had
/// one sweep to act, the notice escalates to its lead (the root coordinator only when it has no
/// lead in the tree, #456). An owner down or
/// unknown cannot act, so the escalation hears immediately. With `about`, only a tell whose
/// text holds it is this notice (`untold`): a new proof gives the owner its sweep again.
#[allow(clippy::too_many_arguments)]
pub fn notice_recipients(
    s: &State,
    events: &[Event],
    agent: Option<&str>,
    kind: &str,
    key: &str,
    since: DateTime<Utc>,
    now: DateTime<Utc>,
    about: Option<&str>,
) -> Vec<String> {
    // A pane outside the fleet tree cannot act for the fleet: the escalation hears about
    // its processes as if it were down.
    let live = agent.filter(|a| s.agents.contains_key(a) && s.in_tree(a));
    // The escalation itself must be in the tree too: an outside lead is never auto-rung.
    let all: Vec<String> = recipients(s, agent)
        .into_iter()
        .filter(|to| s.in_tree(to))
        .filter(|to| Some(to.as_str()) != agent || live.is_some())
        .collect();
    let Some(agent) = live else { return all };
    let first = events
        .iter()
        .filter(|e| {
            e.ts >= since
                && matches!(&e.body, Body::Known(Known::MsgSent(m))
                    if m.kind == kind && m.reference == key && m.to == agent
                        && about.is_none_or(|a| m.text.contains(a)))
        })
        .map(|e| e.ts)
        .min();
    let sweep = Duration::from_std(EVERY).unwrap_or(MIN_AGE);
    if first.is_some_and(|t| now - t >= sweep) {
        all
    } else {
        vec![agent.to_string()]
    }
}

/// The pids of a hung report that `agent-fleet kill` would accept from anyone: `Err(why kill
/// refuses)` when the top itself is an agent, a pane, a multiplexer or above one (a report
/// nobody can act on is a false alarm), else `pids` without the protected ones.
fn killable_pids(procs: &Procs, top: u32, pids: &[u32]) -> Result<Vec<u32>, String> {
    let t: crate::kill::Table = procs
        .0
        .iter()
        .map(|(&p, x)| {
            let proc = crate::kill::Proc {
                ppid: x.ppid,
                name: x.name.clone(),
                args: x.args.clone(),
                service: x.service.clone(),
            };
            (p, proc)
        })
        .collect();
    let ok = |p: u32| crate::kill::never_killable(&t, p).is_none();
    match crate::kill::never_killable(&t, top) {
        Some(why) => Err(why),
        None => Ok(pids.iter().copied().filter(|&p| ok(p)).collect()),
    }
}
/// An orphan notice's last words: a kill line only `agent-fleet kill` accepts, by the same
/// protection rule (#302); else why it will not.
fn orphan_kill(procs: &Procs, top: u32, pids: &[u32]) -> String {
    match killable_pids(procs, top, pids) {
        Ok(ok) if !ok.is_empty() => {
            let list: Vec<String> = ok.iter().map(u32::to_string).collect();
            format!("kill: agent-fleet kill {}", list.join(" "))
        }
        Ok(_) => "agent-fleet kill accepts none of its pids".to_string(),
        Err(why) => format!("agent-fleet kill refuses it: {why}"),
    }
}

/// Each process matching `is` whose parent does not, with it and the matching ones under it.
/// Tops of one agent in one process group (a pipeline) are one: the lowest pid's.
pub fn tops(
    v: &[Classified],
    procs: &Procs,
    is: impl Fn(&Verdict) -> bool,
) -> Vec<(u32, Vec<u32>)> {
    let hit: HashSet<u32> = v.iter().filter(|c| is(&c.verdict)).map(|c| c.pid).collect();
    let mut each: Vec<u32> = hit
        .iter()
        .copied()
        .filter(|p| procs.0.get(p).is_none_or(|x| !hit.contains(&x.ppid)))
        .collect();
    each.sort_unstable();
    let group = |p: u32| {
        let agent = v.iter().find(|c| c.pid == p).map(|c| &c.agent);
        procs.0.get(&p)?.pgid.map(|g| (g, agent))
    };
    let mut out: Vec<(u32, Vec<u32>)> = Vec::new();
    for top in each {
        let pids = procs.tree(top).into_iter().filter(|p| hit.contains(p));
        let g = group(top);
        match out.iter_mut().find(|(t, _)| g.is_some() && group(*t) == g) {
            Some((_, all)) => all.extend(pids),
            None => out.push((top, pids.collect())),
        }
    }
    for (_, pids) in &mut out {
        pids.sort_unstable();
    }
    out
}

/// Who a process on `host` running in `cwd` belongs to: the actor of the latest
/// `merge.requested` for the repo, PR and sha an `agent-fleet merge <repo>#<pr> <sha>` names in
/// the argv of `pid` or of a process under it (the merge itself, or the shell that ran it), else
/// the agent whose worktree holds `cwd` (#377).
fn orphan_owner(
    s: &State,
    host: &str,
    procs: &Procs,
    pid: u32,
    cwd: Option<String>,
) -> Option<String> {
    let merge = procs.tree(pid).into_iter().find_map(|c| {
        // `agent-fleet merge <repo>#<pr> <sha>` as the CLI writes it, quoted or not; a flag
        // before the target is not read, and the cwd rule decides.
        let args = procs.0[&c].args.as_deref()?;
        let mut w = args
            .split_whitespace()
            .map(|w| w.trim_matches(|c| c == '\'' || c == '"'));
        w.find(|w| w.ends_with("agent-fleet"))?;
        w.find(|w| *w == "merge")?;
        let (repo, pr) = crate::spawn::parse_target(w.next()?).ok()?;
        let (pr, sha) = (pr?, w.next()?);
        s.merges
            .values()
            .filter(|m| {
                m.request.repo == repo
                    && m.request.pr == pr
                    && (m.request.sha.starts_with(sha) || sha.starts_with(&m.request.sha))
            })
            .max_by_key(|m| m.since)
            .map(|m| m.by.clone())
    });
    merge.or_else(|| cwd.and_then(|c| agent_in(s, host, &c)))
}

/// The live agent on `host` whose worktree holds `cwd` (the deepest one).
fn agent_in(s: &State, host: &str, cwd: &str) -> Option<String> {
    s.agents
        .iter()
        .filter(|(_, a)| a.host == host)
        .filter_map(|(id, a)| {
            let (_, w) = crate::doctor::worktree_of(s, a)?;
            let p = &w.state.path;
            (cwd == p || cwd.starts_with(&format!("{p}/"))).then_some((p.len(), id))
        })
        .max()
        .map(|(_, id)| id.clone())
}

/// How long one `lsof` or `simctl` call may take before the tick gives up on it.
const TOOL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// `cmd args`' stdout when it answered: exit 0, or exit 1 with nothing on stderr (`lsof` lists
/// nothing, or a pid exited meanwhile). An error, a signal or a timeout is no answer.
async fn run(cmd: &str, args: &[&str]) -> Option<String> {
    let mut call = tokio::process::Command::new(cmd);
    call.args(args);
    let out = match crate::kill::limited(call, TOOL_TIMEOUT).await {
        Ok(out) => out,
        Err(e) => {
            eprintln!("agent-fleet host: watch: {cmd} {args:?}: {e:#}");
            return None;
        }
    };
    let err = String::from_utf8_lossy(&out.stderr);
    match out.status.code() {
        Some(0) => {}
        Some(1) if err.trim().is_empty() => {}
        _ => {
            eprintln!("agent-fleet host: watch: {cmd} {args:?}: {}", err.trim());
            return None;
        }
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Listening and connected processes, and when each of `pids`' stdout/stderr files last
/// changed. `None` when `lsof` gives no answer: then nothing is proved hung.
async fn machine(pids: &[u32]) -> Option<(Tcp, HashMap<u32, DateTime<Utc>>)> {
    let args = ["-wnP", "-iTCP", "-sTCP:LISTEN,ESTABLISHED", "-FpT"];
    let tcp = parse_lsof_tcp(&run(crate::scan::lsof_path(), &args).await?);
    if pids.is_empty() {
        return Some((tcp, HashMap::new()));
    }
    let csv: Vec<String> = pids.iter().map(u32::to_string).collect();
    let args = ["-wnP", "-a", "-d", "1,2", "-Fpftn", "-p", &csv.join(",")];
    let files = parse_lsof_files(&run(crate::scan::lsof_path(), &args).await?);
    let output_at = files
        .into_iter()
        .filter_map(|(pid, fs)| {
            // A file it cannot stat counts as just written: unknown output proves nothing.
            let t = fs
                .iter()
                .map(|f| {
                    std::fs::metadata(f)
                        .and_then(|m| m.modified())
                        .map_or_else(|_| Utc::now(), DateTime::<Utc>::from)
                })
                .max()?;
            Some((pid, t))
        })
        .collect();
    Some((tcp, output_at))
}

// ---------- `kill`'s own check of a hung report ----------

/// How long `kill` samples the CPU of a process a hung report names. The watch's line is 1% CPU;
/// over 5 s that is 50 ms, several clock ticks on Linux and centiseconds on macOS, so one tick
/// of noise does not decide it, and 5 s is still short to wait for at a prompt. Output files and
/// start times look back over the whole hung window, not just the sample.
pub const CONFIRM: std::time::Duration = std::time::Duration::from_secs(5);

/// What `kill` reads off the machine to check a hung report itself: a report is only a claim,
/// and any process that can read the host's token file can post one.
#[derive(Debug)]
pub struct Sample {
    pub before: Procs,
    pub now: Procs,
    /// Milliseconds from `before` to `now`.
    pub ms: u64,
    pub at: DateTime<Utc>,
    /// Listeners and connections, the output files of the sampled trees, and the lock waiters.
    pub seen: Seen,
}

impl Sample {
    /// Two process tables `CONFIRM` apart, then the watch's `lsof` reads over `pids`' trees.
    pub async fn take(
        pids: &[u32],
        waiting: HashMap<u32, (String, DateTime<Utc>)>,
        ios: bool,
    ) -> Self {
        let before = Procs::read();
        let start = std::time::Instant::now();
        tokio::time::sleep(CONFIRM).await;
        let now = Procs::read();
        let ms = start.elapsed().as_millis().max(1) as u64;
        let trees: Vec<u32> = pids.iter().flat_map(|&p| now.tree(p)).collect();
        let mut seen = Seen {
            waiting,
            ios,
            simulators: booted().await,
            ..Seen::default()
        };
        if let Some(((listening, connected), output_at)) = machine(&trees).await {
            (seen.listening, seen.connected) = (listening, connected);
            seen.output_at = Some(output_at);
        }
        Sample {
            before,
            now,
            ms,
            at: Utc::now(),
            seen,
        }
    }

    /// Why this sample contradicts a report that `pid` has hung since `since`, if it does. By
    /// the watch's own rules: `pid` is still the process that hung, and one the watch reports
    /// at all (not an MCP server, not the agent's own child); nothing in its tree works
    /// (`Tick::works`), waits on a fleet lock, listens, or started or wrote output within the
    /// hung window (the watch would not have reported it); and nothing in `command`, the tool
    /// shell an agent runs it in (`None`: no agent above it), holds a TCP connection (a pipeline
    /// is one network wait). No `lsof` answer shows nothing idle.
    pub fn contradicts(
        &self,
        pid: u32,
        since: DateTime<Utc>,
        command: Option<u32>,
    ) -> Option<String> {
        let Some(p) = self.now.0.get(&pid) else {
            return Some(format!("pid {pid} is gone"));
        };
        if p.started.is_none_or(|s| s > since) {
            return Some(format!(
                "pid {pid} ({}) started after the report: it is not the process that hung",
                p.name
            ));
        }
        if command == Some(pid) || is_mcp(p) {
            return Some(format!(
                "pid {pid} ({}) is an agent's own child or an MCP server, which the watch never reports",
                p.name
            ));
        }
        if self.seen.output_at.is_none() {
            return Some("lsof gave no answer, so nothing shows it idle".into());
        }
        let then = self.at - Duration::from_std(EVERY * HUNG_TICKS).unwrap_or(MIN_AGE);
        let none = HashMap::new();
        let t = Tick::new(
            &self.now,
            &self.before,
            then,
            self.at,
            self.ms,
            &self.seen,
            &none,
        );
        let busy = |q: u32| {
            if let Some((on, _)) = self.seen.waiting.get(&q) {
                Some(format!("waits on the {on} lock"))
            } else if self.seen.listening.contains(&q) {
                Some("listens on a TCP port".into())
            } else if let Some(s) = self.now.0[&q].started.filter(|s| *s > then) {
                Some(format!("started {} ago", crate::ui::ago(self.at, s)))
            } else {
                t.works(q)
            }
        };
        let name = |q: u32| self.now.0.get(&q).map_or("?", |x| x.name.as_str());
        self.now
            .tree(command.unwrap_or(pid))
            .into_iter()
            .find(|q| self.seen.connected.contains(q))
            .map(|q| (q, "holds a TCP connection".to_string()))
            .or_else(|| {
                self.now
                    .tree(pid)
                    .into_iter()
                    .find_map(|q| busy(q).map(|why| (q, why)))
            })
            .map(|(q, why)| format!("pid {q} ({}) {why}", name(q)))
    }
}

/// Parse `simctl list devices booted`: runtime headings (`-- iOS 18.2 --`) followed by
/// `name (UDID) (Booted)`. A clone's own parentheses are why the UDID group is found from the
/// end, not as the first parenthesized word.
fn booted_devices(s: &str) -> Vec<SimDevice> {
    let mut os = None;
    let mut out = Vec::new();
    for line in s.lines() {
        let line = line.trim();
        if line.starts_with("--") && line.ends_with("--") {
            let heading = line.trim_matches('-').trim();
            os = heading.split_whitespace().last().map(str::to_string);
            continue;
        }
        let Some(booted) = line.rfind("(Booted)") else {
            continue;
        };
        let before = &line[..booted];
        let Some(open) = before.rfind('(') else {
            continue;
        };
        let Some(close) = before[open..].find(')').map(|c| open + c) else {
            continue;
        };
        let id = before[open + 1..close].trim();
        if !crate::scan::udid_shaped(id) {
            continue;
        }
        let name = before[..open].trim();
        if name.is_empty() {
            continue;
        }
        out.push(SimDevice {
            id: id.to_ascii_lowercase(),
            name: name.to_string(),
            os: os.clone(),
        });
    }
    out
}

/// The simulators booted on this host; empty off macOS or when `simctl` gives no answer.
async fn booted() -> Vec<SimDevice> {
    if !cfg!(target_os = "macos") {
        return Vec::new();
    }
    let Some(out) = run("xcrun", &["simctl", "list", "devices", "booted"]).await else {
        return Vec::new();
    };
    let mut v = booted_devices(&out);
    v.sort_by(|a, b| a.id.cmp(&b.id));
    v
}

/// The `proc.hung` reports on `host` to clear. A report that is still a top (`tops`) stands;
/// so does one whose agent's tree this tick could not walk, for a while. It clears when its
/// pid is gone or is now another process, when another report now covers it, when its walked
/// tree found it working or waiting, when it is idle by design, or when no tick confirmed it
/// for `HUNG_FRESH`.
pub fn to_clear(
    s: &State,
    host: &str,
    v: &[Classified],
    procs: &Procs,
    tops: &[(u32, Vec<u32>)],
    walked: &HashSet<String>,
    now: DateTime<Utc>,
) -> Vec<String> {
    s.hung
        .iter()
        .filter(|(_, h)| h.host == host && !tops.iter().any(|(t, _)| *t == h.pid))
        .filter(|(_, h)| {
            let Some(p) = procs.0.get(&h.pid) else {
                return true;
            };
            let covered = tops.iter().any(|(_, pids)| pids.contains(&h.pid));
            // Walked and found working or waiting; absent from the walk (reparented) proves nothing.
            let seen = h.agent.as_ref().is_some_and(|a| walked.contains(a));
            let works = v.iter().any(|c| {
                c.pid == h.pid && matches!(c.verdict, Verdict::Working | Verdict::Waiting { .. })
            });
            // Unconfirmed for HUNG_FRESH and not idle now (left the walk): nobody can re-check
            // it. One still idle (after a sleep, a blind tick) stands until the streak rebuilds.
            let idle = v
                .iter()
                .any(|c| c.pid == h.pid && c.verdict == Verdict::Idle);
            let stale = !idle
                && h.checked
                    .is_none_or(|c| now - c > crate::doctor::HUNG_FRESH);
            // Idle by design is never hung: a report an older binary logged for one clears (#463).
            let by_design = Tick::idle_by_design(p);
            (h.started.is_some() && p.started != h.started)
                || covered
                || (seen && works)
                || stale
                || by_design
        })
        .map(|(k, _)| k.clone())
        .collect()
}

/// The waits past `WAIT_MAX`: (process, the lock, since).
pub fn overdue(
    v: &[Classified],
    now: DateTime<Utc>,
) -> impl Iterator<Item = (&Classified, &String, DateTime<Utc>)> {
    v.iter().filter_map(move |c| match &c.verdict {
        Verdict::Waiting { on, since } if now - *since >= WAIT_MAX => Some((c, on, *since)),
        _ => None,
    })
}

/// Who of `to` has not been told `kind` about `key` since `since`: the log is the dedupe
/// across restarts.
pub fn unsent(
    events: &[Event],
    to: Vec<String>,
    kind: &str,
    key: &str,
    since: DateTime<Utc>,
) -> Vec<String> {
    untold(events, to, kind, key, since, None)
}

/// `unsent`, counting only an earlier tell whose text holds `about` when given: the same
/// notice, not merely one about the same key.
pub fn untold(
    events: &[Event],
    to: Vec<String>,
    kind: &str,
    key: &str,
    since: DateTime<Utc>,
    about: Option<&str>,
) -> Vec<String> {
    to.into_iter()
        .filter(|to| {
            !events.iter().any(|e| {
                e.ts >= since
                    && matches!(&e.body, Body::Known(Known::MsgSent(m))
                        if m.kind == kind && m.reference == key && &m.to == to
                            && about.is_none_or(|a| m.text.contains(a)))
            })
        })
        .collect()
}

/// Every `EVERY`: classify what the agents started, report hung processes, and tell the owning
/// agent about a hung or orphaned process and a wait past `WAIT_MAX`; one sweep later a still
/// standing one escalates to its lead (the root coordinator without one, #456).
pub(crate) async fn watch_loop(host: Arc<Host>) {
    let mut w = Watch::default();
    let mut tick = tokio::time::interval(EVERY);
    // A stalled tick must not fire the next ones back to back: streaks count real intervals.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first look waits a full interval: at start the replica may not have caught up, and a
    // live agent missing from it would look like an orphan's owner gone.
    let mut last_prs = Some(std::time::Instant::now());
    // The `gh` step runs on its own task: a slow `gh` never delays the next tick, and a step
    // still running is not started twice.
    let mut prs: Option<tokio::task::JoinHandle<()>> = None;
    loop {
        tick.tick().await;
        if let Err(err) = once(&host, &mut w).await {
            eprintln!("agent-fleet host: watch: {err:#}");
        }
        if last_prs.is_none_or(|t| t.elapsed() >= ORPHAN_PR_EVERY)
            && prs.as_ref().is_none_or(|h| h.is_finished())
        {
            last_prs = Some(std::time::Instant::now());
            let host = host.clone();
            prs = Some(tokio::spawn(async move {
                match tokio::time::timeout(ORPHAN_PR_TIMEOUT, orphan_prs(&host)).await {
                    Ok(Err(err)) => eprintln!("agent-fleet host: orphan PRs: {err:#}"),
                    Err(_) => eprintln!("agent-fleet host: orphan PRs: timed out"),
                    Ok(Ok(())) => {}
                }
            }));
        }
    }
}

/// How often the watch loop looks at GitHub for PRs no live agent owns.
const ORPHAN_PR_EVERY: std::time::Duration = std::time::Duration::from_secs(30 * 60);

const ORPHAN_PR_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// `doctor --apply` for `orphan-pr`, when fleet.toml turns it on (`[orphan_pr] apply = true`, off by
/// default): close what a merged PR supersedes, tell the root coordinator of the rest.
async fn orphan_prs(host: &Arc<Host>) -> anyhow::Result<()> {
    let cfgs =
        crate::orphanpr::watch_configs(&host.cfg.checkouts_now()?, host.cfg.config_dir.as_deref())?;
    if cfgs.is_empty() {
        return Ok(());
    }
    let view = host.view()?;
    let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
    let now = Utc::now();
    let mut seen = std::collections::BTreeSet::new();
    for mut cfg in cfgs {
        // Two checkouts may name one repo: it is looked at once.
        if let Some(r) = &mut cfg.repos {
            r.retain(|r| seen.insert(r.clone()));
        }
        let (orphans, errs) = crate::orphanpr::scan(&gh, &view.state, &cfg, now).await;
        for (repo, e) in errs {
            eprintln!("agent-fleet host: orphan PRs: {repo}: {e}");
        }
        for act in crate::orphanpr::acts(orphans, &view.state, &view.events, now) {
            match act {
                crate::orphanpr::Act::Close(o) => {
                    let note = crate::orphanpr::close_note(&gh, &o).await;
                    eprintln!("agent-fleet host: orphan PR {}#{}{note}", o.repo, o.number);
                }
                crate::orphanpr::Act::Tell { to, key, text } => {
                    host.publish(host.presence(Known::MsgSent(MsgSent {
                        to,
                        kind: "orphan-pr".into(),
                        reference: key,
                        text,
                        closes: Vec::new(),
                        group: None,
                    })))
                    .await;
                }
            }
        }
    }
    Ok(())
}

/// The detached-job roots the watch walks this tick (`agent`, `leader pid`). Signalled
/// narrowly like every other signal (#449): a `proc.detached` record only while its
/// leader still is the recorded process AND its environment reads `AGENT_FLEET_JOB` of
/// that agent; beyond the recorded groups, only reparented roots `signal_owner` gives
/// to a live agent — a pane mark alone never makes a helper daemon part of its pane
/// tenant's walk. Only linked trees attribute by cwd; a shared main checkout is
/// nobody's.
fn detached_seen(
    s: &crate::state::State,
    me: &str,
    procs: &Procs,
    env: &(impl Fn(u32) -> Option<crate::scan::Marks> + Send + Sync),
) -> Vec<(String, u32)> {
    let mut out: Vec<(String, u32)> = s
        .detached
        .values()
        .filter(|d| d.host == me)
        .filter(|d| {
            procs
                .0
                .get(&d.pid)
                .is_some_and(|p| p.started == Some(d.started))
                && env(d.pid).as_ref().and_then(|m| m.agent.as_deref()) == Some(d.agent.as_str())
        })
        .map(|d| (d.agent.clone(), d.pid))
        .collect();
    let up: HashSet<String> = s.agents.keys().cloned().collect();
    let trees: Vec<(String, String)> = s
        .assigned_worktree_details(me)
        .into_iter()
        .filter(|a| !a.in_place)
        .filter_map(|a| a.worktree.map(|w| (crate::scan::real(&w), a.agent)))
        .collect();
    let attrib = crate::scan::Attrib::of(s, me, procs, trees, env);
    let recorded: HashSet<u32> = out.iter().map(|(_, p)| *p).collect();
    for (pid, agent) in crate::scan::live_signaled_roots(procs, &attrib, &up) {
        if !recorded.contains(&pid) {
            out.push((agent, pid));
        }
    }
    out
}

/// Whether a scan proof still names the live process attempt. A missing or zombie process —
/// or one whose start differs — must not emit an orphan notice while the host scan's clear is
/// still in flight.
fn scan_proof_attempt_live(procs: &Procs, o: &crate::state::Orphan) -> bool {
    procs
        .0
        .get(&o.pid)
        .is_some_and(|p| !p.zombie && crate::proof::same_start(o.started, p.started))
}

async fn once(host: &Arc<Host>, w: &mut Watch) -> anyhow::Result<()> {
    let shells = host.pane_shells().await?;
    let procs = Procs::read();
    if procs.0.is_empty() {
        anyhow::bail!("no process table");
    }
    let view = host.view()?;
    let s = &view.state;
    let me = host.cfg.host.clone();
    let walked: HashSet<String> = shells.iter().map(|(a, _)| a.clone()).collect();
    let mut seen = Seen {
        ios: host.cfg.ios(),
        simulators: booted().await,
        ..Seen::default()
    };
    for (agent, shell) in &shells {
        for (&pid, p) in &procs.0 {
            if p.ppid == *shell {
                seen.agents.push((agent.clone(), pid));
            }
        }
    }
    let mut holders: HashMap<u32, String> = HashMap::new();
    for (name, dir) in &host.cfg.locks {
        let l = crate::scan::read_lock(dir);
        if let Some(h) = &l.holder {
            holders.insert(h.pid, name.clone());
        }
        for q in l.waiting {
            seen.waiting.insert(q.pid, (name.clone(), q.since));
        }
    }
    let kept_at = Utc::now();
    for o in s.orphans().filter(|o| o.host == me) {
        // The record is proof of one process attempt only: a missing, zombie or reused
        // pid is not reported from it while the host scan's clear is still in flight.
        if !scan_proof_attempt_live(&procs, o) {
            continue;
        }
        let p = procs.0.get(&o.pid);
        // A pid a live keep covers is no orphan: the kept process itself, or a descendant
        // inside its declared cwd tree that started at or after it.
        if s.covering_keep(
            &me,
            o.pid,
            p.and_then(|p| p.started).or(Some(o.started)),
            p.and_then(|p| p.cwd.as_deref()).or(o.cwd.as_deref()),
            // the kept pid must still run the process the keep named — a reused keep
            // pid covers nothing — and `o.pid` descend from it
            |k| {
                procs.0.get(&k.pid).and_then(|p| p.started) == Some(k.started)
                    && procs.under_any(o.pid, &HashSet::from([k.pid]))
            },
            kept_at,
        )
        .is_some()
        {
            continue;
        }
        let cwd = o.cwd.clone().or_else(|| crate::scan::cwd_of(o.pid));
        let agent = orphan_owner(s, &me, &procs, o.pid, cwd);
        seen.orphans.insert(o.pid, (o.why.clone(), agent));
    }
    seen.detached = detached_seen(s, &me, &procs, &crate::scan::env_mark);
    let pids: Vec<u32> = seen
        .agents
        .iter()
        .flat_map(|(_, a)| procs.tree(*a))
        .chain(seen.detached.iter().flat_map(|(_, d)| procs.tree(*d)))
        .collect();
    match machine(&pids).await {
        Some(((listening, connected), output_at)) => {
            (seen.listening, seen.connected) = (listening, connected);
            seen.output_at = Some(output_at);
        }
        None => seen.output_at = None,
    }
    let now = Utc::now();
    let v = w.step(procs, now, &seen);
    // A tick that only primed classified nothing: it clears and tells nothing either.
    let Some(procs) = w.last() else {
        return Ok(());
    };
    let of = |pid: u32| v.iter().find(|c| c.pid == pid);
    let up = |pid: u32| {
        procs
            .0
            .get(&pid)
            .map_or((String::from("?"), String::new()), |p| {
                let cmd = short_cmd(p.args.as_deref().unwrap_or(&p.name));
                let age = p
                    .started
                    .map(|t| format!(", up {}", crate::ui::ago(now, t)))
                    .unwrap_or_default();
                (cmd, age)
            })
    };
    // Hung: one report per topmost hung process.
    let hung = tops(&v, procs, |v| matches!(v, Verdict::Hung(_)));
    let mins = EVERY.as_secs() as i64 * HUNG_TICKS as i64 / 60;
    for (top, pids) in &hung {
        let Some(c) = of(*top) else { continue };
        let Verdict::Hung(e) = &c.verdict else {
            continue;
        };
        // Only a report its own `kill` line can act on: never an agent, a pane, or above one.
        let pids = match killable_pids(procs, *top, pids) {
            Ok(p) => p,
            Err(why) => {
                eprintln!(
                    "agent-fleet host: pid {top} looks hung but kill would refuse it, not reported: {why}"
                );
                continue;
            }
        };
        let pids = &pids;
        let key = format!("{me}:{top}");
        let mut evidence = e.text(mins);
        if let Some((_, r)) = holders
            .iter()
            .find(|(h, _)| pids.contains(h) || procs.under_any(*top, &[**h].into()))
        {
            evidence += &format!("; holds the {r} lock");
        }
        let n = hung_notice(
            s,
            procs,
            &me,
            *top,
            pids,
            c.agent.clone(),
            evidence,
            up(*top),
            now,
        );
        // Every tick it is confirmed: `checked` keeps it kill proof. Its kill line only works
        // once the report is in the log.
        let ok = host
            .publish(host.presence(Known::ProcessHung(n.record)))
            .await;
        if !ok && !n.known {
            continue;
        }
        tell(
            host,
            &view.events,
            s,
            c.agent.as_deref(),
            "HUNG",
            &key,
            n.since,
            now,
            n.text,
            None,
        )
        .await;
    }
    // A top that is no longer reportable (see `killable_pids`) stops standing, so its old record clears.
    let reportable: Vec<(u32, Vec<u32>)> = hung
        .iter()
        .filter(|(t, p)| killable_pids(procs, *t, p).is_ok())
        .cloned()
        .collect();
    for key in to_clear(s, &me, &v, procs, &reportable, &walked, now) {
        let pid = s.hung[&key].pid;
        host.publish(host.presence(Known::ProcessHung(ProcessHung {
            host: me.clone(),
            pid,
            pids: Vec::new(),
            agent: None,
            command: None,
            started: None,
            evidence: None,
            since: None,
            checked: None,
            notice: None,
        })))
        .await;
    }
    // Orphans: one tell per topmost orphan.
    let orphans = tops(&v, procs, |v| matches!(v, Verdict::Orphan { .. }));
    let lock_dead = orphans.iter().any(|(t, _)| {
        of(*t).is_some_and(
            |c| matches!(&c.verdict, Verdict::Orphan { why } if why.contains("lock owner dead")),
        )
    });
    let devices: Vec<String> = if lock_dead && seen.ios {
        seen.simulators.iter().map(|d| d.id.clone()).collect()
    } else {
        Vec::new()
    };
    for (top, pids) in orphans {
        let Some(c) = of(top) else { continue };
        let Verdict::Orphan { why } = &c.verdict else {
            continue;
        };
        let key = format!("{me}:{top}");
        let Some(o) = s.orphan(&me, top) else {
            continue;
        };
        let (cmd, age) = up(top);
        // A stray in a live agent's tree is that agent's business: never a kill hint —
        // the notice asks its owner (#449). True orphans get the kill line.
        let report_only = s
            .proof(&me, top)
            .is_some_and(crate::state::ProcProof::report_only);
        let kill = if report_only {
            c.agent.as_deref().map_or_else(
                || "a live agent's tree holds it".to_string(),
                |a| format!("ask {}", crate::spawn::short(a)),
            )
        } else {
            orphan_kill(procs, top, &pids)
        };
        let mut text = format!("{cmd} (pid {top}{age}) is an orphan: {why} — {kill}");
        if why.contains("lock owner dead") && !devices.is_empty() {
            let d = devices.join(" ");
            text += &format!(
                "; simulators booted on this host, which may keep its holder alive: {d} — \
                 if they are this run's, release: xcrun simctl shutdown <udids>"
            );
        }
        // Dated from the process's own start, not the record's: a proof that drops for one
        // scan and comes back gets a new record `since`, yet it is the same notice (#307).
        // Only a new proof (`why`) for the same process is news again.
        let since = episode(procs, top, o.since);
        let about = format!(" is an orphan: {why} —");
        tell(
            host,
            &view.events,
            s,
            c.agent.as_deref(),
            "ORPHAN",
            &key,
            since,
            now,
            text,
            Some(&about),
        )
        .await;
    }
    for (c, on, since) in overdue(&v, now) {
        let key = format!("{me}:{}", c.pid);
        let (cmd, _) = up(c.pid);
        let behind = holders
            .iter()
            .find(|(_, r)| *r == on)
            .map(|(h, _)| format!(" behind pid {h}"))
            .unwrap_or_default();
        let text = format!(
            "{cmd} (pid {}) has waited {} for the {on} lock{behind}; nothing waits over {}m",
            c.pid,
            crate::ui::ago(now, since),
            WAIT_MAX.num_minutes()
        );
        tell(
            host,
            &view.events,
            s,
            c.agent.as_deref(),
            "WAITING",
            &key,
            since,
            now,
            text,
            None,
        )
        .await;
    }
    tell_orphans(host, now).await;
    Ok(())
}

/// A hung process's report and its tell.
struct HungNotice {
    /// The `process.hung` record: dated from when it was first seen, kept while it stands.
    record: ProcessHung,
    /// Whether the log already holds a report of this process.
    known: bool,
    /// The tell's episode: the process's own start (#456), so a report that clears and comes
    /// back is the same hang, told once.
    since: DateTime<Utc>,
    text: String,
}

/// The `HUNG` report and tell for `top` (hung, with the killable `pids`) at `now`; `cmd_age` is
/// its command and uptime as the tell shows them.
#[allow(clippy::too_many_arguments)]
fn hung_notice(
    s: &State,
    procs: &Procs,
    me: &str,
    top: u32,
    pids: &[u32],
    agent: Option<String>,
    evidence: String,
    (cmd, age): (String, String),
    now: DateTime<Utc>,
) -> HungNotice {
    let p = &procs.0[&top];
    let known = s
        .hung
        .get(&format!("{me}:{top}"))
        .filter(|k| k.started == p.started);
    let first_seen = known.and_then(|k| k.since).unwrap_or(now);
    let list: Vec<String> = pids.iter().map(u32::to_string).collect();
    let text = format!(
        "{cmd} (pid {top}{age}) is hung: {evidence} — kill: agent-fleet kill {}",
        list.join(" ")
    );
    HungNotice {
        record: ProcessHung {
            host: me.to_string(),
            pid: top,
            pids: pids.to_vec(),
            agent,
            command: Some(p.args.clone().unwrap_or_else(|| p.name.clone())),
            started: p.started,
            evidence: Some(evidence),
            since: Some(first_seen),
            checked: Some(now),
            notice: None,
        },
        known: known.is_some(),
        since: episode(procs, top, first_seen),
        text,
    }
}

/// When a process notice's episode began: the process's own start, so one process is told once
/// however often its report clears and comes back (#307, #456); `fallback` when it is unknown.
fn episode(procs: &Procs, pid: u32, fallback: DateTime<Utc>) -> DateTime<Utc> {
    procs
        .0
        .get(&pid)
        .and_then(|p| p.started)
        .unwrap_or(fallback)
}

/// Publishes `orphan_tells` for this host from the replica's view (#455).
pub(crate) async fn tell_orphans(host: &Host, now: DateTime<Utc>) {
    let Ok(view) = host.view() else { return };
    for m in orphan_tells(&view.state, &view.events, &host.cfg.host, now) {
        host.publish(host.presence(Known::MsgSent(m))).await;
    }
}

/// #455: one `ORPHAN` tell to the coordinator per worktree `doctor::orphan_asks` names on
/// `host`, with the `agent-fleet ask` that puts it to the operator; nothing is pushed. The same
/// orphan stretch (`Worktree::agentless_since`) is told once.
pub fn orphan_tells(s: &State, events: &[Event], host: &str, now: DateTime<Utc>) -> Vec<MsgSent> {
    let mut out = Vec::new();
    for (key, w) in crate::doctor::orphan_asks(s, host, now) {
        let st = &w.state;
        let branch = st.branch.as_deref().unwrap_or("(detached)");
        // Never an `ask` subcommand: `orphan-` and the key's words. Trees whose keys differ only
        // in punctuation share the task; each ask still names its own `--context`.
        let task = format!(
            "orphan-{}",
            key.split(|c: char| !c.is_ascii_alphanumeric())
                .filter(|w| !w.is_empty())
                .collect::<Vec<_>>()
                .join("-")
        );
        let question = format!(
            "Worktree {key} (branch {branch}) has {} commits on no remote and no agent for {}. What do we do with them?",
            st.unpushed,
            crate::ui::ago(now, w.agentless_since())
        );
        let q = crate::rotate::sh_quote;
        let text = format!(
            "{key}: {} unpushed commits on {branch}, no agent for {}; nothing is pushed. Ask: agent-fleet ask {} {} --option push --option 'remove the worktree' --option keep --context {}",
            st.unpushed,
            crate::ui::ago(now, w.agentless_since()),
            q(&task),
            q(&question),
            q(key)
        );
        for to in untold(
            events,
            vec![crate::event::COORDINATOR.into()],
            "ORPHAN",
            key,
            w.agentless_since(),
            None,
        ) {
            out.push(MsgSent {
                to,
                kind: "ORPHAN".into(),
                reference: key.clone(),
                text: text.clone(),
                closes: Vec::new(),
                group: None,
            });
        }
    }
    out
}

/// A `msg.sent` of `kind` about `key` to each recipient not yet told since `since`.
#[allow(clippy::too_many_arguments)]
async fn tell(
    host: &Arc<Host>,
    events: &[Event],
    s: &State,
    agent: Option<&str>,
    kind: &str,
    key: &str,
    since: DateTime<Utc>,
    now: DateTime<Utc>,
    text: String,
    about: Option<&str>,
) {
    for to in untold(
        events,
        notice_recipients(s, events, agent, kind, key, since, now, about),
        kind,
        key,
        since,
        about,
    ) {
        host.publish(host.presence(Known::MsgSent(MsgSent {
            to,
            kind: kind.into(),
            reference: key.into(),
            text: text.clone(),
            closes: Vec::new(),
            group: None,
        })))
        .await;
    }
}

/// `lsof -F pftn` output → pid → the regular files among its listed fds.
pub fn parse_lsof_files(s: &str) -> HashMap<u32, Vec<String>> {
    let (mut out, mut pid, mut reg): (HashMap<u32, Vec<String>>, Option<u32>, bool) =
        (HashMap::new(), None, false);
    for l in s.lines() {
        match l.split_at_checked(1).unwrap_or(("", "")) {
            ("p", v) => pid = v.parse().ok(),
            ("f", _) => reg = false,
            ("t", v) => reg = v == "REG",
            ("n", v) if reg => {
                if let Some(p) = pid {
                    out.entry(p).or_default().push(v.to_string());
                }
            }
            _ => {}
        }
    }
    out
}

/// Pids with a listening TCP socket, pids with an established TCP connection.
type Tcp = (HashSet<u32>, HashSet<u32>);

/// `lsof -F pT` output → its `Tcp`. A pid listed without a state (`TST=`) counts as listening,
/// as all listed pids did before the state was read.
pub fn parse_lsof_tcp(s: &str) -> Tcp {
    let (mut states, mut pid): (HashMap<u32, Vec<&str>>, Option<u32>) = (HashMap::new(), None);
    for l in s.lines() {
        if let Some(p) = l.strip_prefix('p') {
            pid = p.parse().ok();
            if let Some(p) = pid {
                states.entry(p).or_default();
            }
        } else if let (Some(st), Some(p)) = (l.strip_prefix("TST="), pid) {
            states.entry(p).or_default().push(st);
        }
    }
    let with = |f: fn(&Vec<&str>) -> bool| {
        states
            .iter()
            .filter(|(_, s)| f(s))
            .map(|(p, _)| *p)
            .collect()
    };
    (
        with(|s| s.is_empty() || s.contains(&"LISTEN")),
        with(|s| s.contains(&"ESTABLISHED")),
    )
}

fn same(a: &Proc, b: &Proc) -> bool {
    a.started == b.started && a.name == b.name
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Level;

    /// #455: an orphan with unpushed commits gets one ORPHAN tell to the coordinator, carrying
    /// the ask; the next sweep sends none.
    #[test]
    fn an_orphan_with_unpushed_commits_is_told_to_the_coordinator_once() {
        use crate::event::{Actor, ActorKind, Envelope, WorktreeState};
        let now = Utc::now();
        let since = now - Duration::hours(25);
        let mut s = State::default();
        s.worktrees.insert(
            "h:/w/gone".into(),
            crate::state::Worktree {
                state: WorktreeState {
                    host: "h".into(),
                    path: "/w/gone".into(),
                    repo: "/r/main".into(),
                    branch: Some("b".into()),
                    head: "abc".into(),
                    unpushed: 3,
                    dirty: 0,
                    dirty_submodules: 0,
                    files: Vec::new(),
                    last_commit: since,
                    in_main: false,
                    herdr: true,
                },
                since,
                orphaned: None,
            },
        );
        let told = orphan_tells(&s, &[], "h", now);
        assert_eq!(told.len(), 1);
        let m = &told[0];
        assert_eq!((m.to.as_str(), m.kind.as_str()), ("coordinator", "ORPHAN"));
        assert_eq!(m.reference, "h:/w/gone");
        assert!(
            m.text.contains("agent-fleet ask orphan-h-w-gone 'Worktree"),
            "{}",
            m.text
        );
        // A quote in the branch and a space in the path stay inside their shell words.
        let mut odd = s.clone();
        let mut w = odd.worktrees.remove("h:/w/gone").unwrap();
        w.state.branch = Some("fix-don't".into());
        w.state.path = "/w/a b".into();
        odd.worktrees.insert("h:/w/a b".into(), w);
        let text = &orphan_tells(&odd, &[], "h", now)[0].text;
        assert!(text.contains(r"(branch fix-don'\''t)"), "{text}");
        assert!(text.contains("--context 'h:/w/a b'"), "{text}");
        assert!(m.text.contains("nothing is pushed"), "{}", m.text);
        let sent = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::MsgSent(m.clone()),
        )
        .into_event();
        assert!(orphan_tells(&s, &[sent], "h", now).is_empty(), "told once");
    }

    const AGENT: u32 = 10;
    const SHELL: u32 = 20;

    fn t0() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-16T07:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    /// pid, ppid, name, args, cpu ms, minutes old at t0.
    fn table(list: &[(u32, u32, &str, &str, u64, i64)]) -> Procs {
        Procs(
            list.iter()
                .map(|&(pid, ppid, name, args, cpu_ms, age)| {
                    (
                        pid,
                        Proc {
                            ppid,
                            cpu_ms,
                            rss_kb: 1,
                            name: name.into(),
                            cwd: None,
                            deleted: false,
                            args: Some(args.into()),
                            started: Some(t0() - Duration::minutes(age)),
                            pgid: None,
                            sid: None,
                            zombie: false,
                            service: None,
                        },
                    )
                })
                .collect(),
        )
    }

    #[test]
    fn an_orphan_notice_requires_the_same_live_process_attempt() {
        let procs = table(&[(42, 1, "server", "server", 0, 5)]);
        let started = procs.0[&42].started.unwrap();
        let proof = |started| crate::state::Orphan {
            host: "h".into(),
            pid: 42,
            cwd: Some("/w".into()),
            why: "worktree gone".into(),
            since: started,
            started,
        };
        assert!(scan_proof_attempt_live(&procs, &proof(started)));
        assert!(
            !scan_proof_attempt_live(&procs, &proof(started + Duration::seconds(1))),
            "a reused pid is not the proved attempt"
        );
        let mut gone = table(&[(42, 1, "server", "server", 0, 5)]);
        gone.0.remove(&42);
        assert!(
            !scan_proof_attempt_live(&gone, &proof(started)),
            "a missing process emits no notice"
        );
        let mut zombie = table(&[(42, 1, "server", "server", 0, 5)]);
        zombie.0.get_mut(&42).unwrap().zombie = true;
        assert!(
            !scan_proof_attempt_live(&zombie, &proof(started)),
            "a zombie emits no notice"
        );
    }

    /// The pane shell (1) → the agent (10) → its tool shell (20) → `rest`.
    fn tree(rest: &[(u32, u32, &str, &str, u64, i64)]) -> Procs {
        let mut v = vec![
            (1, 0, "zsh", "-zsh", 0, 60),
            (AGENT, 1, "claude", "claude", 0, 60),
            (15, AGENT, "node", "node context7-mcp", 0, 60),
            (
                SHELL,
                AGENT,
                "zsh",
                "/bin/zsh -c eval 'scripts/e2e.sh'",
                0,
                30,
            ),
        ];
        v.extend_from_slice(rest);
        table(&v)
    }

    fn seen() -> Seen {
        Seen {
            agents: vec![("agent:h/s/o-1".into(), AGENT)],
            output_at: Some(HashMap::new()),
            ..Seen::default()
        }
    }

    fn at(min: i64) -> DateTime<Utc> {
        t0() + Duration::minutes(min)
    }

    fn verdict(v: &[Classified], pid: u32) -> Option<&Verdict> {
        v.iter().find(|c| c.pid == pid).map(|c| &c.verdict)
    }

    /// e2e.sh (30) holds the lock; its only child is `simctl bootstatus` (31).
    fn wedged(cpu: u64) -> Procs {
        tree(&[
            (30, SHELL, "bash", "bash scripts/e2e.sh", cpu, 20),
            (31, 30, "simctl", "xcrun simctl bootstatus ABC -b", 0, 20),
        ])
    }

    #[test]
    fn a_lone_bootstatus_under_a_lock_holder_is_hung_after_two_ticks() {
        let mut w = Watch::default();
        assert!(
            w.step(wedged(0), at(0), &seen()).is_empty(),
            "first tick only remembers"
        );
        let v = w.step(wedged(0), at(2), &seen());
        assert_eq!(
            verdict(&v, 30),
            Some(&Verdict::Idle),
            "one idle tick is not hung"
        );
        let v = w.step(wedged(0), at(4), &seen());
        let Some(Verdict::Hung(e)) = verdict(&v, 30) else {
            panic!("{v:#?}")
        };
        assert_eq!(e.cpu_pct, 0);
        assert_eq!(e.deepest.as_deref(), Some("xcrun simctl bootstatus ABC -b"));
        assert!(matches!(verdict(&v, 31), Some(Verdict::Hung(_))));
        assert_eq!(v[0].agent.as_deref(), Some("agent:h/s/o-1"));
    }

    #[test]
    fn a_detached_jobs_tree_is_classified_as_its_owners() {
        // `run --detach` (#449): the job's tree is its agent's however it reparented —
        // the watch walks it like a pane's, and a hung member names the owner.
        let mut w = Watch::default();
        let job = || {
            table(&[
                (1, 0, "init", "init", 0, 90),
                (40, 1, "bash", "bash gate.sh", 0, 60),
                (41, 40, "bun", "bun run e2e", 0, 20),
            ])
        };
        let seen = Seen {
            detached: vec![("agent:h/s/d-1".into(), 40)],
            output_at: Some(HashMap::new()),
            ..Seen::default()
        };
        assert!(
            w.step(job(), at(0), &seen).is_empty(),
            "first tick remembers"
        );
        w.step(job(), at(2), &seen);
        let v = w.step(job(), at(4), &seen);
        let c = v.iter().find(|c| c.pid == 41).expect("classified");
        assert_eq!(c.agent.as_deref(), Some("agent:h/s/d-1"));
        assert!(matches!(c.verdict, Verdict::Hung(_)), "{v:#?}");
    }

    #[test]
    fn the_detached_walk_takes_only_verified_records_and_fleet_marks() {
        // (#449): `seen.detached` feeds every root to the hung walk — a pane-marked
        // helper daemon must never reach it, a `proc.detached` record only while its
        // leader still reads `AGENT_FLEET_JOB` of that agent.
        let mut s = crate::state::State::default();
        for (id, pane) in [("agent:h/s/d-1", None), ("agent:h/s/r-1", Some("w:1"))] {
            s.agents.insert(
                id.into(),
                crate::state::Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: pane.map(str::to_string),
                    state: crate::event::AgentState::Working,
                    since: at(0),
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        }
        // The tree r-1 ran in: the pane/job mark's signal rule checks the leaked root's
        // cwd against it.
        s.spawns.insert(
            "e1".into(),
            crate::state::Spawn::requested(
                serde_json::from_value(serde_json::json!({
                    "name": "r-1", "agent": "agent:h/s/r-1", "host": "h", "session": "s",
                    "repo": "o/r", "branch": "b", "profile": "p", "brief": "x", "why": "t"
                }))
                .unwrap(),
                "agent:h/s/lead".into(),
                "p".into(),
                at(0),
            )
            .with_answer_for_test(
                Some(crate::event::SpawnResult {
                    agent: "agent:h/s/r-1".into(),
                    ok: true,
                    pane: None,
                    worktree: Some("/repo/wt-1".into()),
                    error: None,
                }),
                Some(at(0)),
            ),
        );
        // 40: recorded, still reads its job mark → walked. 41: recorded, but its leader's
        // env no longer reads the agent's mark → not walked.
        let mut procs = table(&[
            (1, 0, "init", "init", 0, 90),
            (40, 1, "bash", "bash gate.sh", 0, 60),
            (41, 1, "bash", "bash other.sh", 0, 60),
            (50, 1, "gpg-agent", "gpg-agent --daemon", 0, 60),
            (60, 1, "sccache", "sccache", 0, 60),
        ]);
        for (pid, cwd) in [(50u32, "/var/lib/daemon"), (60u32, "/repo/wt-1")] {
            let p = procs.0.get_mut(&pid).unwrap();
            p.cwd = Some(cwd.into());
        }
        for (pid, agent) in [(40u32, "agent:h/s/d-1"), (41u32, "agent:h/s/d-1")] {
            s.detached.insert(
                format!("h:{pid}"),
                crate::state::Detached {
                    host: "h".into(),
                    pid,
                    agent: agent.into(),
                    cmd: None,
                    started: procs.0[&pid].started.unwrap(),
                    since: at(0),
                },
            );
        }
        let marks: HashMap<u32, crate::scan::Marks> = HashMap::from([
            (
                40,
                crate::scan::Marks {
                    agent: Some("agent:h/s/d-1".into()),
                    pane: None,
                },
            ),
            (
                41,
                crate::scan::Marks {
                    agent: Some("agent:h/s/other".into()),
                    pane: None,
                },
            ),
            (
                50,
                crate::scan::Marks {
                    agent: None,
                    pane: Some(("s".into(), "w:1".into())),
                },
            ),
            (
                60,
                crate::scan::Marks {
                    agent: Some("agent:h/s/r-1".into()),
                    pane: None,
                },
            ),
        ]);
        let env = |pid: u32| marks.get(&pid).cloned();
        let got = detached_seen(&s, "h", &procs, &env);
        assert_eq!(
            got,
            vec![
                ("agent:h/s/d-1".to_string(), 40),
                ("agent:h/s/r-1".to_string(), 60)
            ],
            "verified record + job-marked root in the agent's tree; never the env-stale \
             record or the pane-marked daemon out of the agent's trees"
        );
    }

    #[test]
    fn a_zombie_is_never_classified_nor_counted_as_a_child() {
        // STAT Z: already exited, only its parent can reap it; nothing to kill or wait on.
        let mut w = Watch::default();
        let run = || {
            let mut t = tree(&[
                (30, SHELL, "bun", "bun test", 0, 20),
                (31, 30, "bun", "", 0, 20),
            ]);
            t.0.get_mut(&31).unwrap().zombie = true;
            t
        };
        w.step(run(), at(0), &seen());
        w.step(run(), at(2), &seen());
        let v = w.step(run(), at(4), &seen());
        assert!(v.iter().all(|c| c.pid != 31), "{v:#?}");
        assert!(matches!(verdict(&v, 30), Some(Verdict::Hung(_))), "{v:#?}");
        let hung = v.iter().find(|c| c.pid == 30).unwrap();
        let Verdict::Hung(e) = &hung.verdict else {
            panic!()
        };
        assert_eq!(e.deepest, None, "a zombie is no evidence");
    }

    #[test]
    fn a_pipe_reader_beside_a_slot_waiters_poll_loop_is_not_hung() {
        // `sh test-slot.sh … | tail -6`, one process group: the writer waits for a slot by
        // polling through short `sleep` children, so each tick proves it live by a fresh child.
        let pipe = |sleep_started: DateTime<Utc>| {
            let mut t = tree(&[
                (
                    30,
                    SHELL,
                    "sh",
                    "sh scripts/test-slot.sh bun run test:pg:run",
                    0,
                    20,
                ),
                (31, 30, "sleep", "sleep 1", 0, 20),
                (32, SHELL, "tail", "tail -6", 0, 20),
            ]);
            for pid in [30, 31, 32] {
                t.0.get_mut(&pid).unwrap().pgid = Some(30);
            }
            t.0.get_mut(&31).unwrap().started = Some(sleep_started);
            t
        };
        let mut w = Watch::default();
        w.step(pipe(at(0)), at(0), &seen());
        w.step(pipe(at(2)), at(2), &seen());
        let v = w.step(pipe(at(4)), at(4), &seen());
        assert_eq!(verdict(&v, 30), Some(&Verdict::Working), "{v:#?}");
        assert!(!matches!(verdict(&v, 32), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_reader_beside_a_live_writer_is_not_hung_whatever_the_writer_is_doing() {
        // `bun run check | tail -6`: same parent, one group. The writer is alive but not
        // classified hung (too young to judge, or waiting in a queue): judge the writer.
        let pipe = |writer_age: i64| {
            let mut t = tree(&[
                (50, SHELL, "bun", "bun run check", 0, writer_age),
                (51, SHELL, "tail", "tail -6", 0, 20),
            ]);
            t.0.get_mut(&50).unwrap().pgid = Some(50);
            t.0.get_mut(&51).unwrap().pgid = Some(50);
            t
        };
        let run = |writer_age: i64, waiting: bool| {
            let mut s = seen();
            if waiting {
                s.waiting.insert(50, ("sim lock".into(), at(0)));
            }
            let mut w = Watch::default();
            w.step(pipe(writer_age), at(0), &s);
            w.step(pipe(writer_age), at(2), &s);
            w.step(pipe(writer_age), at(4), &s)
        };
        for v in [run(-3, false), run(20, true)] {
            assert!(!matches!(verdict(&v, 51), Some(Verdict::Hung(_))), "{v:#?}");
        }
        // Both stuck: the pipeline is one hang, reader included.
        let v = run(20, false);
        assert!(matches!(verdict(&v, 51), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_nested_pipeline_reader_beside_a_live_writer_is_not_hung() {
        // `sh script.sh` runs `[sh → busy child] | tee | grep`: the pipeline is one level
        // below the tool shell, but its reader is still beside a live writer.
        let pipe = |cpu| {
            let mut t = tree(&[
                (30, SHELL, "sh", "sh script.sh", 0, 20),
                (31, 30, "sh", "sh script.sh", 0, 20),
                (
                    32,
                    31,
                    "xcodebuild",
                    "xcodebuild test-without-building",
                    cpu,
                    20,
                ),
                (33, 30, "tee", "tee x.log", 0, 20),
                (34, 30, "grep", "grep --line-buffered ERROR", 0, 20),
            ]);
            for pid in [31, 33, 34] {
                t.0.get_mut(&pid).unwrap().pgid = Some(31);
            }
            t
        };
        let mut w = Watch::default();
        w.step(pipe(0), at(0), &seen());
        w.step(pipe(60_000), at(2), &seen());
        let v = w.step(pipe(120_000), at(4), &seen());
        assert!(!matches!(verdict(&v, 33), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_nested_pipeline_reader_beside_a_wedged_writer_is_hung() {
        // The exemption is liveness, not the nesting itself: a wedged writer is one hang
        // with its readers.
        let pipe = || {
            let mut t = tree(&[
                (30, SHELL, "sh", "sh script.sh", 0, 20),
                (31, 30, "sh", "sh script.sh", 0, 20),
                (
                    32,
                    31,
                    "xcodebuild",
                    "xcodebuild test-without-building",
                    0,
                    20,
                ),
                (33, 30, "tee", "tee x.log", 0, 20),
                (34, 30, "grep", "grep --line-buffered ERROR", 0, 20),
            ]);
            for pid in [31, 33, 34] {
                t.0.get_mut(&pid).unwrap().pgid = Some(31);
            }
            t
        };
        let mut w = Watch::default();
        w.step(pipe(), at(0), &seen());
        w.step(pipe(), at(2), &seen());
        let v = w.step(pipe(), at(4), &seen());
        assert!(matches!(verdict(&v, 33), Some(Verdict::Hung(_))), "{v:#?}");
    }

    const SIM_DEVICE: &str = "01234567-89AB-CDEF-0123-456789ABCDEF";
    #[test]
    fn booted_devices_reads_runtime_names_and_clone_parentheses() {
        let list = format!(
            "== Devices ==
-- iOS 18.2 --
    iPhone 16 ({SIM_DEVICE}) (Booted)
    iPhone 16 (Clone 1 of iPhone 16) ({CLONE_SIM_DEVICE}) (Booted)
"
        );
        let devices = booted_devices(&list);
        assert_eq!(
            devices,
            vec![
                SimDevice {
                    id: SIM_DEVICE.to_ascii_lowercase(),
                    name: "iPhone 16".into(),
                    os: Some("18.2".into()),
                },
                SimDevice {
                    id: CLONE_SIM_DEVICE.to_ascii_lowercase(),
                    name: "iPhone 16 (Clone 1 of iPhone 16)".into(),
                    os: Some("18.2".into()),
                },
            ]
        );
    }

    #[test]
    fn destination_ids_survive_ps_unquoting_their_spaces() {
        let id = SIM_DEVICE.to_ascii_lowercase();
        for args in [
            format!("xcodebuild -destination platform=iOS Simulator,id={SIM_DEVICE} test"),
            format!("xcodebuild -destination=platform=iOS Simulator,id={SIM_DEVICE} test"),
            format!("xcodebuild -destination id={SIM_DEVICE} test"),
        ] {
            assert_eq!(destination_ids(&args), [id.clone()].into(), "{args}");
        }
    }

    #[test]
    fn a_destination_id_value_with_two_udids_is_ambiguous() {
        let args = format!(
            "xcodebuild -destination platform=iOS Simulator,id={SIM_DEVICE}x{OTHER_SIM_DEVICE} test"
        );
        assert_eq!(destination_ids(&args), HashSet::new(), "{args}");
    }

    #[test]
    fn only_known_xcodebuild_actions_are_stripped_from_a_destination_name() {
        assert_eq!(destination_name("iPhone 16 test"), "iPhone 16");
        assert_eq!(
            destination_name("iPhone 16 test-without-building"),
            "iPhone 16"
        );
        assert_eq!(destination_name("iPhone 16 Pro Max"), "iPhone 16 Pro Max");
    }

    const OTHER_SIM_DEVICE: &str = "fedcba98-7654-3210-fedc-ba9876543210";
    const CLONE_SIM_DEVICE: &str = "abcdef01-2345-6789-abcd-ef0123456789";

    /// Insert a simulator-hosted process in a test table; ages are minutes before t0.
    fn add_sim_process(
        t: &mut Procs,
        pid: u32,
        ppid: u32,
        name: &str,
        args: String,
        cpu_ms: u64,
        age: i64,
    ) {
        let mut p = t.0[&35].clone();
        p.ppid = ppid;
        p.name = name.into();
        p.args = Some(args);
        p.cpu_ms = cpu_ms;
        p.started = Some(t0() - Duration::minutes(age));
        p.pgid = Some(pid);
        t.0.insert(pid, p);
    }

    /// The posted XCTest shape: a pipeline whose real worker is hosted by the simulator,
    /// outside the agent's tree. `sim_cpu` is the hosted runner's absolute CPU time.
    fn xctest_tree(sim_cpu: u64, sim_age: i64, runner: bool) -> Procs {
        let launchd_args =
            format!("launchd_sim /Devices/{SIM_DEVICE}/data/var/run/launchd_bootstrap.plist");
        let xcodebuild_args = format!(
            "xcodebuild test-without-building -xctestrun ExampleUITests_iphonesimulator18.2-arm64.xctestrun -destination platform=iOS Simulator,id={SIM_DEVICE}"
        );
        let mut t = tree(&[
            (30, SHELL, "bun", "bun run a11y", 0, 20),
            (31, 30, "sh", "sh scripts/a11y.sh", 0, 20),
            (32, 31, "sh", "sh scripts/a11y.sh", 0, 20),
            (33, 31, "tee", "tee last-run.log", 0, 20),
            (34, 32, "xcodebuild", &xcodebuild_args, 0, 20),
            (35, 34, "DTServiceHub", "DTServiceHub", 0, 19),
            (90, 1, "launchd_sim", &launchd_args, 0, 30),
        ]);
        for pid in [30, 31, 32, 33, 34] {
            t.0.get_mut(&pid).unwrap().pgid = Some(32);
        }
        for (pid, group) in [(35, 35), (90, 90)] {
            t.0.get_mut(&pid).unwrap().pgid = Some(group);
        }
        if runner {
            add_sim_process(
                &mut t,
                91,
                90,
                "ExampleUITests-Runner",
                format!(
                    "/Devices/{SIM_DEVICE}/data/Containers/Bundle/Application/1/ExampleUITests-Runner.app/ExampleUITests-Runner"
                ),
                sim_cpu,
                sim_age,
            );
        }
        t
    }

    #[test]
    fn an_xctest_pipeline_waits_on_simulator_progress_outside_its_tree() {
        // Every in-tree process is quiet: the test's runner is a child of the simulator's
        // own launchd, and even its small CPU movement proves the run is progressing.
        let mut w = Watch::default();
        w.step(xctest_tree(0, 18, true), at(0), &seen());
        w.step(xctest_tree(1_500, 18, true), at(2), &seen());
        let v = w.step(xctest_tree(3_000, 18, true), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");
        assert_eq!(verdict(&v, 35), Some(&Verdict::Idle), "{v:#?}");
        assert!(
            v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
            "{v:#?}"
        );
    }

    #[test]
    fn a_wedged_xctest_run_is_hung_when_its_simulator_work_is_idle_or_gone() {
        for runner in [true, false] {
            let mut w = Watch::default();
            w.step(xctest_tree(0, 18, runner), at(0), &seen());
            w.step(xctest_tree(0, 18, runner), at(2), &seen());
            let v = w.step(xctest_tree(0, 18, runner), at(4), &seen());
            assert!(
                matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
                "xcodebuild, runner {runner}: {v:#?}"
            );
            assert!(
                matches!(verdict(&v, 33), Some(Verdict::Hung(_))),
                "tee, runner {runner}: {v:#?}"
            );
            assert_eq!(
                verdict(&v, 35),
                Some(&Verdict::Idle),
                "DTServiceHub, runner {runner}: {v:#?}"
            );
        }
    }

    #[test]
    fn another_simulators_runner_does_not_credit_this_xcodebuild() {
        // Two agents can test beside each other. The other device's runner is busy, but it is
        // not work this destination's `xcodebuild` waits on.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, true);
            add_sim_process(
                &mut t,
                95,
                1,
                "launchd_sim",
                format!(
                    "launchd_sim /Devices/{OTHER_SIM_DEVICE}/data/var/run/launchd_bootstrap.plist"
                ),
                0,
                30,
            );
            add_sim_process(
                &mut t,
                96,
                95,
                "OtherUITests-Runner",
                format!(
                    "/Devices/{OTHER_SIM_DEVICE}/data/Containers/Bundle/Application/1/OtherUITests-Runner.app/OtherUITests-Runner"
                ),
                cpu,
                18,
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn simulator_progress_never_counts_a_process_outside_the_simulator() {
        // A busy host process that happens to start after `xcodebuild` is not its test worker.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, true);
            add_sim_process(
                &mut t,
                97,
                1,
                "HostUITests-Runner",
                format!(
                    "/Devices/{SIM_DEVICE}/data/Containers/Bundle/Application/1/HostUITests-Runner.app/HostUITests-Runner"
                ),
                cpu,
                18,
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn xcodebuild_build_gets_no_test_credit_beside_simulator_activity() {
        // Only a test action waits on the simulator-hosted test runner.
        let t = |cpu| {
            let mut t = xctest_tree(cpu, 18, true);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(
                x.args
                    .as_deref()
                    .unwrap()
                    .replace("test-without-building", "build"),
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn booted_simulator_daemons_are_not_test_progress() {
        // SpringBoard and its fellow daemons can tick forever on a booted device while the
        // runner and the app under test are both stuck.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, true);
            add_sim_process(&mut t, 98, 90, "SpringBoard", "SpringBoard".into(), cpu, 19);
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn simulator_progress_below_the_cpu_bound_is_not_progress() {
        // The runner is present and moving a little, but not enough over the interval to prove
        // the test is still working rather than blocked.
        let mut w = Watch::default();
        w.step(xctest_tree(0, 18, true), at(0), &seen());
        w.step(xctest_tree(500, 18, true), at(2), &seen());
        let v = w.step(xctest_tree(1_000, 18, true), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_fresh_simulator_worker_proves_launch_once_then_needs_cpu() {
        // A zero-CPU runner appearing this tick is launch progress. If it then stays idle, the
        // credit lapses and the normal two-idle-tick hung rule returns.
        let no_runner = || xctest_tree(0, 18, false);
        let fresh_runner = || {
            let mut t = xctest_tree(0, 18, true);
            t.0.get_mut(&91).unwrap().started = Some(at(4));
            t
        };
        let mut w = Watch::default();
        w.step(no_runner(), at(0), &seen());
        w.step(no_runner(), at(2), &seen());
        let v = w.step(fresh_runner(), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");
        w.step(fresh_runner(), at(6), &seen());
        let v = w.step(fresh_runner(), at(8), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn runner_and_app_cpu_are_summed_for_simulator_progress() {
        // Each is under the line alone; together the runner and the app under test cross the
        // same 1% interval bound as any other working process.
        let t = |runner_cpu, app_cpu| {
            let mut t = xctest_tree(runner_cpu, 18, true);
            add_sim_process(
                &mut t,
                92,
                90,
                "Example",
                format!(
                    "/Devices/{SIM_DEVICE}/data/Containers/Bundle/Application/2/Example.app/Example"
                ),
                app_cpu,
                18,
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0, 0), at(0), &seen());
        w.step(t(700, 700), at(2), &seen());
        let v = w.step(t(1_400, 1_400), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");
    }

    #[test]
    fn a_named_destination_resolves_to_exactly_one_booted_simulator() {
        // xcodebuild often names the destination instead of printing its UDID. The booted
        // device list resolves the name and OS; duplicate matching devices are ambiguous.
        let t = |cpu| {
            let mut t = xctest_tree(cpu, 18, true);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(
                "xcodebuild -xctestrun ExampleUITests_iphonesimulator18.2-arm64.xctestrun -destination platform=iOS Simulator,OS=latest,name=iPhone 16 test-without-building"
                    .into(),
            );
            t
        };
        let sim = |id: &str, os: &str| SimDevice {
            id: id.to_ascii_lowercase(),
            name: "iPhone 16".into(),
            os: Some(os.into()),
        };
        let seen_one = || Seen {
            simulators: vec![sim(OTHER_SIM_DEVICE, "17.5"), sim(SIM_DEVICE, "18.2")],
            ..seen()
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen_one());
        w.step(t(1_500), at(2), &seen_one());
        let v = w.step(t(3_000), at(4), &seen_one());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");

        let seen_two = || Seen {
            simulators: vec![sim(SIM_DEVICE, "18.2"), sim(OTHER_SIM_DEVICE, "18.2")],
            ..seen()
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen_two());
        w.step(t(60_000), at(2), &seen_two());
        let v = w.step(t(120_000), at(4), &seen_two());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_named_destination_does_not_resolve_to_a_different_device_name() {
        // Only an exact device-name match resolves. `iPhone 16 Pro` is not the booted
        // `iPhone 16`, however close the names look.
        let t = |cpu| {
            let mut t = xctest_tree(cpu, 18, true);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(
                "xcodebuild -xctestrun ExampleUITests_iphonesimulator18.2-arm64.xctestrun -destination platform=iOS Simulator,OS=latest,name=iPhone 16 Pro test-without-building"
                    .into(),
            );
            t
        };
        let seen_wrong_name = || Seen {
            simulators: vec![SimDevice {
                id: SIM_DEVICE.to_ascii_lowercase(),
                name: "iPhone 16".into(),
                os: Some("18.2".into()),
            }],
            ..seen()
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen_wrong_name());
        w.step(t(60_000), at(2), &seen_wrong_name());
        let v = w.step(t(120_000), at(4), &seen_wrong_name());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    /// Add a parallel-test clone rooted under CoreSimulator's XCTestDevices directory.
    fn add_xctest_clone(t: &mut Procs, root: u32, runner: u32, runner_name: &str, cpu: u64) {
        add_sim_process(
            t,
            root,
            1,
            "launchd_sim",
            format!(
                "launchd_sim /XCTestDevices/{CLONE_SIM_DEVICE}/data/var/run/launchd_bootstrap.plist"
            ),
            0,
            19,
        );
        add_sim_process(
            t,
            runner,
            root,
            runner_name,
            format!(
                "/XCTestDevices/{CLONE_SIM_DEVICE}/data/Containers/Bundle/Application/1/{runner_name}.app/{runner_name}"
            ),
            cpu,
            18,
        );
    }

    #[test]
    fn a_parallel_clone_is_assigned_to_the_one_driver() {
        // Real parallel testing clones the destination inside xcodebuild: there is no simctl
        // child to name the clone. Its XCTestDevices launchd belongs to the one live test
        // driver started before it; overlap means nobody. Runner and xctestrun names are not
        // heuristics, so a test-plan xctestrun and a renamed runner make no difference.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, false);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(x.args.as_deref().unwrap().replace(
                "ExampleUITests_iphonesimulator18.2-arm64.xctestrun",
                "ExampleScheme_ExamplePlan_iphonesimulator18.2-arm64.xctestrun",
            ));
            add_xctest_clone(&mut t, 93, 94, "RenamedTarget-Runner", cpu);
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(1_500), at(2), &seen());
        let v = w.step(t(3_000), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");

        let old_clone = |cpu| {
            let mut t = t(cpu);
            t.0.get_mut(&93).unwrap().started = Some(t0() - Duration::minutes(21));
            t
        };
        let mut w = Watch::default();
        w.step(old_clone(0), at(0), &seen());
        w.step(old_clone(60_000), at(2), &seen());
        let v = w.step(old_clone(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "a clone launchd that predates this driver proves nothing: {v:#?}"
        );

        let regular_layout = |cpu| {
            let mut t = t(cpu);
            let root = t.0.get_mut(&93).unwrap();
            root.args = Some(
                root.args
                    .as_deref()
                    .unwrap()
                    .replace("/XCTestDevices/", "/Devices/"),
            );
            t
        };
        let mut w = Watch::default();
        w.step(regular_layout(0), at(0), &seen());
        w.step(regular_layout(60_000), at(2), &seen());
        let v = w.step(regular_layout(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "a regular Devices launchd is not clone proof: {v:#?}"
        );

        let runner_predates_driver = |cpu| {
            let mut t = t(cpu);
            t.0.get_mut(&94).unwrap().started = Some(t0() - Duration::minutes(21));
            t
        };
        let mut w = Watch::default();
        w.step(runner_predates_driver(0), at(0), &seen());
        w.step(runner_predates_driver(60_000), at(2), &seen());
        let v = w.step(runner_predates_driver(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "work that predates this driver must not count for it: {v:#?}"
        );

        let same_instant = |cpu| {
            let mut t = t(cpu);
            t.0.get_mut(&34).unwrap().started = Some(t0() - Duration::minutes(19));
            t
        };
        let mut w = Watch::default();
        w.step(same_instant(0), at(0), &seen());
        w.step(same_instant(60_000), at(2), &seen());
        let v = w.step(same_instant(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "a driver that did not start before the clone launchd is not its owner: {v:#?}"
        );
    }

    /// Add another live `xcodebuild test` process outside the classified agent's tree.
    fn add_live_xcodebuild(t: &mut Procs, pid: u32, age: i64) {
        let mut p = t.0[&34].clone();
        p.ppid = 1;
        p.cpu_ms = 0;
        p.started = Some(t0() - Duration::minutes(age));
        p.pgid = Some(pid);
        t.0.insert(pid, p);
    }

    /// Add a second agent whose tool shell runs one `xcodebuild test` at pid 134.
    fn add_second_agent_xcodebuild(t: &mut Procs, age: i64) {
        let mut agent = t.0[&AGENT].clone();
        agent.ppid = 1;
        t.0.insert(110, agent);
        let mut shell = t.0[&SHELL].clone();
        shell.ppid = 110;
        t.0.insert(120, shell);
        add_live_xcodebuild(t, 134, age);
        t.0.get_mut(&134).unwrap().ppid = 120;
    }

    fn two_agent_seen() -> Seen {
        Seen {
            agents: vec![
                ("agent:h/s/o-1".into(), AGENT),
                ("agent:h/s/o-2".into(), 110),
            ],
            ..seen()
        }
    }

    #[test]
    fn overlapping_test_runs_give_a_clone_to_nobody() {
        // The overlap repro: A tests with parallel clones at age 20, B tests another device
        // at age 15, and A's clone boots at age 10. Two live test drivers started before the
        // clone, so it belongs to nobody and neither run receives clone credit.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, false);
            add_second_agent_xcodebuild(&mut t, 15);
            let b = t.0.get_mut(&134).unwrap();
            b.args = Some(
                b.args
                    .as_deref()
                    .unwrap()
                    .replace(SIM_DEVICE, OTHER_SIM_DEVICE),
            );
            add_xctest_clone(&mut t, 93, 94, "ExampleUITests-Runner", cpu);
            t.0.get_mut(&93).unwrap().started = Some(t0() - Duration::minutes(10));
            t.0.get_mut(&94).unwrap().started = Some(t0() - Duration::minutes(9));
            t
        };
        let sample = t(0);
        let launchd_started = sample.0[&93].started.unwrap();
        assert_eq!(clone_driver(&sample, launchd_started), None);
        let seen_two = || two_agent_seen();
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen_two());
        w.step(t(60_000), at(2), &seen_two());
        let v = w.step(t(120_000), at(4), &seen_two());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
        assert!(matches!(verdict(&v, 134), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn dead_or_non_test_drivers_are_not_clone_owner_candidates() {
        // Only a live test action competes for a clone. A zombie or a plain build that
        // started before the clone does not block the one live test driver.
        let mut t = xctest_tree(0, 18, false);
        add_live_xcodebuild(&mut t, 144, 15);
        t.0.get_mut(&144).unwrap().zombie = true;
        add_live_xcodebuild(&mut t, 154, 15);
        let build = t.0.get_mut(&154).unwrap();
        build.args = Some(
            build
                .args
                .as_deref()
                .unwrap()
                .replace("test-without-building", "build"),
        );
        add_xctest_clone(&mut t, 93, 94, "ExampleUITests-Runner", 0);
        t.0.get_mut(&93).unwrap().started = Some(t0() - Duration::minutes(10));
        let launchd_started = t.0[&93].started.unwrap();
        assert_eq!(clone_driver(&t, launchd_started), Some(34));
    }

    #[test]
    fn equally_recent_drivers_make_clone_attribution_ambiguous() {
        // Same start time, same test action: there is not exactly one driver, so the clone
        // belongs to nobody. Both drivers are classified, making the tie deterministic rather
        // than dependent on process-table iteration order.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, false);
            add_second_agent_xcodebuild(&mut t, 20);
            add_xctest_clone(&mut t, 93, 94, "ExampleUITests-Runner", cpu);
            t
        };
        let seen_two = || two_agent_seen();
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen_two());
        w.step(t(60_000), at(2), &seen_two());
        let v = w.step(t(120_000), at(4), &seen_two());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
        assert!(matches!(verdict(&v, 134), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn an_app_in_a_clone_container_counts_as_test_work() {
        // The clone layout uses XCTestDevices rather than Devices; the UDID path segment is
        // what scopes the app container.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, false);
            add_xctest_clone(&mut t, 93, 94, "ExampleUITests-Runner", 0);
            add_sim_process(
                &mut t,
                95,
                93,
                "Example",
                format!(
                    "/XCTestDevices/{CLONE_SIM_DEVICE}/data/Containers/Bundle/Application/2/Example.app/Example"
                ),
                cpu,
                18,
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(1_500), at(2), &seen());
        let v = w.step(t(3_000), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");
    }

    #[test]
    fn webkit_xpc_started_after_the_app_counts_as_test_work() {
        // WebView-heavy tests do much of their work in WebKit's XPC processes. Those are not
        // containerized like the app, but on the same device they start after the app; booted
        // daemons such as SpringBoard started before it.
        let t = |cpu| {
            let mut t = xctest_tree(0, 18, true);
            add_sim_process(
                &mut t,
                92,
                90,
                "Example",
                format!(
                    "/Devices/{SIM_DEVICE}/data/Containers/Bundle/Application/2/Example.app/Example"
                ),
                0,
                18,
            );
            add_sim_process(
                &mut t,
                97,
                90,
                "com.apple.WebKit.WebContent",
                "/usr/libexec/com.apple.WebKit.WebContent".into(),
                cpu,
                17,
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(1_500), at(2), &seen());
        let v = w.step(t(3_000), at(4), &seen());
        assert_eq!(verdict(&v, 34), Some(&Verdict::Working), "{v:#?}");

        let daemons_first = |cpu| {
            let mut t = t(0);
            add_sim_process(&mut t, 98, 90, "SpringBoard", "SpringBoard".into(), cpu, 19);
            t
        };
        let mut w = Watch::default();
        w.step(daemons_first(0), at(0), &seen());
        w.step(daemons_first(60_000), at(2), &seen());
        let v = w.step(daemons_first(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "a daemon started before the app is not post-app test work: {v:#?}"
        );

        let webkit_before_app = |cpu| {
            let mut t = t(0);
            add_sim_process(
                &mut t,
                98,
                90,
                "com.apple.WebKit.WebContent",
                "/usr/libexec/com.apple.WebKit.WebContent".into(),
                cpu,
                19,
            );
            t
        };
        let mut w = Watch::default();
        w.step(webkit_before_app(0), at(0), &seen());
        w.step(webkit_before_app(60_000), at(2), &seen());
        let v = w.step(webkit_before_app(120_000), at(4), &seen());
        assert!(
            matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
            "WebKit work that predates the app is not this test's work: {v:#?}"
        );
    }

    #[test]
    fn a_non_webkit_daemon_started_after_the_app_is_not_test_work() {
        // On-demand daemons can start after the app without being part of the test. Only
        // WebKit's XPC processes receive post-app credit.
        for daemon in ["nsurlsessiond", "com.apple.mobileassetd"] {
            let t = |cpu| {
                let mut t = xctest_tree(0, 18, true);
                add_sim_process(
                    &mut t,
                    92,
                    90,
                    "Example",
                    format!(
                        "/Devices/{SIM_DEVICE}/data/Containers/Bundle/Application/2/Example.app/Example"
                    ),
                    0,
                    18,
                );
                add_sim_process(
                    &mut t,
                    97,
                    90,
                    daemon,
                    format!("/usr/libexec/{daemon}"),
                    cpu,
                    17,
                );
                t
            };
            let mut w = Watch::default();
            w.step(t(0), at(0), &seen());
            w.step(t(60_000), at(2), &seen());
            let v = w.step(t(120_000), at(4), &seen());
            assert!(
                matches!(verdict(&v, 34), Some(Verdict::Hung(_))),
                "{daemon} must not count as test work: {v:#?}"
            );
        }
    }

    #[test]
    fn simulator_progress_without_a_device_id_is_ambiguous_and_gets_no_credit() {
        // One busy simulator on the host is not proof when this `xcodebuild` names none.
        let t = |cpu| {
            let mut t = xctest_tree(cpu, 18, true);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(
                "xcodebuild test-without-building -xctestrun ExampleUITests_iphonesimulator18.2-arm64.xctestrun"
                    .into(),
            );
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_udid_inside_the_xctestrun_path_is_not_device_evidence() {
        // The id has to name the device explicitly. A UUID-shaped temporary directory in the
        // test-run path is only a path component, not proof of which simulator this run boots.
        let t = |cpu| {
            let mut t = xctest_tree(cpu, 18, true);
            let x = t.0.get_mut(&34).unwrap();
            x.args = Some(format!(
                "xcodebuild test-without-building -xctestrun /tmp/{SIM_DEVICE}/run.xctestrun"
            ));
            t
        };
        let mut w = Watch::default();
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn simulator_progress_started_before_xcodebuild_proves_nothing() {
        // The start order is the attribution: an already-running simulator job beside this
        // run is not work this `xcodebuild` waits on, however busy it is.
        let mut w = Watch::default();
        w.step(xctest_tree(0, 25, true), at(0), &seen());
        w.step(xctest_tree(60_000, 25, true), at(2), &seen());
        let v = w.step(xctest_tree(120_000, 25, true), at(4), &seen());
        assert!(matches!(verdict(&v, 34), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_reader_outside_the_writers_group_or_with_no_group_is_still_hung() {
        // A busy-or-young sibling that is not this pipeline's writer proves nothing.
        let run = |writer_group: Option<u32>, reader_group: Option<u32>| {
            let pipe = || {
                let mut t = tree(&[
                    (50, SHELL, "bun", "bun run check", 0, -3),
                    (51, SHELL, "cat", "cat", 0, 20),
                ]);
                t.0.get_mut(&50).unwrap().pgid = writer_group;
                t.0.get_mut(&51).unwrap().pgid = reader_group;
                t
            };
            let mut w = Watch::default();
            w.step(pipe(), at(0), &seen());
            w.step(pipe(), at(2), &seen());
            w.step(pipe(), at(4), &seen())
        };
        for (a, b) in [(Some(50), Some(51)), (None, None)] {
            let v = run(a, b);
            assert!(matches!(verdict(&v, 51), Some(Verdict::Hung(_))), "{v:#?}");
        }
        let v = run(Some(50), Some(50));
        assert!(
            !matches!(verdict(&v, 51), Some(Verdict::Hung(_))),
            "cat: {v:#?}"
        );
    }

    #[test]
    fn a_zombie_with_an_orphan_proof_is_not_reported() {
        let mut w = Watch::default();
        let mut s = seen();
        s.orphans.insert(31, ("dead owner".into(), None));
        let run = || {
            let mut t = tree(&[(31, SHELL, "bun", "", 0, 20)]);
            t.0.get_mut(&31).unwrap().zombie = true;
            t
        };
        w.step(run(), at(0), &s);
        let v = w.step(run(), at(2), &s);
        assert!(v.iter().all(|c| c.pid != 31), "{v:#?}");
    }

    #[test]
    fn a_pipe_reader_beside_a_working_producer_is_not_hung() {
        // `app-merge | tail -15`: both are children of the tool shell; the producer works.
        let mut w = Watch::default();
        let pipe = |cpu| {
            tree(&[
                (30, SHELL, "bash", "bash app-merge", cpu, 20),
                (40, SHELL, "tail", "tail -15", 0, 20),
            ])
        };
        w.step(pipe(0), at(0), &seen());
        w.step(pipe(60_000), at(2), &seen());
        let v = w.step(pipe(120_000), at(4), &seen());
        assert_eq!(verdict(&v, 30), Some(&Verdict::Working));
        assert_eq!(verdict(&v, 40), Some(&Verdict::Working), "{v:#?}");
    }

    #[test]
    fn a_lone_tail_follower_is_not_hung_but_a_lone_head_is() {
        let mut w = Watch::default();
        let lone = || {
            tree(&[
                (40, SHELL, "tail", "tail -f x.log", 0, 20),
                (41, SHELL, "head", "head -3", 0, 20),
            ])
        };
        w.step(lone(), at(0), &seen());
        w.step(lone(), at(2), &seen());
        let v = w.step(lone(), at(4), &seen());
        assert!(matches!(verdict(&v, 41), Some(Verdict::Hung(_))), "{v:#?}");
        let mut w = Watch::default();
        let only = || tree(&[(40, SHELL, "tail", "tail --follow=name x.log", 0, 20)]);
        w.step(only(), at(0), &seen());
        w.step(only(), at(2), &seen());
        let v = w.step(only(), at(4), &seen());
        assert!(!matches!(verdict(&v, 40), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn the_exact_follower_command_of_3138_is_not_hung() {
        // `tail -n +1 -f <file>`, alone, in the shapes ps reports it.
        for args in [
            "tail -n +1 -f /tmp/x/all.log",
            "/usr/bin/tail -n +1 -f /tmp/x/all.log",
            "tail -n+1 -F /tmp/x/all.log",
            "less +F /tmp/x/all.log",
            "journalctl -f -u svc",
        ] {
            let name = args
                .split_whitespace()
                .next()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap();
            let mut w = Watch::default();
            let only = || tree(&[(40, SHELL, name, args, 0, 20)]);
            w.step(only(), at(0), &seen());
            w.step(only(), at(2), &seen());
            let v = w.step(only(), at(4), &seen());
            assert!(
                !matches!(verdict(&v, 40), Some(Verdict::Hung(_))),
                "{args}: {v:#?}"
            );
        }
    }

    #[test]
    fn a_follower_under_a_wrapper_shell_is_not_hung() {
        let mut w = Watch::default();
        let t = || {
            tree(&[
                (
                    30,
                    SHELL,
                    "bash",
                    "bash -c tail -n +1 -f /tmp/x/all.log",
                    0,
                    20,
                ),
                (31, 30, "tail", "tail -n +1 -f /tmp/x/all.log", 0, 20),
            ])
        };
        w.step(t(), at(0), &seen());
        w.step(t(), at(2), &seen());
        let v = w.step(t(), at(4), &seen());
        assert!(
            v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
            "{v:#?}"
        );
    }

    #[test]
    fn a_sleep_or_timeout_is_idle_until_its_own_duration_has_passed() {
        // `sleep 270` started 4 min before the third tick: 240 s of 270.
        let layout = |name: &'static str, args: &'static str| {
            vec![
                (30, SHELL, "bash", "bash -c go", 0, 20),
                (31, 30, name, args, 0, 0),
            ]
        };
        for (name, args) in [
            ("sleep", "sleep 270"),
            ("sleep", "sleep 4m 30s"),
            ("timeout", "timeout 270 true"),
        ] {
            let l = layout(name, args);
            let mut w = Watch::default();
            let t = || tree(&l);
            w.step(t(), at(0), &seen());
            w.step(t(), at(2), &seen());
            let v = w.step(t(), at(4), &seen());
            assert!(
                v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
                "{args}: {v:#?}"
            );
        }
        // still alive past its duration: that is a hang
        let l = layout("sleep", "sleep 60");
        let mut w = Watch::default();
        let t = || tree(&l);
        w.step(t(), at(0), &seen());
        w.step(t(), at(2), &seen());
        let v = w.step(t(), at(4), &seen());
        assert!(matches!(verdict(&v, 31), Some(Verdict::Hung(_))), "{v:#?}");
        // `sleep infinity` has no end to be past: idle by design
        let l = layout("sleep", "sleep infinity");
        let mut w = Watch::default();
        let t = || tree(&l);
        w.step(t(), at(0), &seen());
        w.step(t(), at(2), &seen());
        let v = w.step(t(), at(4), &seen());
        assert!(
            v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
            "{v:#?}"
        );
    }

    #[test]
    fn a_sleep_is_not_hung_until_a_full_watch_interval_past_its_duration() {
        let run = |elapsed: Duration| {
            let mut w = Watch::default();
            let t = || {
                let mut t = tree(&[
                    (30, SHELL, "bash", "bash -c go", 0, 20),
                    (31, 30, "sleep", "sleep 300", 0, 20),
                ]);
                t.0.get_mut(&31).unwrap().started = Some(at(4) - elapsed);
                t
            };
            w.step(t(), at(0), &seen());
            w.step(t(), at(2), &seen());
            w.step(t(), at(4), &seen())
        };
        let v = run(Duration::milliseconds(300_500));
        assert!(
            !matches!(verdict(&v, 31), Some(Verdict::Hung(_))),
            "just past its own duration is clock-resolution noise: {v:#?}"
        );
        let overtime = Duration::seconds(300) + Duration::from_std(EVERY * 2).unwrap();
        let v = run(overtime);
        assert!(
            matches!(verdict(&v, 31), Some(Verdict::Hung(_))),
            "two whole intervals past its own duration is overdue: {v:#?}"
        );
    }

    #[test]
    fn a_real_hang_beside_a_follower_or_a_daemon_stays_hung() {
        for (name, args) in [("python3", "python3 deadlock.py"), ("head", "head -3")] {
            for (fname, fargs) in [("tail", "tail -f x.log"), ("DTServiceHub", "DTServiceHub")] {
                // A wrapper over both, and two siblings under the tool shell.
                let layouts = [
                    vec![
                        (30, SHELL, "bash", "bash -c go", 0, 20),
                        (31, 30, fname, fargs, 0, 20),
                        (32, 30, name, args, 0, 20),
                    ],
                    vec![
                        (31, SHELL, fname, fargs, 0, 20),
                        (32, SHELL, name, args, 0, 20),
                    ],
                ];
                for l in layouts {
                    let mut w = Watch::default();
                    let t = || tree(&l);
                    w.step(t(), at(0), &seen());
                    w.step(t(), at(2), &seen());
                    let v = w.step(t(), at(4), &seen());
                    assert!(
                        matches!(verdict(&v, 32), Some(Verdict::Hung(_))),
                        "{name} beside {fname}: {v:#?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_hung_program_above_a_follower_and_a_nested_wrapper_are_judged_apart() {
        let verdicts = |procs: Vec<(u32, u32, &'static str, &'static str, u64, i64)>| {
            let mut w = Watch::default();
            let t = || tree(&procs);
            w.step(t(), at(0), &seen());
            w.step(t(), at(2), &seen());
            w.step(t(), at(4), &seen())
        };
        // A stuck program with a follower child is not a wrapper: still hung.
        let v = verdicts(vec![
            (30, SHELL, "bash", "bash -c go", 0, 20),
            (31, 30, "python3", "python3 deadlock.py", 0, 20),
            (32, 31, "tail", "tail -f x.log", 0, 20),
        ]);
        assert!(matches!(verdict(&v, 31), Some(Verdict::Hung(_))), "{v:#?}");
        // bash -> timeout -> tail -f: the nesting is common, and idle by design.
        let v = verdicts(vec![
            (30, SHELL, "bash", "bash -c go", 0, 20),
            (31, 30, "timeout", "timeout 600 tail -f x.log", 0, 20),
            (32, 31, "tail", "tail -f x.log", 0, 20),
        ]);
        assert!(
            v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
            "{v:#?}"
        );
    }

    #[test]
    fn an_orphan_kill_line_names_only_what_kill_accepts() {
        // #302: an agent's throwaway host under `timeout`, reparented to init once the agent's
        // shell exited (what makes it an orphan), is killable as a stray host.
        let stray = tree(&[
            (
                60,
                1,
                "timeout",
                "timeout 20m target/debug/agent-fleet host",
                0,
                20,
            ),
            (
                61,
                60,
                "agent-fleet",
                "target/debug/agent-fleet host --repo o/r=/w",
                0,
                20,
            ),
        ]);
        assert_eq!(
            orphan_kill(&stray, 60, &[60, 61]),
            "kill: agent-fleet kill 60 61"
        );
        // Above any other fleet command, kill refuses: no kill line that will be refused.
        let merge = tree(&[
            (
                60,
                1,
                "timeout",
                "timeout 20m agent-fleet merge o/r#7 abc",
                0,
                20,
            ),
            (61, 60, "agent-fleet", "agent-fleet merge o/r#7 abc", 0, 20),
        ]);
        let said = orphan_kill(&merge, 60, &[60, 61]);
        assert!(said.starts_with("agent-fleet kill refuses it: "), "{said}");
        assert!(!said.contains("kill: agent-fleet kill"), "{said}");
    }

    #[test]
    fn a_pipeline_on_a_fleet_command_that_waits_by_design_is_not_hung() {
        // `bash -c 'agent-fleet merge 7 abc | grep x | tail -3'`: the merge waits for a pending
        // required check (#316). Its readers wait on it, not on a hang.
        let run = |cmd: &'static str, age: i64| {
            let mut t = tree(&[
                (50, SHELL, "bash", "bash -c go", 0, age),
                (51, 50, "agent-fleet", cmd, 0, age),
                (52, 50, "ugrep", "ugrep x", 0, age),
                (53, 50, "tail", "tail -3", 0, age),
            ]);
            for pid in [51, 52, 53] {
                t.0.get_mut(&pid).unwrap().pgid = Some(51);
            }
            t
        };
        let step = |cmd: &'static str, age: i64| {
            let mut w = Watch::default();
            w.step(run(cmd, age), at(0), &seen());
            w.step(run(cmd, age), at(2), &seen());
            w.step(run(cmd, age), at(4), &seen())
        };
        for cmd in [
            "agent-fleet merge 7 abc",
            "/usr/local/bin/agent-fleet --as agent:h/s/l spawn dv-1",
            "agent-fleet --hub=http://hub self-update",
        ] {
            let v = step(cmd, 5);
            assert!(
                v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
                "{cmd}: {v:#?}"
            );
        }
        // Any other fleet command idle that long is judged as any process.
        let v = step("agent-fleet watch", 5);
        assert!(matches!(verdict(&v, 51), Some(Verdict::Hung(_))), "{v:#?}");
        // Past its own deadline (spawn: 10 min) a wedged command is overdue and reported.
        let v = step("agent-fleet spawn dv-1", 20);
        assert!(matches!(verdict(&v, 51), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_pipe_reader_whose_producer_is_a_follower_is_not_hung() {
        // `tail -f X | grep …`: one process group, the producer idle by design.
        let run = |reader: &'static str, producer: &'static str, same_group: bool| {
            let mut t = tree(&[
                (40, SHELL, "tail", producer, 0, 20),
                (41, SHELL, reader.split(' ').next().unwrap(), reader, 0, 20),
            ]);
            t.0.get_mut(&40).unwrap().pgid = Some(40);
            t.0.get_mut(&41).unwrap().pgid = Some(if same_group { 40 } else { 41 });
            t
        };
        let step = |reader: &'static str, producer: &'static str, same_group: bool| {
            let mut w = Watch::default();
            w.step(run(reader, producer, same_group), at(0), &seen());
            w.step(run(reader, producer, same_group), at(2), &seen());
            w.step(run(reader, producer, same_group), at(4), &seen())
        };
        for reader in [
            "grep -v noise",
            "grep --line-buffered ERROR",
            "awk /x/",
            "head -3",
        ] {
            let v = step(reader, "tail -f /tmp/x/all.log", true);
            assert!(
                v.iter().all(|c| !matches!(c.verdict, Verdict::Hung(_))),
                "{reader}: {v:#?}"
            );
        }
        // A stuck non-filter sibling in the follower's group (`tail -f X & python3 stuck.py`).
        for stuck in ["python3 deadlock.py", "curl http://localhost:9/x"] {
            let v = step(stuck, "tail -f /tmp/x/all.log", true);
            assert!(
                matches!(verdict(&v, 41), Some(Verdict::Hung(_))),
                "{stuck}: {v:#?}"
            );
        }
        // Not one pipeline: the reader beside the follower is its own hang.
        let v = step("grep -v noise", "tail -f /tmp/x/all.log", false);
        assert!(matches!(verdict(&v, 41), Some(Verdict::Hung(_))), "{v:#?}");
        // A producer that is no follower is a real hang, the reader too.
        let v = step("grep -v noise", "tail -n 5 /tmp/x/all.log", true);
        assert!(matches!(verdict(&v, 41), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_tail_less_or_journalctl_that_does_not_follow_stays_hung() {
        for (name, args) in [
            ("tail", "tail -n 5 x.log"),
            ("less", "less x.log"),
            ("journalctl", "journalctl -u svc -n 100"),
        ] {
            let mut w = Watch::default();
            let only = || tree(&[(40, SHELL, name, args, 0, 20)]);
            w.step(only(), at(0), &seen());
            w.step(only(), at(2), &seen());
            let v = w.step(only(), at(4), &seen());
            assert!(
                matches!(verdict(&v, 40), Some(Verdict::Hung(_))),
                "{args}: {v:#?}"
            );
        }
    }

    #[test]
    fn a_booted_simulators_service_daemon_is_never_hung() {
        // DTServiceHub is idle by design inside a live sim session.
        for (name, args) in [
            (
                "DTServiceHub",
                "/Applications/Xcode.app/Contents/Developer/Library/PrivateFrameworks/DTDeviceKitBase.framework/Versions/A/Resources/DTServiceHub",
            ),
            (
                "launchd_sim",
                "launchd_sim /var/sim/Devices/ABC/launchd_bootstrap.plist",
            ),
            ("SimulatorTrampoline", "SimulatorTrampoline"),
        ] {
            let mut w = Watch::default();
            let only = || tree(&[(40, SHELL, name, args, 0, 20)]);
            w.step(only(), at(0), &seen());
            w.step(only(), at(2), &seen());
            let v = w.step(only(), at(4), &seen());
            assert!(
                !matches!(verdict(&v, 40), Some(Verdict::Hung(_))),
                "{name}: {v:#?}"
            );
        }
    }

    /// #463: Claude Code runs its git file-system watcher as `sh -c '… "$@" & …; (read -r _ <&3;
    /// kill 0) & …' sh git … fsmonitor--daemon run`: the daemon and the stopper subshell (a fork
    /// of that `sh`, same argv) both wait by design. An idle `sh` and an idle git of anything
    /// else are judged as before.
    #[test]
    fn a_git_fsmonitor_daemon_and_its_stopper_are_never_hung() {
        const WRAP: &str = r#"/bin/sh -c exec 3<&0; "$@" & watcher=$!; (read -r _ <&3; kill 0) & stopper=$!; wait $watcher; kill $stopper sh git -c core.fsmonitor= fsmonitor--daemon run"#;
        const DAEMON: &str =
            "git -c core.hooksPath=/dev/null -c core.fsmonitor= fsmonitor--daemon run";
        let hung = |members: &[(u32, &str, &str)]| {
            let rows: Vec<_> = members
                .iter()
                .map(|&(pid, name, args)| (pid, SHELL, name, args, 0, 20))
                .collect();
            let mut w = Watch::default();
            w.step(tree(&rows), at(0), &seen());
            w.step(tree(&rows), at(2), &seen());
            let v = w.step(tree(&rows), at(4), &seen());
            members
                .iter()
                .filter(|(pid, ..)| matches!(verdict(&v, *pid), Some(Verdict::Hung(_))))
                .map(|(pid, ..)| *pid)
                .collect::<Vec<_>>()
        };
        assert!(hung(&[(40, "git", DAEMON), (41, "sh", WRAP)]).is_empty());
        assert_eq!(
            hung(&[(40, "git", "git fetch origin"), (41, "sh", "sh -c read x")]),
            [40, 41]
        );
        assert_eq!(hung(&[(40, "git", "git fsmonitor--daemon status")]), [40]);
    }

    /// #463: a `proc.hung` an older binary logged for a process idle by design clears.
    #[test]
    fn a_report_on_a_process_idle_by_design_clears() {
        let procs = tree(&[(40, SHELL, "git", "git fsmonitor--daemon run", 0, 20)]);
        let mut s = State::default();
        s.hung
            .insert("h:40".into(), report(40, procs.0[&40].started));
        let idle = vec![Classified {
            pid: 40,
            agent: Some("agent:h/s/o-1".into()),
            verdict: Verdict::Idle,
        }];
        let walked: HashSet<String> = ["agent:h/s/o-1".to_string()].into();
        assert_eq!(
            to_clear(&s, "h", &idle, &procs, &[], &walked, at(0)),
            vec!["h:40"]
        );
    }

    #[test]
    fn a_wedged_sibling_beside_a_listener_stays_hung() {
        let mut w = Watch::default();
        let mut sn = seen();
        sn.listening.insert(31);
        let t = || {
            tree(&[
                (31, SHELL, "node", "node server.js", 0, 20),
                (32, SHELL, "python3", "python3 deadlock.py", 0, 20),
            ])
        };
        w.step(t(), at(0), &sn);
        w.step(t(), at(2), &sn);
        let v = w.step(t(), at(4), &sn);
        assert!(matches!(verdict(&v, 32), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_wedged_grandchild_beside_a_working_sibling_stays_hung() {
        let mut w = Watch::default();
        let t = |cpu| {
            tree(&[
                (30, SHELL, "bash", "bash dev.sh", 0, 20),
                (31, 30, "java", "java Main", cpu, 20),
                (32, 30, "python3", "python3 deadlock.py", 0, 20),
            ])
        };
        w.step(t(0), at(0), &seen());
        w.step(t(60_000), at(2), &seen());
        let v = w.step(t(120_000), at(4), &seen());
        assert_eq!(verdict(&v, 31), Some(&Verdict::Working));
        assert!(matches!(verdict(&v, 32), Some(Verdict::Hung(_))), "{v:#?}");
    }

    #[test]
    fn a_cpu_busy_java_child_keeps_the_tree_working() {
        let mut w = Watch::default();
        let busy = |cpu| {
            tree(&[
                (30, SHELL, "bash", "bash scripts/e2e.sh", 0, 20),
                (32, 30, "java", "java -classpath x Main", cpu, 20),
            ])
        };
        w.step(busy(0), at(0), &seen());
        w.step(busy(60_000), at(2), &seen());
        let v = w.step(busy(120_000), at(4), &seen());
        assert_eq!(verdict(&v, 30), Some(&Verdict::Working));
        assert_eq!(verdict(&v, 32), Some(&Verdict::Working));
    }

    #[test]
    fn a_device_tool_by_name_and_a_growing_output_file_are_working() {
        let mut w = Watch::default();
        let t = || {
            tree(&[
                (30, SHELL, "xcodebuild", "xcodebuild test", 0, 20),
                (40, SHELL, "bun", "bun test", 0, 20),
            ])
        };
        let mut s = seen();
        s.ios = true;
        w.step(t(), at(0), &s);
        for m in [2, 4] {
            s.output_at = Some([(40, at(m) - Duration::seconds(5))].into());
            let v = w.step(t(), at(m), &s);
            assert_eq!(verdict(&v, 30), Some(&Verdict::Working), "xcodebuild");
            assert_eq!(verdict(&v, 40), Some(&Verdict::Working), "output grew");
        }
    }

    #[test]
    fn without_the_ios_preset_no_process_is_a_device_tool() {
        let mut w = Watch::default();
        let t = || tree(&[(30, SHELL, "xcodebuild", "xcodebuild test", 0, 20)]);
        let s = seen();
        assert!(!s.ios, "off by default");
        w.step(t(), at(0), &s);
        for m in [2, 4] {
            let v = w.step(t(), at(m), &s);
            assert_ne!(verdict(&v, 30), Some(&Verdict::Working), "xcodebuild");
        }
    }

    #[test]
    fn a_shell_that_keeps_starting_children_is_working() {
        let mut w = Watch::default();
        let poll = |child| {
            tree(&[
                (30, SHELL, "bash", "bash poll.sh", 0, 20),
                (child, 30, "sleep", "sleep 5", 0, 0),
            ])
        };
        w.step(poll(100), at(0), &seen());
        w.step(poll(101), at(2), &seen());
        let v = w.step(poll(102), at(4), &seen());
        assert_eq!(verdict(&v, 30), Some(&Verdict::Working));
    }

    #[test]
    fn a_lock_waiter_is_waiting_with_its_queue_and_its_ancestors_are_not_hung() {
        let mut w = Watch::default();
        let mut s = seen();
        s.waiting.insert(30, ("sim".into(), at(-40)));
        for m in [0, 2, 4] {
            let v = w.step(wedged(0), at(m), &s);
            if m == 4 {
                assert_eq!(
                    verdict(&v, 30),
                    Some(&Verdict::Waiting {
                        on: "sim".into(),
                        since: at(-40)
                    })
                );
                assert_eq!(verdict(&v, 31), None, "inside a wait, not classified");
            }
        }
    }

    #[test]
    fn the_agent_its_shells_and_its_mcp_servers_are_never_classified() {
        let mut w = Watch::default();
        for m in [0, 2, 4, 6] {
            let v = w.step(wedged(0), at(m), &seen());
            for pid in [1, AGENT, 15, SHELL] {
                assert_eq!(verdict(&v, pid), None, "pid {pid} at {m}");
            }
        }
    }

    #[test]
    fn young_processes_servers_and_unreadable_outputs_are_never_hung() {
        let t = || {
            tree(&[
                (30, SHELL, "bash", "bash scripts/e2e.sh", 0, 1),
                (50, SHELL, "bun", "bun dev", 0, 20),
            ])
        };
        let mut w = Watch::default();
        let mut s = seen();
        s.listening.insert(50);
        for m in [0, 2, 4] {
            let v = w.step(t(), at(m), &s);
            assert_eq!(verdict(&v, 50), None, "a server");
            if m < 2 {
                assert_eq!(verdict(&v, 30), None, "too young");
            }
        }
        let mut w = Watch::default();
        let s = Seen {
            output_at: None,
            ..seen()
        };
        for m in [0, 2, 4, 6] {
            let v = w.step(wedged(0), at(m), &s);
            assert!(
                !v.iter().any(|c| matches!(c.verdict, Verdict::Hung(_))),
                "{v:#?}"
            );
        }
    }

    #[test]
    fn a_proved_orphan_is_an_orphan_of_the_agent_whose_worktree_it_runs_in() {
        let mut w = Watch::default();
        let mut s = seen();
        let mut t = wedged(0);
        t.0.insert(
            70,
            Proc {
                ppid: 1,
                ..t.0[&31].clone()
            },
        );
        s.orphans.insert(
            70,
            ("sim lock owner dead".into(), Some("agent:h/s/o-1".into())),
        );
        w.step(wedged(0), at(0), &s);
        let v = w.step(t, at(2), &s);
        let c = v.iter().find(|c| c.pid == 70).expect("classified");
        assert_eq!(
            c.verdict,
            Verdict::Orphan {
                why: "sim lock owner dead".into()
            }
        );
        assert_eq!(c.agent.as_deref(), Some("agent:h/s/o-1"));
    }

    #[test]
    fn work_in_between_resets_the_idle_streak() {
        let mut w = Watch::default();
        w.step(wedged(0), at(0), &seen());
        w.step(wedged(0), at(2), &seen());
        w.step(wedged(60_000), at(4), &seen());
        let v = w.step(wedged(60_000), at(6), &seen());
        assert_eq!(verdict(&v, 30), Some(&Verdict::Idle));
    }

    #[test]
    fn a_hung_chain_is_one_report_at_its_top() {
        let mut w = Watch::default();
        for m in [0, 2] {
            w.step(wedged(0), at(m), &seen());
        }
        let v = w.step(wedged(0), at(4), &seen());
        let t = tops(&v, w.last().unwrap(), |v| matches!(v, Verdict::Hung(_)));
        assert_eq!(t, vec![(30, vec![30, 31])]);
    }

    /// `gh pr checks 7 --watch | tail -2`: the tool shell's fork (30) runs `gh` (31), `tail`
    /// (32) writes the tool's output file; one process group, the tool shell's.
    fn pipeline() -> Procs {
        let mut t = tree(&[
            (
                30,
                SHELL,
                "zsh",
                "/bin/zsh -c eval 'gh pr checks 7 --watch | tail -2'",
                0,
                4,
            ),
            (31, 30, "gh", "gh pr checks 7 --watch", 0, 4),
            (32, SHELL, "tail", "tail -2", 0, 4),
        ]);
        for p in [SHELL, 30, 31, 32] {
            t.0.get_mut(&p).unwrap().pgid = Some(SHELL);
        }
        t
    }

    #[test]
    fn a_pipeline_waiting_on_the_network_is_never_hung() {
        let mut w = Watch::default();
        let mut s = seen();
        s.output_at = Some([(32, at(-4))].into());
        s.connected.insert(31);
        for m in [0, 2, 4, 6, 8] {
            let v = w.step(pipeline(), at(m), &s);
            for pid in [30, 31, 32] {
                assert_eq!(verdict(&v, pid), None, "pid {pid} at {m}");
            }
        }
    }

    #[test]
    fn a_wedged_pipeline_is_hung_and_one_report() {
        let mut w = Watch::default();
        let mut s = seen();
        s.output_at = Some([(32, at(-4))].into());
        s.connected.insert(99);
        for m in [0, 2] {
            w.step(pipeline(), at(m), &s);
        }
        let v = w.step(pipeline(), at(4), &s);
        for pid in [30, 31, 32] {
            assert!(matches!(verdict(&v, pid), Some(Verdict::Hung(_))), "{v:#?}");
        }
        let t = tops(&v, w.last().unwrap(), |v| matches!(v, Verdict::Hung(_)));
        assert_eq!(t, vec![(30, vec![30, 31, 32])]);
    }

    #[test]
    fn the_logged_verdict_of_a_pid_matches_what_doctor_reads() {
        let mut s = State::default();
        s.hung.insert(
            "h:30".into(),
            ProcessHung {
                host: "h".into(),
                pid: 30,
                pids: vec![30, 31],
                agent: None,
                command: None,
                started: None,
                evidence: Some("0% CPU".into()),
                since: None,
                checked: None,
                notice: None,
            },
        );
        assert_eq!(
            verdict_of(&s, "h", 31, None, t0()),
            ("hung", Some("0% CPU".into()))
        );
        assert_eq!(verdict_of(&s, "other", 31, None, t0()).0, "no report");
        assert_eq!(verdict_of(&s, "h", 99, None, t0()), ("no report", None));
    }

    #[test]
    fn an_mcp_server_started_through_a_shell_is_never_classified() {
        let t = || {
            tree(&[
                (25, AGENT, "sh", "sh -c npx -y some-mcp", 0, 30),
                (26, 25, "node", "node some-mcp/index.js", 0, 30),
            ])
        };
        let mut w = Watch::default();
        for m in [0, 2, 4, 6] {
            assert_eq!(verdict(&w.step(t(), at(m), &seen()), 26), None);
        }
    }

    #[test]
    fn a_gap_longer_than_two_ticks_only_reprimes() {
        let mut w = Watch::default();
        w.step(wedged(0), at(0), &seen());
        assert_eq!(
            verdict(&w.step(wedged(0), at(2), &seen()), 30),
            Some(&Verdict::Idle)
        );
        assert!(
            w.step(wedged(0), at(30), &seen()).is_empty(),
            "slept: no verdicts"
        );
        assert!(
            w.last().is_none(),
            "a primed tick hands the host nothing to act on"
        );
    }

    #[test]
    fn a_stale_output_file_is_hung_and_named_in_the_evidence() {
        let mut w = Watch::default();
        let mut s = seen();
        s.output_at = Some([(30, at(-30))].into());
        for m in [0, 2] {
            w.step(wedged(0), at(m), &s);
        }
        let Some(Verdict::Hung(e)) = verdict(&w.step(wedged(0), at(4), &s), 30).cloned() else {
            panic!("not hung")
        };
        assert_eq!(e.output_at, Some(at(-30)));
        assert!(e.text(4).contains("no output since 06:30"), "{}", e.text(4));
    }

    #[test]
    fn a_tree_left_unwalked_for_a_tick_keeps_its_streak() {
        let mut w = Watch::default();
        let none = Seen {
            agents: Vec::new(),
            ..seen()
        };
        w.step(wedged(0), at(0), &seen());
        w.step(wedged(0), at(2), &seen());
        assert_eq!(verdict(&w.step(wedged(0), at(4), &none), 30), None);
        assert!(matches!(
            verdict(&w.step(wedged(0), at(6), &seen()), 30),
            Some(Verdict::Hung(_))
        ));
    }

    fn report(pid: u32, started: Option<DateTime<Utc>>) -> ProcessHung {
        ProcessHung {
            host: "h".into(),
            pid,
            pids: vec![pid],
            agent: Some("agent:h/s/o-1".into()),
            command: None,
            started,
            evidence: Some("0% CPU".into()),
            since: Some(at(-2)),
            checked: Some(at(-1)),
            notice: None,
        }
    }

    #[test]
    fn a_report_clears_only_on_proof_it_no_longer_holds() {
        let procs = wedged(0);
        let started = procs.0[&30].started;
        let walked: HashSet<String> = ["agent:h/s/o-1".to_string()].into();
        let c = |verdict| {
            vec![Classified {
                pid: 30,
                agent: Some("agent:h/s/o-1".into()),
                verdict,
            }]
        };
        let mut s = State::default();
        s.hung.insert("h:30".into(), report(30, started));
        let clear =
            |s: &State,
             v: &[Classified],
             procs: &Procs,
             tops: &[(u32, Vec<u32>)],
             w: &HashSet<String>| { to_clear(s, "h", v, procs, tops, w, at(0)) };
        let idle = c(Verdict::Idle);
        assert!(
            clear(&s, &idle, &procs, &[], &walked).is_empty(),
            "still idle after a restart"
        );
        assert!(
            clear(&s, &c(Verdict::Working), &procs, &[(30, vec![30])], &walked).is_empty(),
            "a top stands"
        );
        assert_eq!(
            clear(&s, &c(Verdict::Working), &procs, &[], &walked),
            vec!["h:30"],
            "works again"
        );
        assert!(
            clear(&s, &[], &procs, &[], &walked).is_empty(),
            "out of the walked tree (reparented) is not working"
        );
        assert!(
            clear(&s, &[], &procs, &[], &HashSet::new()).is_empty(),
            "its tree was not walked"
        );
        assert_eq!(
            clear(&s, &[], &table(&[]), &[], &HashSet::new()),
            vec!["h:30"],
            "gone"
        );
        s.hung.insert("h:30".into(), report(30, Some(at(-99))));
        assert_eq!(
            clear(&s, &idle, &procs, &[], &walked),
            vec!["h:30"],
            "a reused pid"
        );
        s.hung.insert("h:30".into(), report(30, started));
        assert_eq!(
            clear(&s, &idle, &procs, &[(20, vec![20, 30])], &walked),
            vec!["h:30"],
            "covered by its parent's report"
        );
        s.hung.get_mut("h:30").unwrap().checked = Some(at(-7));
        assert!(
            clear(&s, &idle, &procs, &[], &walked).is_empty(),
            "unconfirmed but still idle (after a sleep): it stands, the tell is not repeated"
        );
        assert_eq!(
            clear(&s, &[], &procs, &[], &HashSet::new()),
            vec!["h:30"],
            "no tick confirmed it for HUNG_FRESH"
        );
    }

    #[test]
    fn a_tick_without_lsof_neither_proves_nor_grows_a_streak() {
        let mut w = Watch::default();
        let blind = Seen {
            output_at: None,
            ..seen()
        };
        w.step(wedged(0), at(0), &seen());
        assert_eq!(
            verdict(&w.step(wedged(0), at(2), &blind), 30),
            Some(&Verdict::Idle)
        );
        assert_eq!(
            verdict(&w.step(wedged(0), at(4), &seen()), 30),
            Some(&Verdict::Idle),
            "one seen idle tick is not two"
        );
        assert!(matches!(
            verdict(&w.step(wedged(0), at(6), &seen()), 30),
            Some(Verdict::Hung(_))
        ));
    }

    #[test]
    fn a_waiter_is_overdue_past_thirty_minutes() {
        let w = |min: i64| Classified {
            pid: 30,
            agent: None,
            verdict: Verdict::Waiting {
                on: "sim".into(),
                since: at(-min),
            },
        };
        assert_eq!(overdue(&[w(29)], at(0)).count(), 0);
        let v = [w(31)];
        let late: Vec<_> = overdue(&v, at(0)).collect();
        assert_eq!(late.len(), 1);
        assert_eq!((late[0].1.as_str(), late[0].2), ("sim", at(-31)));
    }

    fn notice_state() -> State {
        let mut s = State::default();
        for (id, level, lead) in [
            (
                "agent:h/s/worker",
                Level::Implementer,
                Some("agent:h/s/lead"),
            ),
            ("agent:h/s/lead", Level::DomainLead, Some("agent:h/s/root")),
            ("agent:h/s/root", Level::RootCoordinator, None),
        ] {
            s.agents.insert(
                id.into(),
                crate::state::Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: crate::event::AgentState::Idle,
                    since: at(0),
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
            s.roles.insert(
                id.into(),
                crate::state::Role {
                    level,
                    lead: lead.map(str::to_string),
                    domain: None,
                    by: "x".into(),
                    since: at(0),
                },
            );
        }
        s
    }

    fn notice_sent(ts: DateTime<Utc>, to: &str, kind: &str) -> Event {
        let mut e = crate::event::Envelope::new(
            crate::event::Actor {
                kind: crate::event::ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::MsgSent(MsgSent {
                to: to.into(),
                kind: kind.into(),
                reference: "h:30".into(),
                text: String::new(),
                closes: Vec::new(),
                group: None,
            }),
        )
        .into_event();
        e.ts = ts;
        e
    }

    #[test]
    fn an_orphan_notice_is_not_resent_for_the_same_process_and_proof() {
        // Told at -10 min about a process that started at -60 min; the orphan record then
        // flapped and came back with since = -1 min.
        let mut told = notice_sent(at(-10), "agent:h/s/worker", "ORPHAN");
        if let Body::Known(Known::MsgSent(m)) = &mut told.body {
            m.text =
                "sleep (pid 30) is an orphan: launcher dead — kill: agent-fleet kill 30".into();
        }
        let log = [told];
        let to = || vec!["agent:h/s/worker".to_string()];
        assert_eq!(
            untold(&log, to(), "ORPHAN", "h:30", at(-1), None),
            to(),
            "dated from the flapped record, it would ring again (#307)"
        );
        assert!(
            untold(
                &log,
                to(),
                "ORPHAN",
                "h:30",
                at(-60),
                Some(": launcher dead —")
            )
            .is_empty(),
            "dated from the process start, the same proof was told already"
        );
        assert_eq!(
            untold(
                &log,
                to(),
                "ORPHAN",
                "h:30",
                at(-60),
                Some(": group leader dead —")
            ),
            to(),
            "a new proof is news"
        );
    }

    /// #456: one HUNG per process: a report that cleared and came back is dated from the
    /// process's start, so the lead told about it then is not told again.
    #[test]
    fn a_process_is_told_once_however_often_its_report_comes_back() {
        let procs = table(&[(30, 1, "sleep", "sleep 99", 0, 60)]);
        let started = t0() - Duration::minutes(60);
        assert_eq!(episode(&procs, 30, at(0)), started);
        assert_eq!(episode(&procs, 31, at(0)), at(0), "unknown: the record's");
        let log = [notice_sent(
            started + Duration::minutes(5),
            "agent:h/s/lead",
            "HUNG",
        )];
        let lead = || vec!["agent:h/s/lead".to_string()];
        // The report came back now: its record is new, the process is not.
        let n = hung_notice(
            &State::default(),
            &procs,
            "h",
            30,
            &[30],
            None,
            "no CPU".into(),
            ("sleep".into(), String::new()),
            at(0),
        );
        assert_eq!(n.record.since, Some(at(0)), "the record is dated from now");
        assert!(!n.known);
        assert_eq!(n.since, started, "the tell from the process's start");
        assert!(n.text.contains("kill: agent-fleet kill 30"), "{}", n.text);
        assert!(untold(&log, lead(), "HUNG", "h:30", n.since, None).is_empty());
        assert_eq!(
            untold(&log, lead(), "HUNG", "h:30", at(0), None),
            lead(),
            "dated from the record"
        );
    }

    fn notice_routing(s: &State, log: &[Event], agent: Option<&str>, kind: &str) -> Vec<String> {
        notice_recipients(s, log, agent, kind, "h:30", at(-3), at(0), None)
    }

    #[test]
    fn a_process_notice_initially_rings_only_its_live_agent() {
        let s = notice_state();
        for kind in ["HUNG", "ORPHAN", "WAITING"] {
            assert_eq!(
                notice_routing(&s, &[], Some("agent:h/s/worker"), kind),
                vec!["agent:h/s/worker"],
                "{kind}"
            );
        }
    }

    #[test]
    fn a_new_orphan_proof_rings_its_owner_alone_first() {
        let s = notice_state();
        // Told an hour ago about the same process under another proof.
        let mut old = notice_sent(at(-60), "agent:h/s/worker", "ORPHAN");
        if let Body::Known(Known::MsgSent(m)) = &mut old.body {
            m.text =
                "sleep (pid 30) is an orphan: launcher dead — kill: agent-fleet kill 30".into();
        }
        let log = [old];
        let route = |about| {
            notice_recipients(
                &s,
                &log,
                Some("agent:h/s/worker"),
                "ORPHAN",
                "h:30",
                at(-90),
                at(0),
                about,
            )
        };
        assert_eq!(
            route(Some(" is an orphan: group leader dead —")),
            vec!["agent:h/s/worker"],
            "the new proof's first tell is the owner's alone"
        );
        assert!(
            route(Some(" is an orphan: launcher dead —")).len() > 1,
            "the old one escalates"
        );
    }

    #[test]
    fn a_process_notice_for_an_unmanaged_pane_goes_to_the_escalation_at_once() {
        let mut s = notice_state();
        // Up but outside the tree — no spawn record, no role: it cannot act for the fleet, so the
        // notice escalates at once instead of ringing it.
        s.roles.remove("agent:h/s/worker");
        assert_eq!(
            notice_routing(&s, &[], Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/root"],
            "the pane is never rung; with no lead the root hears"
        );
    }

    #[test]
    fn a_process_notice_waits_one_sweep_before_escalating() {
        let s = notice_state();
        let log = [notice_sent(at(-1), "agent:h/s/worker", "ORPHAN")];
        assert_eq!(
            notice_routing(&s, &log, Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/worker"]
        );
        let log = [notice_sent(at(-4), "agent:h/s/worker", "ORPHAN")];
        assert_eq!(
            notice_routing(&s, &log, Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/worker"],
            "a tell from an older episode does not start the grace period"
        );
        let log = [notice_sent(at(-2), "agent:h/s/worker", "HUNG")];
        assert_eq!(
            notice_routing(&s, &log, Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/worker"],
            "another kind's tell does not start it either"
        );
    }

    #[test]
    fn a_process_notice_escalates_one_sweep_after_the_agent_was_rung() {
        let s = notice_state();
        for kind in ["HUNG", "ORPHAN", "WAITING"] {
            let log = [notice_sent(at(-2), "agent:h/s/worker", kind)];
            let to = notice_routing(&s, &log, Some("agent:h/s/worker"), kind);
            // #456: the owner's lead, not the coordinator too.
            assert_eq!(to, vec!["agent:h/s/worker", "agent:h/s/lead"], "{kind}");
            assert_eq!(
                unsent(&log, to, kind, "h:30", at(-3)),
                vec!["agent:h/s/lead"],
                "{kind}: the agent is not rung again"
            );
        }
    }

    #[test]
    fn a_process_notice_for_a_down_or_unknown_agent_escalates_at_once() {
        let mut s = notice_state();
        s.agents.remove("agent:h/s/worker");
        assert_eq!(
            notice_routing(&s, &[], Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/lead"]
        );
        assert_eq!(
            notice_routing(&s, &[], None, "ORPHAN"),
            vec!["agent:h/s/root"]
        );
        // #456: a lead outside the fleet tree is never rung; the coordinator hears instead.
        s.roles.remove("agent:h/s/lead");
        assert_eq!(
            notice_routing(&s, &[], Some("agent:h/s/worker"), "ORPHAN"),
            vec!["agent:h/s/root"]
        );
    }

    #[test]
    fn a_notice_is_sent_once_per_recipient_since_its_episode_began() {
        let sent = |ts: DateTime<Utc>, to: &str| {
            let mut e = crate::event::Envelope::new(
                crate::event::Actor {
                    kind: crate::event::ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::MsgSent(MsgSent {
                    to: to.into(),
                    kind: "HUNG".into(),
                    reference: "h:30".into(),
                    text: String::new(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
            .into_event();
            e.ts = ts;
            e
        };
        let log = [sent(at(-10), "b"), sent(at(1), "a")];
        let to = || vec!["a".to_string(), "b".to_string()];
        assert_eq!(
            unsent(&log, to(), "HUNG", "h:30", at(0)),
            vec!["b"],
            "b's was an older episode"
        );
        assert_eq!(unsent(&log, to(), "WAITING", "h:30", at(0)), to());
    }

    #[test]
    fn a_shell_waiting_on_a_live_merge_is_no_orphan_and_the_requester_owns_it() {
        // A tool shell reparented to init when its tool call returned; its child is the live
        // merge it backgrounded, in the repository's main checkout (#377).
        let mut procs = table(&[
            (1, 0, "launchd", "/sbin/launchd", 0, 600),
            (
                300,
                1,
                "zsh",
                "/bin/zsh -c agent-fleet merge o/r#5 abc1234",
                0,
                10,
            ),
            (
                301,
                300,
                "agent-fleet",
                "agent-fleet merge o/r#5 abc1234",
                0,
                10,
            ),
            (302, 300, "tail", "tail -20", 0, 10),
        ]);
        // The lead whose cwd is that main checkout: the cwd rule names it.
        let mut s = State::default();
        let lead = "agent:h/s/lead";
        s.agents.insert(
            lead.into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Idle,
                since: at(-60),
                worked: None,
                finished: None,
                session: String::new(),
                usage: Some(crate::state::Usage {
                    rss_kb: None,
                    cpu_pct: None,
                    procs: None,
                    cwd: Some("/repo".into()),
                    ts: at(-1),
                }),
            },
        );
        s.worktrees.insert(
            "h:/repo".into(),
            crate::state::Worktree {
                state: crate::event::WorktreeState {
                    host: "h".into(),
                    path: "/repo".into(),
                    repo: "/repo".into(),
                    branch: Some("main".into()),
                    head: "abc".into(),
                    unpushed: 0,
                    dirty: 0,
                    dirty_submodules: 0,
                    files: Vec::new(),
                    last_commit: at(-60),
                    in_main: true,
                    herdr: false,
                },
                since: at(-60),
                orphaned: None,
            },
        );
        let request = |repo: &str, sha: &str, by: &str, since| crate::state::Merge {
            request: crate::event::MergeRequested {
                repo: repo.into(),
                pr: 5,
                sha: sha.into(),
                host: "m".into(),
                allow_pin_rewind: None,
                skip_review: None,
            },
            by: by.into(),
            project: "p".into(),
            result: None,
            since,
        };
        // Same PR, another repo or sha, from someone else: never the owner.
        s.merges.insert(
            "e0".into(),
            request("x/r", "abc1234", "agent:h/s/x", at(-1)),
        );
        s.merges.insert(
            "e1".into(),
            request("o/r", "def5678", "agent:h/s/y", at(-1)),
        );
        let owner =
            |s: &State, procs: &Procs| orphan_owner(s, "h", procs, 300, Some("/repo/src".into()));
        assert_eq!(
            owner(&s, &procs).as_deref(),
            Some(lead),
            "no matching request"
        );
        // The full sha the coordinator approved; the argv holds a prefix of it.
        s.merges.insert(
            "e2".into(),
            request("o/r", "abc1234ffff", "agent:h/s/coord", at(-10)),
        );
        assert_eq!(
            owner(&s, &procs).as_deref(),
            Some("agent:h/s/coord"),
            "the open merge.requested's actor owns it, not the cwd's agent"
        );
        // The shell and, as `descendants` proves them, its pipeline: the merge and its `tail`.
        let proof = || HashMap::from([300, 301, 302].map(|p| (p, "reparented".to_string())));
        let mut proved = proof();
        crate::scan::spare_fleet_waits(&procs, &mut proved);
        assert!(proved.is_empty(), "it waits on the merge: {proved:?}");
        // Answered, the request still names who asked for the merge.
        s.merges.get_mut("e2").unwrap().result = Some(crate::event::MergeResult {
            ok: true,
            text: String::new(),
        });
        assert_eq!(owner(&s, &procs).as_deref(), Some("agent:h/s/coord"));
        // The merge exited (a zombie, then gone): the proofs apply again, and the shell that
        // ran it is still the requester's.
        procs.0.get_mut(&301).unwrap().zombie = true;
        let proof = || HashMap::from([300, 302].map(|p| (p, "reparented".to_string())));
        let mut proved = proof();
        crate::scan::spare_fleet_waits(&procs, &mut proved);
        assert_eq!(proved, proof());
        procs.0.remove(&301);
        let mut proved = proof();
        crate::scan::spare_fleet_waits(&procs, &mut proved);
        assert_eq!(proved, proof());
        assert_eq!(owner(&s, &procs).as_deref(), Some("agent:h/s/coord"));
        // A shell that names no merge: the cwd rule.
        procs.0.get_mut(&300).unwrap().args = Some("/bin/zsh -c sleep 600".into());
        assert_eq!(owner(&s, &procs).as_deref(), Some(lead));
        // Any live agent-fleet client is waited on, not only a merge.
        procs.0.insert(301, procs.0[&300].clone());
        procs.0.get_mut(&301).unwrap().ppid = 300;
        procs.0.get_mut(&301).unwrap().name = "agent-fleet".into();
        procs.0.get_mut(&301).unwrap().args = Some("agent-fleet wait o/r#5".into());
        let mut proved = proof();
        crate::scan::spare_fleet_waits(&procs, &mut proved);
        assert!(proved.is_empty(), "{proved:?}");
        assert_eq!(owner(&s, &procs).as_deref(), Some(lead));
    }

    #[test]
    fn the_logged_orphan_and_wait_verdicts_read_back() {
        let mut s = State::default();
        s.insert_test_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 70,
            cwd: None,
            why: "sim lock owner dead".into(),
            since: at(0),
            started: at(0),
        });
        s.resources.insert(
            "h:sim".into(),
            crate::state::Resource {
                host: "h".into(),
                resource: "sim".into(),
                holder: None,
                waiting: vec![crate::state::Hold {
                    pid: 40,
                    cwd: None,
                    scope: None,
                    since: at(-40),
                }],
            },
        );
        assert_eq!(
            verdict_of(&s, "h", 70, Some(at(0)), at(0)),
            ("orphan", Some("sim lock owner dead".into()))
        );
        assert_eq!(
            verdict_of(&s, "h", 70, Some(at(1)), at(0)).0,
            "no report",
            "a reused pid is not the proved attempt"
        );
        assert_eq!(
            verdict_of(&s, "h", 70, None, at(0)).0,
            "no report",
            "an unknown live start proves nothing"
        );
        assert_eq!(verdict_of(&s, "h", 40, None, at(0)).0, "waiting");
        assert!(
            verdict_of(&s, "h", 40, None, at(0))
                .1
                .unwrap()
                .starts_with("for sim since")
        );
    }

    #[test]
    fn the_logged_keep_verdict_reads_back_and_beats_a_stale_orphan() {
        let mut s = State::default();
        s.agents.insert(
            "agent:h/s/a".into(),
            crate::state::Agent {
                life: String::new(),
                host: "h".into(),
                kind: None,
                pane: None,
                state: crate::event::AgentState::Idle,
                since: at(-60),
                worked: None,
                finished: None,
                session: String::new(),
                usage: None,
            },
        );
        s.insert_test_keep(crate::state::Kept {
            host: "h".into(),
            pid: 55,
            agent: "agent:h/s/a".into(),
            by: "agent:h/s/a".into(),
            why: "serving the review build".into(),
            until: None,
            started: at(-5),
            cwd: Some("/repo".into()),
            since: at(-5),
        });
        assert_eq!(
            verdict_of(&s, "h", 55, Some(at(-5)), at(0)),
            (
                "kept",
                Some("serving the review build — agent:h/s/a".into())
            )
        );
        // the pid was reused: another process, no keep
        assert_eq!(verdict_of(&s, "h", 55, Some(at(-1)), at(0)).0, "no report");
        // a descendant's record reads orphan here — only the host's scan, with real
        // parentage, clears a covered descendant: the records alone prove nothing
        s.insert_test_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 56,
            cwd: Some("/repo/child".into()),
            why: "group leader dead".into(),
            since: at(-4),
            started: at(-4),
        });
        assert_eq!(verdict_of(&s, "h", 56, Some(at(-4)), at(0)).0, "orphan");
        s.remove_test_proof("h", 56);
        // past until it lapses; once the scan proves the process an orphan, that proof
        // replaces the ended keep in the same one-state record
        s.test_keep_mut("h", 55).unwrap().until = Some(at(-1));
        s.insert_test_orphan(crate::state::Orphan {
            host: "h".into(),
            pid: 55,
            cwd: None,
            why: "stray in a live worktree".into(),
            since: at(0),
            started: at(-5),
        });
        assert_eq!(verdict_of(&s, "h", 55, Some(at(-5)), at(0)).0, "orphan");
    }

    #[test]
    fn the_service_verdict_reads_kept_with_its_unit() {
        let mut s = State::default();
        s.insert_test_service(crate::state::Service {
            host: "h".into(),
            pid: 77,
            unit: "x.service".into(),
            started: at(-5),
            since: at(-5),
        });
        assert_eq!(
            verdict_of(&s, "h", 77, Some(at(-5)), at(0)),
            ("kept", Some("service x.service".into()))
        );
        // the pid was reused: another process's start names no service
        assert_eq!(verdict_of(&s, "h", 77, Some(at(-1)), at(0)).0, "no report");
        assert_eq!(verdict_of(&s, "h", 78, None, at(0)).0, "no report");
    }

    #[test]
    fn lsof_output_parses_to_regular_files_and_pids() {
        let s = "p30\nf1\ntREG\nn/tmp/out.log\nf2\ntCHR\nn/dev/null\np31\nf1\ntPIPE\nn->0x1\n";
        assert_eq!(
            parse_lsof_files(s),
            [(30, vec!["/tmp/out.log".to_string()])].into()
        );
        let tcp = "p5\nTST=LISTEN\nTQR=0\nTST=ESTABLISHED\np7\nTST=ESTABLISHED\np9\nf3\n";
        assert_eq!(parse_lsof_tcp(tcp), ([5, 9].into(), [5, 7].into()));
    }

    /// `kill`'s 5 s sample at t0: e2e.sh (30) → java (31), and `tail` (40) in the same tool
    /// shell, all 20 min old, output last written 10 min ago; java used `cpu` ms in the sample.
    fn sampled(cpu: u64) -> Sample {
        let t = |c| {
            tree(&[
                (30, SHELL, "bash", "bash scripts/e2e.sh", 900, 20),
                (31, 30, "java", "java -jar driver.jar", 4000 + c, 20),
                (40, SHELL, "tail", "tail -2", 0, 20),
            ])
        };
        Sample {
            before: t(0),
            now: t(cpu),
            ms: 5000,
            at: t0(),
            seen: Seen {
                output_at: Some([(30, at(-10))].into()),
                ..Seen::default()
            },
        }
    }

    #[test]
    fn a_hung_report_never_names_what_kill_would_refuse() {
        let p = tree(&[
            (1000, 1, "herdr", "herdr", 0, 60),
            (1001, 1000, "zsh", "zsh", 0, 60),
            (1002, 1001, "claude", "claude", 0, 60),
            (30, 1002, "bash", "bash scripts/e2e.sh", 0, 20),
            (31, 30, "java", "java -jar driver.jar", 0, 20),
        ]);
        assert_eq!(killable_pids(&p, 30, &[30, 31]), Ok(vec![30, 31]));
        assert_eq!(killable_pids(&p, 30, &[30, 1002]), Ok(vec![30]));
        for agent_side in [1000, 1001, 1002] {
            let why = killable_pids(&p, agent_side, &[agent_side]).unwrap_err();
            assert!(why.contains(&format!("pid {agent_side}")), "{why}");
        }
    }
    #[test]
    fn kill_confirms_a_hung_report_only_on_an_idle_process() {
        let since = at(-5);
        assert_eq!(sampled(0).contradicts(30, since, Some(SHELL)), None, "idle");
        assert_eq!(
            sampled(0).contradicts(31, since, Some(SHELL)),
            None,
            "idle child"
        );
        assert_eq!(
            sampled(50).contradicts(30, since, Some(SHELL)),
            None,
            "1% is not over 1%"
        );
        let mut s = sampled(0);
        s.seen.connected.insert(99);
        assert_eq!(
            s.contradicts(30, since, Some(SHELL)),
            None,
            "another command's connection"
        );
        let mut s = sampled(0);
        s.seen.connected.insert(40);
        assert_eq!(
            s.contradicts(30, since, None),
            None,
            "no tool shell: only its own tree"
        );

        let with = |f: &dyn Fn(&mut Sample)| {
            let mut s = sampled(0);
            f(&mut s);
            s
        };
        let cases: Vec<(Sample, u32, DateTime<Utc>, &str)> = vec![
            (
                sampled(200),
                30,
                since,
                "pid 31 (java) used 200 ms of CPU in 5000 ms",
            ),
            (
                with(&|s| {
                    s.seen.connected.insert(31);
                }),
                30,
                since,
                "pid 31 (java) holds a TCP connection",
            ),
            (
                with(&|s| {
                    s.seen.connected.insert(40);
                }),
                30,
                since,
                "pid 40 (tail) holds a TCP connection",
            ),
            (
                with(&|s| {
                    s.seen.listening.insert(30);
                }),
                30,
                since,
                "pid 30 (bash) listens on a TCP port",
            ),
            (
                with(&|s| {
                    s.seen.waiting.insert(31, ("sim".into(), at(-1)));
                }),
                30,
                since,
                "pid 31 (java) waits on the sim lock",
            ),
            (
                with(&|s| {
                    s.seen.output_at = Some([(30, t0() - Duration::seconds(30))].into());
                }),
                30,
                since,
                "pid 30 (bash) wrote output at 06:59:30",
            ),
            (
                with(&|s| {
                    for t in [&mut s.before, &mut s.now] {
                        let mut p = t.0[&31].clone();
                        (p.ppid, p.name, p.started) = (31, "sleep".into(), Some(at(-1)));
                        t.0.insert(32, p);
                    }
                }),
                30,
                since,
                "pid 32 (sleep) started 1m ago",
            ),
            (
                sampled(0),
                30,
                at(-30),
                "pid 30 (bash) started after the report: it is not the process that hung",
            ),
            (sampled(0), 77, since, "pid 77 is gone"),
            (
                sampled(0),
                SHELL,
                since,
                "pid 20 (zsh) is an agent's own child or an MCP server, which the watch never reports",
            ),
            (
                with(&|s| {
                    s.now.0.get_mut(&31).unwrap().args = Some("npx -y some-mcp".into());
                }),
                31,
                since,
                "pid 31 (java) is an agent's own child or an MCP server, which the watch never reports",
            ),
            (
                with(&|s| s.seen.output_at = None),
                30,
                since,
                "lsof gave no answer, so nothing shows it idle",
            ),
        ];
        for (s, pid, since, want) in cases {
            assert_eq!(
                s.contradicts(pid, since, Some(SHELL)).as_deref(),
                Some(want)
            );
        }

        let s = Sample {
            before: xctest_tree(0, 18, true),
            now: xctest_tree(500, 18, true),
            ms: 5000,
            at: t0(),
            seen: Seen {
                output_at: Some(HashMap::new()),
                ..Seen::default()
            },
        };
        assert_eq!(
            s.contradicts(34, since, Some(SHELL)).as_deref(),
            Some("pid 34 (xcodebuild) simulator test processes used 500 ms of CPU in 5000 ms")
        );
    }

    #[test]
    fn evidence_reads_as_one_line() {
        let e = Evidence {
            cpu_pct: 0,
            output_at: None,
            deepest: Some("xcrun simctl bootstatus ABC -b".into()),
        };
        assert_eq!(
            e.text(4),
            "0% CPU, output not a file, no working child for 4m; deepest: xcrun simctl bootstatus ABC -b"
        );
    }
}
