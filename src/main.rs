mod adopt;
mod bench;
mod broadcast;
mod cache;
mod chores;
mod client;
mod dev;
mod doctor;
mod event;
mod hog;
mod host;
mod hub;
mod idle;
mod idle_state;
mod kill;
mod merge;
mod orphanpr;
mod pane;
mod pr_lifecycle;
mod presence;
mod proof;
mod prs;
mod queued;
mod quota;
mod retire;
mod retire_state;
mod review;
mod rotate;
mod run_mode;
mod scan;
mod scorecard;
mod setup;
mod signal;
mod slow;
mod spawn;
mod state;
mod stats;
mod store;
mod stuck;
mod sweep;
mod tell;
mod tick;
mod tmpdir;
mod transcripts;
mod tree;
mod tui;
mod ui;
mod update;
mod watch;
mod worktree;

use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use serde_json::json;

use client::{Client, Paths, Sent};
use event::*;
use state::State;
use store::Store;

/// One event log for a fleet of coding agents: presence, tasks, blockers, asks and doorbells.
#[derive(Parser)]
#[command(version = env!("AGENT_FLEET_VERSION"), about)]
struct Cli {
    /// Which fleet: one instance per project or product, each with its own hub, log, token,
    /// spool, replica and fleet.toml [default: in a herdr pane, the instance named after its
    /// session when that instance has a hub file; else `default`].
    #[arg(
        long,
        global = true,
        env = "AGENT_FLEET_INSTANCE",
        default_value = client::DEFAULT_INSTANCE,
        hide_default_value = true
    )]
    instance: String,
    /// Hub URL [default: the one this instance's hub wrote, else http://127.0.0.1:7710].
    #[arg(long, global = true, env = "AGENT_FLEET_HUB")]
    hub: Option<String>,
    /// Bearer token file [default: <data dir>/token].
    #[arg(long, global = true, env = "AGENT_FLEET_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Who is writing: `agent:<host>/<session>/<name>`. Derived from herdr when run inside a pane.
    #[arg(long = "as", global = true, env = "AGENT_FLEET_AGENT")]
    me: Option<String>,
    /// Project for events that do not name one through a task id.
    #[arg(
        long,
        global = true,
        env = "AGENT_FLEET_PROJECT",
        default_value = "default"
    )]
    project: String,
    /// This machine's name in agent and host ids; `agent-fleet host` and the CLI must agree on it
    /// [default: the system hostname].
    #[arg(long, global = true, env = "AGENT_FLEET_HOST")]
    host_name: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the hub: the log, the fold and the sequencer, over HTTP + SSE.
    Hub {
        /// Repeat to bind several addresses; clients on this host get the loopback one.
        #[arg(long, default_value = "127.0.0.1:7710")]
        listen: Vec<SocketAddr>,
        /// [default: <data dir>/hub.db]
        #[arg(long)]
        db: Option<PathBuf>,
        /// Read the log and fold it, read-only, and exit 0 when this binary can run it. A hub
        /// follows a replaced binary only after this passes.
        #[arg(long)]
        check: bool,
    },
    /// Mint a token that may post only as `host:<name>` (and its agents) or `agent:<name>` (the
    /// agents on that host), into the hub's token table. Run it where the hub runs.
    MintToken {
        /// `host:<name>` or `agent:<name>`.
        scope: String,
        /// A new file (mode 0600) to write the token to; copy it to that host.
        #[arg(long)]
        out: PathBuf,
    },
    /// Run the host agent for one herdr session: presence, machine load/memory/disk, replica,
    /// doorbell delivery, and spawn requests for this host.
    Host {
        #[arg(long, env = "HERDR_SOCKET_PATH")]
        herdr_socket: PathBuf,
        #[arg(long, env = "HERDR_SESSION")]
        session: String,
        /// A repository whose worktrees to watch even when no agent works in it, as
        /// `<owner/repo>=<checkout>` also the checkout a `spawn.requested` runs against.
        /// Repeatable. Adds to the repos connected with `agent-fleet repo add` (re-read at each
        /// spawn and scan); a flag wins over the config for the same repo.
        #[arg(long = "repo", value_parser = parse_repo)]
        repos: Vec<(Option<String>, PathBuf)>,
        /// A lock directory to report as a resource, `<name>=<dir>`. Repeatable.
        #[arg(long = "lock", value_parser = parse_lock)]
        locks: Vec<(String, PathBuf)>,
        /// Minutes an agent may idle or block after working before its lead is told STALLED.
        #[arg(long = "stall-min", default_value_t = spawn::STALL_MIN)]
        stall_min: u64,
        /// Minutes an idle agent's BLOCKED/QUESTION may go unanswered before its lead is re-rung.
        #[arg(long = "waiting-min", default_value_t = 10)]
        waiting_min: u64,
        /// Act on a stuck agent — Enter/Escape/continue keystrokes and handoffs. Off, the
        /// host only classifies, records `agent.stuck`, and tells the lead.
        #[arg(long)]
        stuck_act: bool,
    },
    /// Protocol metadata.
    Api {
        #[command(subcommand)]
        cmd: ApiCmd,
    },
    /// What every agent is doing.
    Ps,
    /// Every host that is up pulls `main` in the clone its binary was built from, rebuilds and
    /// restarts when the pulled commits change the binary, and prints the commit each one then
    /// runs. A dirty clone or one not on `main` refuses.
    SelfUpdate,
    /// Every host that is up (or only `--host`) runs its disk sweep now, with the same proofs as
    /// its own, past its timers and pressure triggers (stale target caches go even with room;
    /// Docker prune and repo cleans keep their gates), and prints its report: the space freed
    /// on each filesystem, what it removed, and what it kept and why.
    Sweep {
        /// Only this host.
        #[arg(long)]
        host: Option<String>,
    },
    /// The agent-fleet instances on this machine and the hub each one uses.
    Instances,
    /// Write this machine's fleet.toml, brief.md and coordinator.md into the instance's config dir
    /// (`AGENT_FLEET_CONFIG_DIR` overrides it): commented templates with a profile for each agent
    /// program on PATH and one default rule. Never overwrites an existing file. Lists the
    /// user-level Claude and Codex skills that drive terminals (herdr, tmux, cmux).
    Init,
    /// Print the coordinator prompt for this machine's hub: the generic coordinator agent
    /// (`coordinator.md` in the config dir, written by `init`), then each connected repository
    /// with the project rules to read for it. Start the one coordinator with it, e.g.
    /// `claude --append-system-prompt "$(agent-fleet coordinator)"`, then
    /// `agent-fleet role me root-coordinator`. With a program (`claude`) it starts that program
    /// with the prompt loaded, in this terminal or in the herdr pane named by `--pane`; its first
    /// message has it take the root-coordinator role. `tick` snapshots host pressure, quota,
    /// PRs and probes and wakes it only on change; `rotate` hands the role to a fresh session.
    #[command(args_conflicts_with_subcommands = true)]
    Coordinator {
        #[command(subcommand)]
        cmd: Option<CoordinatorCmd>,
        /// The agent program to start (only `claude`). Omit to print the prompt.
        program: Option<String>,
        /// Start it in this herdr pane (at a shell prompt) instead of this terminal.
        #[arg(long, requires = "program")]
        pane: Option<String>,
    },
    /// Connect a repository to the fleet on this machine: `add` records its checkout in the
    /// machine's fleet.toml, `ls` lists, `rm` disconnects. The host picks changes up without a
    /// restart.
    Repo {
        #[command(subcommand)]
        cmd: RepoCmd,
    },
    /// Per-worktree dev environments from the repository's `.agent-fleet/dev.toml` (`up`, `down`,
    /// `status` …: each worktree gets a slot with its own ports and values, runs its own services,
    /// and shares the infra; `db`, `test`), the worktrees of the connected repositories (`ls`,
    /// `clean`), and the agents and PRs on them (`agents`, `prs`).
    Dev {
        #[command(subcommand)]
        cmd: dev::Cmd,
    },
    /// The fleet on one screen, live: agents, hosts, worktrees, tasks, findings, resources, asks; `:` runs
    /// any command from it. `--all`: every instance on this machine.
    Tui {
        /// Every instance `agent-fleet instances` lists, each read from its own hub with its own
        /// token (or its replica), all named with their counts under the title; `[` and `]`
        /// switch the one on screen, which every action and command goes to. Refuses --hub,
        /// --token-file, AGENT_FLEET_HOME and AGENT_FLEET_CONFIG_DIR.
        #[arg(long)]
        all: bool,
    },
    /// Tasks: `add` claims (exclusive), `done` finishes, `rm` cancels or releases.
    Task {
        #[command(subcommand)]
        cmd: TaskCmd,
    },
    /// Dependencies between tasks: <task> is blocked by <on>.
    Dep {
        #[command(subcommand)]
        cmd: DepCmd,
    },
    /// Raise a blocker on a task. Prints the blocker id.
    Block {
        task: String,
        what: String,
        /// Who or what has to act.
        #[arg(long)]
        owner: Option<String>,
        /// The condition that clears it.
        #[arg(long)]
        until: Option<String>,
        /// A local process it waits on (a lock holder): resolved once that process is gone.
        #[arg(long)]
        pid: Option<u32>,
    },
    /// Signal processes safely: TERM, then KILL after --grace. Refuses agents, panes, the fleet's
    /// daemons and anything above them, your own ancestors and other agents' processes; kills
    /// only your own processes, orphans `doctor` proved, and processes the watch reported hung
    /// that a 5 s sample finds idle. A refusal kills nothing and is logged.
    Kill {
        #[arg(required = true)]
        pids: Vec<u32>,
        /// Seconds between TERM and KILL.
        #[arg(long, default_value_t = 5)]
        grace: u64,
    },
    /// Declare a process on this host intentional: it — and a descendant inside the
    /// declared working tree that started at or after it — gets no ORPHAN verdict or kill
    /// suggestion while the keep holds — until `--until` passes, the process exits, the
    /// owning agent retires, or, with no `--until` set, the owner stays down past a
    /// restart's length. Only the agent
    /// whose assigned worktree it runs in, or its
    /// lead, may keep it. A process no worktree owns is kept for `--for` — default: the
    /// caller — and only the named agent itself, a domain-lead or the root-coordinator may
    /// write that keep. The keeper may be an agent of another host (a job it started here
    /// over ssh), given a token here that may post as it. `proc`, `ps` and `doctor` show it
    /// kept, with `--why`.
    Keep {
        /// The process to keep.
        pid: u32,
        /// Why it runs on purpose, e.g. "serving the review build".
        #[arg(long)]
        why: String,
        /// When the keep lapses: `HH:MM` today, local time, or an RFC 3339 timestamp.
        #[arg(long, value_parser = parse_until)]
        until: Option<DateTime<Utc>>,
        /// The agent the keep belongs to when no worktree owns the process; default: the
        /// caller. A full `agent:` id or the short name of an agent that is up. Only a
        /// domain-lead or the root-coordinator may name another agent.
        #[arg(long = "for")]
        for_agent: Option<String>,
    },
    /// Run a command detached, in its own process group, recorded as this agent's job: the
    /// `AGENT_FLEET_JOB` env marker plus a `proc.detached` record (the leader's pid is the
    /// group id; its start time pins the record against pid reuse) attribute it and its whole
    /// subtree to you however it reparents — never an orphan, `ps` lists it, the watch covers
    /// it, and your retire stops the group. For long jobs — dev stacks, release gates — that
    /// must outlive the shell that started them. Output goes to <data dir>/run/<pid>.log.
    Run {
        /// Detach the job from this shell (required; it is the only mode).
        #[arg(long, required = true)]
        detach: bool,
        /// The command to run, after `--`.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        cmd: Vec<String>,
    },
    /// Hooks for agent harnesses.
    Hook {
        #[command(subcommand)]
        cmd: HookCmd,
    },
    /// Capacity rules for the resources hosts report.
    Resource {
        #[command(subcommand)]
        cmd: ResourceCmd,
    },
    /// Resolve a blocker by its id.
    Unblock {
        blocker: String,
        #[arg(long)]
        note: Option<String>,
    },
    /// Raise a question for an operator (`ask <task> <question>`), or manage open asks:
    /// `ls` lists them, `withdraw` drops one that went stale without answering it.
    Ask {
        #[command(subcommand)]
        cmd: Option<AskCmd>,
        task: Option<String>,
        question: Option<String>,
        #[arg(long = "option")]
        options: Vec<String>,
        #[arg(long = "rec")]
        recommendation: Option<String>,
        #[arg(long)]
        context: Option<String>,
    },
    /// Declare an agent's level of responsibility (root-coordinator, domain-lead,
    /// implementation-lead, implementer), or with no level show its role, its chain of leads
    /// and its direct reports.
    Role {
        /// `me`, a full `agent:` id, or the short name of an agent that is up.
        agent: String,
        /// `root-coordinator`, `domain-lead`, `implementation-lead` or `implementer`.
        #[arg(value_name = "LEVEL", value_parser = parse_level)]
        level: Option<Level>,
        /// Whom the agent reports to [default: the caller, when it is not the subject].
        #[arg(long, conflicts_with = "clear")]
        lead: Option<String>,
        /// What a domain lead owns, e.g. `payments`.
        #[arg(long, conflicts_with = "clear")]
        domain: Option<String>,
        /// Remove the agent's role.
        #[arg(long, conflicts_with = "level")]
        clear: bool,
    },
    /// Spawn an agent on an issue, or with `--title` on work that has none: the machine's fleet.toml (`agent-fleet init`), or the project's own `.agent-fleet/fleet.toml`, picks the profile
    /// and host, the host agent runs it (worktree, env scrub, agent start, the brief) and
    /// answers `spawn.result`. Follows the hub until the result arrives (10 min). A refusal for
    /// the host's load or disk is queued, not lost: this host starts it once the limits allow.
    Spawn {
        /// `<owner/repo>#<issue>`, or `<owner/repo>` with `--title`
        target: String,
        /// What the work is, for a target with no issue: the task's title and `@@TITLE@@`.
        #[arg(long)]
        title: Option<String>,
        /// Extra context for the rules and the `@@SCOPE@@` token.
        #[arg(long)]
        scope: Option<String>,
        /// The agent's name [default: the profile's prefix + the issue number, or the title's words].
        #[arg(long)]
        name: Option<String>,
        /// The new worktree's branch [default: the name].
        #[arg(long, conflicts_with = "in_place")]
        branch: Option<String>,
        /// Run in the host's own checkout of the repo: no worktree, no branch. Retire closes the
        /// pane and never touches the checkout.
        #[arg(long)]
        in_place: bool,
        /// Send this file as the brief, as written, instead of rendering `.agent-fleet/brief.md`.
        #[arg(long)]
        brief: Option<PathBuf>,
        /// Skip the rules and use this profile.
        #[arg(long)]
        profile: Option<String>,
        /// Spawn on this host [default: the rule's, else this machine].
        #[arg(long)]
        host: Option<String>,
        /// The agent.role level [default: the rule's, else implementer].
        #[arg(long, value_parser = parse_level)]
        level: Option<Level>,
        /// How long the task is expected to stay open (`30m`, `2h`, `1d`) before `SLOW` rings.
        #[arg(long, value_parser = parse_expect)]
        expect: Option<i64>,
        /// An extra brief token, `KEY=VALUE`. Repeatable.
        #[arg(long = "set", value_parser = parse_set)]
        set: Vec<(String, String)>,
        /// Print the decision and the rendered brief; write nothing.
        #[arg(long)]
        dry_run: bool,
        /// Write `spawn.requested` and return without waiting for the result.
        #[arg(long)]
        no_wait: bool,
        /// Fail (exit 75) instead of queueing a spawn refused because the host is over its load,
        /// disk, memory or swap limit. Without it the refusal is queued: this host retries it
        /// until the limits allow, for up to 2 h, then tells you.
        #[arg(long)]
        no_queue: bool,
        /// The `spawn.queued` this request retries (`re` = its id): the host's own queue retry
        /// sets it, nothing else may.
        #[arg(long, hide = true, value_name = "ID")]
        queued: Option<String>,
    },
    /// Take a queued spawn out of the queue (`agent-fleet ps` lists them): only its requester.
    Unqueue {
        /// The `spawn.queued` event id.
        id: String,
    },
    /// Hand an agent's issue, branch and existing worktree to a new agent of `--to`
    /// (default: its profile's fallback), then close the replaced agent's pane and workspace.
    Handoff {
        /// The agent: a name or full id with a spawn record.
        agent: String,
        /// The profile to hand to.
        #[arg(long = "to")]
        to: Option<String>,
        /// Added to the handoff note.
        #[arg(long)]
        note: Option<String>,
    },
    /// Close a spawned agent and retire its worktree, locked: real uncommitted changes stop the
    /// retire and are shown to you and the agent's lead until `--decide` says delete, keep, or
    /// stash (a patch first). fleet.toml's `retire` hook removes the tree, else `git worktree remove`
    /// (ignored files such as `target/` go with it). Run it on any host: from another host it asks the agent's host (through the hub) to run it there.
    /// `--worktree <path>` instead retires a linked worktree by path, on this host — one a spawn's
    /// record or the marker spawn left in its git dir proves the fleet made. A live pane the hub
    /// has no agent for must be closed by hand first. A domain-lead or root-coordinator is a
    /// standing lead and is refused unless `--replace-lead <reason>` replaces it.
    Retire {
        /// The agent: a name or full id with a spawn record.
        #[arg(required_unless_present = "worktree", conflicts_with = "worktree")]
        agent: Option<String>,
        /// A worktree to retire by path instead — an agent name needs a record to follow.
        /// The tree still has to prove the fleet made it: a spawn's record, or the marker a
        /// spawn left in its git admin dir.
        #[arg(long)]
        worktree: Option<String>,
        /// What to do with real uncommitted changes: delete, keep, or stash.
        #[arg(long)]
        decide: Option<retire::Decide>,
        /// Replace a standing lead (domain-lead or root-coordinator); the reason is logged.
        #[arg(long, value_name = "REASON", conflicts_with = "worktree")]
        replace_lead: Option<String>,
    },
    /// Re-register a live herdr pane as the named agent the hub lost (its name was dropped when
    /// it restarted in the pane). Run in a herdr pane of the same session. Refuses a pane another
    /// agent holds and a name already up in another pane.
    Adopt {
        /// The herdr pane id, e.g. `w1:p1`.
        pane: String,
        /// The agent's name.
        name: String,
    },
    /// Give a PR's verdict: writes `review.verdict` — the only evidence `merge` reads — and,
    /// only when the fold keeps it, posts the `VERDICT:` comment as the human-readable trail.
    /// The fold counts it when the writer is the reviewer the host spawned for the PR at this
    /// sha, or a lead or root; the PR's own implementer's verdict is refused, naming its
    /// writer, while a CHANGES is a veto anyone may write. In a herdr pane the writer is the
    /// pane's agent; a `--as` that disagrees is refused.
    Verdict {
        /// `<owner/repo>#<pr>`.
        target: String,
        /// `READY` or `CHANGES`.
        verdict: String,
        /// The reviewed head's full sha (40 hex digits).
        sha: String,
    },
    /// Record the independent reviewer's posted review: the durable `review.posted` evidence
    /// `merge` reads. The reviewer still posts its findings on the PR as the human-readable
    /// trail; this event is what the fold keeps. Only the reviewer the lifecycle names for the
    /// PR at this sha counts.
    ReviewPosted {
        /// `<owner/repo>#<pr>`.
        target: String,
        /// The reviewed head's full sha (40 hex digits).
        sha: String,
        /// The findings count the review comment's last line carries.
        findings: u64,
    },
    /// Merge an approved PR: only when the PR lifecycle keeps a `review.verdict` READY at the
    /// head sha (a READY at an ancestor sha carries across clean merges of the base) written by
    /// the PR's reviewer, a lead or a root — never by the PR's own implementer — its head is
    /// still `sha`, a due independent reviewer has written `review.posted` (unless
    /// `--skip-review <reason>` overrides), no submodule pin moves backwards, and the
    /// repository's gate (`[merge] gate` in the base branch's fleet.toml) or else its required
    /// checks pass (a required check cancelled before any step of its job ran is re-run once per
    /// merge); then `gh pr merge --squash --match-head-commit`, never `--admin`. `[merge] host`
    /// names the host it runs on, asked through the hub.
    Merge {
        /// `<owner/repo>#<pr>`.
        target: String,
        /// The approved head sha (7 to 40 hex digits).
        sha: String,
        /// Let a submodule pin move backwards, with the reason printed.
        #[arg(long, value_name = "REASON")]
        allow_pin_rewind: Option<String>,
        /// Merge without a due independent review, with the reason printed, posted and logged.
        #[arg(long, value_name = "REASON")]
        skip_review: Option<String>,
    },
    /// Ring an agent's doorbell: `[agent-fleet <from>→<to>] TYPE ref: text (event <id>; ack: agent-fleet read)`.
    Tell {
        /// An agent that is up (full id or short name), or `coordinator`: the root coordinator,
        /// whoever holds the role when the message is delivered.
        agent: String,
        #[arg(value_name = "TYPE")]
        kind: String,
        #[arg(value_name = "REF")]
        reference: String,
        #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
        text: Vec<String>,
        /// Send a DONE, MERGED, READY or REPORT past unread tells (emergency; the text records it).
        /// Put it before the text: after it, it is part of the text.
        #[arg(long)]
        force: bool,
    },
    /// Tell an audience: exactly one of `--all`, `--repo`, `--holders` (with `--host` to narrow it),
    /// `--host` or `--leads`. Only the root coordinator and domain leads send it; from any other
    /// agent it goes to its lead as one `ASK` carrying the audience, type and text.
    Broadcast {
        #[arg(long, conflicts_with_all = ["repo", "holders", "host", "leads"])]
        all: bool,
        /// Every agent of this `owner/repo`.
        #[arg(long, value_name = "OWNER/REPO", conflicts_with = "holders")]
        repo: Option<String>,
        /// The holders and waiters of this resource (a lock the hosts watch).
        #[arg(long, value_name = "RESOURCE")]
        holders: Option<String>,
        /// Every agent on this host; with `--holders`, only that host's resource.
        #[arg(long, value_name = "HOST")]
        host: Option<String>,
        /// The root coordinator and the domain and implementation leads that are up.
        #[arg(long, conflicts_with_all = ["all", "repo", "holders", "host"])]
        leads: bool,
        #[arg(value_name = "TYPE")]
        kind: String,
        #[arg(value_name = "REF")]
        reference: String,
        #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
        text: Vec<String>,
    },
    /// Read your own tells: every one sent to you (or to a role you hold) not read yet, delivered
    /// or not, oldest first with its original sender and time; each is then acked (`msg.read`),
    /// so it stops being rung again. Run it at every turn start.
    Read,
    /// Your tells and where each is: `sent` (waiting for a ring), `unread <age>` (delivered, not
    /// read yet), `read`, `dead-lettered` or `dropped`.
    Sent,
    /// Slow work now: per lead the five open tasks furthest past their expected time, the
    /// blocked chains and the open asks. The root gets the same text once a day as `DIGEST`.
    Digest,
    /// Scorecard per routing profile (or agent program): speed, quality and predictability,
    /// computed from the events the hub already logs. `--log` prints the fleet's own vitals
    /// instead: doorbell latency and loss, event lag, host and hub load.
    Stats {
        /// Window back from now: `90s`, `30m`, `24h`, `7d`. Default `14d` (`24h` with `--log`).
        #[arg(long, value_parser = parse_window)]
        since: Option<i64>,
        /// One row per routing profile, or per agent program.
        #[arg(long, value_enum, default_value = "profile")]
        by: scorecard::By,
        /// Fleet vitals instead of the scorecard.
        #[arg(long)]
        log: bool,
        #[arg(long)]
        json: bool,
    },
    /// What the log says of a process on this host: `hung`, `orphan`, `waiting` (in a lock's
    /// queue), `no report` (not hung, or not watched), or `gone`.
    Proc { pid: u32 },
    /// What needs a look: stale, hung or heavy agents, duplicate work, forgotten worktrees,
    /// unpushed commits.
    Doctor {
        #[arg(long)]
        json: bool,
        /// Close each `orphan-pr` a newer merged PR supersedes (comment, branch kept) and tell the
        /// root coordinator about the others (not again while its last tell is pending).
        #[arg(long)]
        apply: bool,
    },
    /// Load-test a throwaway in-process hub: post latency, throughput, follower lag, 409 races.
    Bench {
        #[arg(long, default_value_t = 1000)]
        events: usize,
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
    },
    /// The folded state.
    State {
        #[arg(long, required = true)]
        json: bool,
    },
    /// The board in the browser (live, every status), or with --text here.
    Ui {
        /// Print the board here instead of opening it in the browser.
        #[arg(long)]
        text: bool,
        /// Print the board's address instead of opening it (the token is not in it).
        #[arg(long, conflicts_with = "text")]
        url: bool,
    },
}

impl tui::Fleet for Ctx {
    async fn snapshot(&self) -> Result<(State, Option<String>)> {
        self.snapshot_state().await
    }

    async fn task(&self, task: &str, body: Known, attempt: Option<String>) -> Result<String> {
        self.ownership_write(task, body, attempt).await
    }

    async fn tell(&self, agent: &str, text: &str) -> Result<String> {
        let body = MsgSent {
            to: agent.to_string(),
            kind: "NOTE".into(),
            reference: "tui".into(),
            text: text.to_string(),
            closes: Vec::new(),
            group: None,
        };
        self.write(Envelope::new(
            self.me().await?,
            &self.cli.project,
            Known::MsgSent(body),
        ))
        .await
    }

    async fn answer(&self, ask: &str, text: &str, approve: bool) -> Result<String> {
        self.client()?.answer(ask, text, approve).await
    }

    fn cli(&self) -> Vec<String> {
        // After a self-update the running binary's file is replaced: run the new one.
        let exe = std::env::current_exe().map_or_else(
            |_| "agent-fleet".to_string(),
            |p| {
                p.to_string_lossy()
                    .trim_end_matches(" (deleted)")
                    .to_string()
            },
        );
        let c = &self.cli;
        let mut v = vec![
            exe,
            "--instance".into(),
            c.instance.clone(),
            "--project".into(),
            c.project.clone(),
        ];
        for (flag, val) in [
            ("--hub", c.hub.clone()),
            (
                "--token-file",
                c.token_file.as_ref().map(|p| p.display().to_string()),
            ),
            ("--as", c.me.clone()),
            ("--host-name", c.host_name.clone()),
        ] {
            if let Some(val) = val {
                v.extend([flag.to_string(), val]);
            }
        }
        v
    }

    fn instance(&self) -> &str {
        &self.cli.instance
    }

    fn hub(&self) -> String {
        self.cli.hub.clone().unwrap_or_else(|| self.paths.hub_url())
    }

    fn host(&self) -> String {
        self.host_name()
    }
}

fn read_token(ctx: &Ctx) -> Result<String> {
    let file = ctx
        .cli
        .token_file
        .clone()
        .unwrap_or_else(|| ctx.paths.token());
    client::read_token(&file)
}

/// Opens the hub's board in the default browser, signed in: the token rides in the URL fragment,
/// which the browser never sends to a server, and the page drops it from the address bar.
fn open_board(hub: &str, token: &str) -> Result<()> {
    // `$BROWSER` (a command, maybe with arguments) wins, as for any Unix tool that opens a page.
    let default = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    let browser = std::env::var("BROWSER").unwrap_or_default();
    let mut words = browser.split_whitespace();
    let opener = words.next().unwrap_or(default).to_string();
    let url = format!("{hub}/#token={token}");
    let status = std::process::Command::new(&opener)
        .args(words)
        .arg(&url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
    match status {
        Ok(s) if s.success() => {
            println!("opened {hub}/ in the browser");
            Ok(())
        }
        _ => bail!(
            "could not run {opener}; open {hub}/ yourself and paste the token from the token file"
        ),
    }
}

fn parse_expect(s: &str) -> Result<i64, String> {
    let n = parse_window(s)?;
    (n > 0)
        .then_some(n)
        .ok_or_else(|| format!("not a positive duration: {s}"))
}

fn parse_window(s: &str) -> Result<i64, String> {
    let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: i64 = n.parse().map_err(|_| format!("not a window: {s}"))?;
    match unit {
        "" | "s" => Ok(n),
        "m" => Ok(n * 60),
        "h" => Ok(n * 3600),
        "d" => Ok(n * 86400),
        _ => Err(format!("unknown unit in {s}; use s, m, h or d")),
    }
}

#[derive(Subcommand)]
enum ApiCmd {
    /// Print the JSON Schema of events and state.
    Schema,
}

#[derive(Subcommand)]
enum CoordinatorCmd {
    /// Hand the root-coordinator role to a fresh session in this herdr pane, under the same
    /// name, so its role and unread tells carry over. Run it as the coordinator, after writing
    /// the handover (open asks, in-flight work, decisions pending, standing leads) to
    /// `coordinator-handover.md` in the config dir. Then end the turn: once this session is
    /// idle it gets `/exit`, and a new one starts in the pane with the coordinator prompt plus
    /// the handover. The swap's progress goes to `coordinator-rotate.log` beside it.
    Rotate {
        /// The detached second half: the pane to swap the session in.
        #[arg(long, hide = true, value_name = "PANE")]
        finish: Option<String>,
    },
    /// Snapshot host pressure, quota exhaustion, probes and open PRs; tell the coordinator only
    /// when the snapshot changed. This is the cheap script a scheduler runs instead of a model turn.
    Tick {
        /// Print the diff; write no snapshot and send no tell.
        #[arg(long)]
        dry_run: bool,
        /// Store this snapshot as the baseline without waking the coordinator.
        #[arg(long, conflicts_with = "dry_run")]
        baseline: bool,
    },
}

#[derive(Subcommand)]
enum RepoCmd {
    /// Record `<dir>`'s checkout (default: the one holding the current directory) as
    /// `<owner/repo>`'s. Refuses a directory outside a git checkout and a checkout whose
    /// `origin` remote is another repository. Lists the checkout's Claude and Codex skills that
    /// drive terminals (herdr, tmux, cmux).
    Add {
        /// `owner/repo`.
        repo: String,
        dir: Option<PathBuf>,
    },
    /// The connected repositories and their checkouts.
    Ls,
    /// Disconnect a repository; its checkout is left alone.
    Rm { repo: String },
}

#[derive(Subcommand)]
enum TaskCmd {
    /// Create a task if new and assign it. Refused (409) if someone holds it; never spooled.
    /// `--queued` only records it, with no owner, as work that waits its turn; `--after`
    /// records what it waits on (`dep add`), so the fleet can ring the root when the chain stalls.
    Add {
        task: String,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        url: Option<String>,
        /// Assignee [default: you].
        #[arg(long, conflicts_with = "queued")]
        to: Option<String>,
        #[arg(long)]
        lead: Option<String>,
        /// Record the task with no owner: planned work, not started.
        #[arg(long)]
        queued: bool,
        /// A task this one waits on; repeat for several.
        #[arg(long, value_name = "TASK")]
        after: Vec<String>,
    },
    /// Finish a task: completed, or with --failed failed. Frees it for a new claim.
    Done {
        task: String,
        #[arg(long)]
        failed: bool,
    },
    /// Cancel a task, with --release only give it up, or with --orphaned cancel every open
    /// task whose owner is gone or which is ownerless past submitted.
    Rm {
        #[arg(required_unless_present = "orphaned", conflicts_with = "orphaned")]
        task: Option<String>,
        #[arg(long)]
        release: bool,
        #[arg(long, conflicts_with = "release")]
        orphaned: bool,
    },
    Ls {
        /// Include completed, failed and canceled tasks.
        #[arg(long)]
        all: bool,
    },
    Show {
        task: String,
    },
}

#[derive(Subcommand)]
enum AskCmd {
    /// The open asks: id, age, task, asker and the head of each question.
    Ls,
    /// Withdraw an open ask that went stale, without answering it — it decides nothing, so
    /// the asker, an agent on its lead chain or the root coordinator may; the hub refuses
    /// anyone else and an ask already answered or withdrawn. <ask> is the `ask.raised` id,
    /// or a task with exactly one open ask.
    Withdraw {
        ask: String,
        /// Why the ask no longer needs an answer.
        #[arg(long)]
        reason: String,
    },
}

#[derive(Subcommand)]
enum HookCmd {
    /// PreToolUse hook for Claude Code and Devin CLI: reads the tool call on stdin and refuses
    /// (exit 2) a shell command that runs a raw kill, pkill or killall, starts an agent outside
    /// herdr, or types into another agent's herdr pane (use `agent-fleet tell`).
    Bash,
    /// Claude Code status-line command: records the `rate_limits` it is fed for the host to
    /// publish as `agent.quota`, then runs an optional wrapped command on the same stdin and
    /// passes its stdout through. Always exits 0.
    Statusline {
        /// The status line to wrap, as `-- <cmd> <args>…`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        cmd: Vec<String>,
    },
    /// Harness hook (Claude Code `StopFailure`/`Notification`/`PreCompact`/`Stop`/
    /// `UserPromptSubmit`, and any harness whose payload matches): maps the hook JSON on
    /// stdin to an `agent.signal` event and writes it. Never fails; outside herdr it exits 0.
    Signal {
        /// Ignored: a hook exits 0 on any error, argument errors included.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// PostToolUse hook for Claude Code and Devin CLI: hands the agent the tells its host left in
    /// its pane's mailbox while it was busy (`additionalContext`). Always exits 0.
    Mail {
        /// Ignored: a hook exits 0 on any error, argument errors included.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// PostToolUse hook for Claude Code: when the agent has unread tells, prints them and marks them read, so a tell sent during a
    /// long turn arrives at the next tool call. Silent with none. Always exits 0.
    Unread {
        /// Ignored: a hook exits 0 on any error, argument errors included.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ResourceCmd {
    /// At most --max worktrees hold any of <resources> at once; `doctor` flags a breach.
    Limit {
        name: String,
        #[arg(required = true)]
        resources: Vec<String>,
        #[arg(long, default_value_t = 1)]
        max: u32,
        /// Expiry: `HH:MM` today, local time, or an RFC 3339 timestamp.
        #[arg(long, value_parser = parse_until)]
        until: Option<DateTime<Utc>>,
        /// [default: this machine]
        #[arg(long)]
        host: Option<String>,
    },
    /// Remove a rule.
    Unlimit {
        name: String,
        #[arg(long)]
        host: Option<String>,
    },
}

fn parse_until(s: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Ok(t.with_timezone(&Utc));
    }
    let t = chrono::NaiveTime::parse_from_str(s, "%H:%M")
        .map_err(|_| format!("not HH:MM or RFC 3339: {s}"))?;
    chrono::Local::now()
        .date_naive()
        .and_time(t)
        .and_local_timezone(chrono::Local)
        .earliest()
        .map(|t| t.with_timezone(&Utc))
        .ok_or_else(|| format!("{s} does not exist today"))
}

fn parse_level(s: &str) -> Result<Level, String> {
    serde_json::from_value(json!(s)).map_err(|_| {
        format!(
            "not a level: {s} (root-coordinator, domain-lead, implementation-lead, implementer)"
        )
    })
}

fn parse_lock(s: &str) -> Result<(String, PathBuf), String> {
    match s.split_once('=') {
        Some((name, dir)) if !name.is_empty() && !dir.is_empty() => {
            Ok((name.to_string(), PathBuf::from(dir)))
        }
        _ => Err(format!("not <name>=<dir>: {s}")),
    }
}

/// `owner/repo` exactly: one slash, two non-empty parts, not a path.
fn is_repo_slug(s: &str) -> bool {
    !s.starts_with('/') && s.split('/').count() == 2 && s.split('/').all(|p| !p.is_empty())
}

/// `<owner/repo>=<checkout>` (watched and spawnable) or a bare `<dir>` (watched only). An `=`
/// whose left side is not `owner/repo` is part of the path.
fn parse_repo(s: &str) -> Result<(Option<String>, PathBuf), String> {
    match s.split_once('=') {
        Some((slug, dir)) if is_repo_slug(slug) && !dir.is_empty() => {
            Ok((Some(slug.to_string()), PathBuf::from(dir)))
        }
        _ if !s.is_empty() => Ok((None, PathBuf::from(s))),
        _ => Err(format!("not <owner/repo>=<dir> or <dir>: {s}")),
    }
}

fn parse_set(s: &str) -> Result<(String, String), String> {
    let Some((k, v)) = s.split_once('=') else {
        return Err(format!("not KEY=VALUE: {s}"));
    };
    if k.is_empty()
        || !k
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(format!("brief keys are A-Z, 0-9 and _: {k}"));
    }
    Ok((k.to_string(), v.to_string()))
}

#[derive(Subcommand)]
enum DepCmd {
    Add { task: String, on: String },
    Rm { task: String, on: String },
}

fn short(id: &str) -> &str {
    id.rsplit('/').next().unwrap_or(id)
}

fn host_name(cli: &Cli) -> String {
    cli.host_name.clone().unwrap_or_else(|| {
        rustix::system::uname()
            .nodename()
            .to_string_lossy()
            .into_owned()
    })
}

struct Ctx {
    cli: Cli,
    paths: Paths,
}

impl Ctx {
    fn host_name(&self) -> String {
        host_name(&self.cli)
    }

    fn client(&self) -> Result<Client> {
        let token_file = self
            .cli
            .token_file
            .clone()
            .unwrap_or_else(|| self.paths.token());
        Ok(Client::new(
            &self.cli.hub.clone().unwrap_or_else(|| self.paths.hub_url()),
            client::read_token(&token_file)?,
            self.paths.spool(),
        ))
    }

    /// `task:<project>/<n>`; a bare name is put in the current project.
    fn task_id(&self, t: &str) -> String {
        if t.starts_with("task:") {
            t.to_string()
        } else {
            format!("task:{}/{t}", self.cli.project)
        }
    }

    fn project_of(&self, task: &str) -> String {
        task.strip_prefix("task:")
            .and_then(|t| t.split_once('/'))
            .map_or(self.cli.project.clone(), |(p, _)| p.to_string())
    }

    async fn me(&self) -> Result<Actor> {
        if let Some(id) = &self.cli.me {
            return Ok(Actor {
                kind: ActorKind::Agent,
                id: id.clone(),
            });
        }
        self.pane_agent().await
    }

    /// The agent this herdr pane holds, answered by herdr itself.
    async fn pane_agent(&self) -> Result<Actor> {
        if let (Ok("1"), Ok(pane), Ok(session), Ok(sock)) = (
            std::env::var("HERDR_ENV").as_deref(),
            std::env::var("HERDR_PANE_ID"),
            std::env::var("HERDR_SESSION"),
            std::env::var("HERDR_SOCKET_PATH"),
        ) {
            // The pane id stands in only for an agent herdr knows to be unnamed, as `agent-fleet host`
            // does; a failed lookup must not quietly give this agent a second identity.
            let got = host::herdr_call(sock.as_ref(), "agent.get", json!({ "target": pane }))
                .await
                .map_err(|err| {
                    anyhow::anyhow!(
                        "could not ask herdr which agent this pane holds ({err:#}); pass --as or set AGENT_FLEET_AGENT"
                    )
                })?;
            let name = got["agent"]["name"].as_str().map_or(pane, str::to_string);
            return Ok(Actor {
                kind: ActorKind::Agent,
                id: format!("agent:{}/{session}/{name}", self.host_name()),
            });
        }
        bail!("who is writing? pass --as agent:<host>/<session>/<name> or set AGENT_FLEET_AGENT")
    }

    /// Who a PR evidence command writes as. The hub does not authenticate the writer per agent,
    /// so in a herdr pane it pins the pane's own agent — a `--as` or `AGENT_FLEET_AGENT`
    /// that disagrees is refused rather than let an agent write in another's name.
    async fn pane_pinned_me(&self) -> Result<Actor> {
        let in_pane = matches!(std::env::var("HERDR_ENV").as_deref(), Ok("1"))
            && std::env::var("HERDR_PANE_ID").is_ok()
            && std::env::var("HERDR_SESSION").is_ok()
            && std::env::var("HERDR_SOCKET_PATH").is_ok();
        if !in_pane {
            return self.me().await;
        }
        let pane = self.pane_agent().await?;
        if let Some(id) = &self.cli.me
            && id != &pane.id
        {
            bail!("--as {id} disagrees with this pane's agent {}", pane.id);
        }
        Ok(pane)
    }

    /// The hub's state, or the local replica's when the hub is unreachable.
    async fn state(&self) -> Result<State> {
        let (s, note) = self.snapshot_state().await?;
        if let Some(note) = note {
            eprintln!("agent-fleet: {note}");
        }
        Ok(s)
    }

    /// The hub's state, or the local replica's with a note saying so when the hub is unreachable.
    async fn snapshot_state(&self) -> Result<(State, Option<String>)> {
        let unreachable = |err: &anyhow::Error| {
            err.downcast_ref::<reqwest::Error>()
                .is_some_and(|e| e.is_connect() || e.is_timeout())
        };
        match self.client()?.state().await {
            Ok(s) => Ok((s, None)),
            // Only an unreachable hub falls back; a 401 or a 500 is a problem to see, not hide.
            Err(err) if unreachable(&err) && self.paths.replica().exists() => {
                let s = State::fold(&Store::open(&self.paths.replica())?.all()?);
                let age = s
                    .last
                    .as_deref()
                    .and_then(|id| ulid::Ulid::from_string(id).ok())
                    .map(|u| ui::ago(Utc::now(), chrono::DateTime::<Utc>::from(u.datetime())))
                    .unwrap_or_else(|| "?".into());
                let note = format!("hub unreachable ({err}); local replica, last event {age} ago");
                Ok((s, Some(note)))
            }
            Err(err) => Err(err),
        }
    }

    /// The hub's event log, or the local replica's when the hub is unreachable.
    async fn events(&self) -> Result<Vec<Event>> {
        let unreachable = |err: &anyhow::Error| {
            err.downcast_ref::<reqwest::Error>()
                .is_some_and(|e| e.is_connect() || e.is_timeout())
        };
        match self.client()?.all_events().await {
            Ok(events) => Ok(events),
            Err(err) if unreachable(&err) && self.paths.replica().exists() => {
                Ok(Store::open(&self.paths.replica())?.all()?)
            }
            Err(err) => Err(err),
        }
    }

    /// A full agent id from a short name, among the agents that are up.
    async fn resolve_agent(&self, name: &str) -> Result<String> {
        // A pane id (`w1:p2`) has a colon too; only `agent:` makes a full id.
        if name.starts_with("agent:") {
            return Ok(name.to_string());
        }
        up_named(&self.state().await?, name)
    }

    /// `me`, a full `agent:` id, or the short name of an agent that is up. A role can be
    /// declared before an agent's first `agent.up`, so a name that is not up is an error that
    /// asks for the full id.
    async fn role_agent(&self, name: &str) -> Result<String> {
        if name == "me" {
            return Ok(self.me().await?.id);
        }
        self.resolve_agent(name).await.map_err(|err| {
            if err.to_string().starts_with("no agent named") {
                anyhow::anyhow!(
                    "{err:#}; pass the full id (agent:<host>/<session>/<name>) to declare a role before the agent's first agent.up"
                )
            } else {
                err
            }
        })
    }

    async fn write(&self, e: Envelope<Known>) -> Result<String> {
        let (ty, id) = (e.body.type_name(), e.id.clone());
        match self.client()?.write(&e).await? {
            Sent::Accepted { duplicate: false } => println!("{ty} {id}"),
            Sent::Accepted { duplicate: true } => println!("{ty} {id} (already in the log)"),
            Sent::Spooled(why) => {
                println!("{ty} {id} spooled ({why}); replays on the next write")
            }
        }
        Ok(id)
    }

    async fn task_event(&self, task: &str, body: Known) -> Result<String> {
        if matches!(body, Known::TaskUnassigned(_) | Known::TaskState(_)) {
            // Ownership writes are decided against the hub's present, never against a replica
            // that may predate a reclaim: a spooled `done` whose attempt no longer fits would be
            // rejected later, after the agent had already been told it was queued.
            let s = self.client()?.state().await.map_err(|err| {
                anyhow::anyhow!(
                    "could not read the hub's current state ({err:#}); the ownership write is refused, not spooled"
                )
            })?;
            let task = self.task_id(task);
            let attempt = s
                .tasks
                .get(&task)
                .and_then(|t| t.attempt())
                .map(String::from);
            return self.ownership_write(&task, body, attempt).await;
        }
        let task = self.task_id(task);
        let e = Envelope::new(self.me().await?, self.project_of(&task), body).task(&task);
        self.write(e).await
    }

    /// An ownership write that names `attempt`, the attempt its writer decided on, and is sent
    /// to the hub or not at all: the hub refuses it once a newer claim has replaced that attempt.
    async fn ownership_write(
        &self,
        task: &str,
        body: Known,
        attempt: Option<String>,
    ) -> Result<String> {
        let task = self.task_id(task);
        let mut e = Envelope::new(self.me().await?, self.project_of(&task), body).task(&task);
        if let Some(attempt) = attempt {
            e = e.re(attempt);
        }
        let (ty, id) = (e.body.type_name(), e.id.clone());
        self.client()?.write_unspooled(&e).await?;
        println!("{ty} {id}");
        Ok(id)
    }

    /// The `ask.raised` id `ask` names: the id itself, or a task with exactly one open ask —
    /// several get listed with their questions so the caller can pick one.
    async fn ask_id(&self, ask: &str) -> Result<String> {
        let s = self.state().await?;
        if s.asks.contains_key(ask) {
            return Ok(ask.to_string());
        }
        if s.answers.contains_key(ask) {
            bail!("{ask} is already answered");
        }
        if s.withdrawn.contains_key(ask) {
            bail!("{ask} is already withdrawn");
        }
        let task = self.task_id(ask);
        let open: Vec<(&String, &crate::state::Ask)> = s
            .asks
            .iter()
            .filter(|(_, a)| a.task.as_deref() == Some(task.as_str()))
            .collect();
        match open.as_slice() {
            [(id, _)] => Ok((*id).clone()),
            [] => bail!("no open ask {ask}"),
            _ => {
                let list = open
                    .iter()
                    .map(|(id, a)| format!("  {id}  {}", a.question.lines().next().unwrap_or("")))
                    .collect::<Vec<_>>()
                    .join("\n");
                bail!("several open asks on {task}; pass the id:\n{list}")
            }
        }
    }
}

/// Whether the waiting spawn CLI may still assign `task` for a host older than #376. A finished
/// task is not unowned work: assigning it would be an unintended reclaim.
fn spawn_fallback_may_assign(state: Option<&State>, task: &str) -> bool {
    state.is_some_and(|s| {
        s.tasks
            .get(task)
            .is_none_or(|t| !t.state().is_terminal() && t.owner().is_none())
    })
}

/// The one-shot backlog sweep: cancel every open task with no live owner and resolve the
/// blockers open on those tasks, through the existing event types.
/// `task add --after`: one `task.dep.added` per task not already recorded, written only once
/// the task is the writer's to shape (assigned to it, or queued with no owner).
async fn add_deps(
    ctx: &Ctx,
    client: &Client,
    me: &Actor,
    project: &str,
    task: &str,
    known: &State,
    after: &[String],
) -> Result<()> {
    for on in after {
        let on = ctx.task_id(on);
        if known
            .tasks
            .get(task)
            .is_some_and(|t| t.blocked_by.contains(&on))
        {
            continue;
        }
        let dep = Envelope::new(me.clone(), project, Known::DepAdded(Dep { on: on.clone() }));
        client.write(&dep.task(task)).await?;
        println!("{task} waits on {on}");
    }
    Ok(())
}

async fn sweep_orphaned_tasks(ctx: &Ctx) -> Result<()> {
    // A bulk cancel must not be chosen from a stale replica and then spooled.
    let client = ctx.client()?;
    let flushed = client.flush_spool().await?;
    if flushed.left > 0 {
        bail!(
            "{} earlier writes are still spooled ({}); not sweeping from a state they have not reached",
            flushed.left,
            flushed
                .stuck
                .unwrap_or_else(|| "another process is replaying".into())
        );
    }
    let state = client
        .state()
        .await
        .context("read the hub's state for the orphan sweep")?;
    let tasks: Vec<String> = state
        .orphaned_tasks()
        .iter()
        .map(|t| (*t).to_string())
        .collect();
    if tasks.is_empty() {
        println!("no orphaned open tasks");
        return Ok(());
    }
    let me = ctx.me().await?;
    let mut resolved = 0usize;
    let mut canceled = 0usize;
    let mut failed: Vec<String> = Vec::new();
    for task in &tasks {
        let project = ctx.project_of(task);
        // Resolve first: a crash before the cancel leaves the task in the next sweep's list.
        // Releasing before the cancel gives the close its retired reason, and is retry-safe
        // because a swept task is past `submitted` or its owner was already gone.
        let blockers: Vec<String> = state
            .blockers
            .iter()
            .filter(|(_, b)| b.task.as_deref() == Some(task))
            .map(|(id, _)| id.clone())
            .collect();
        let mut refusal = None;
        for blocker in blockers {
            let resolve = Envelope::new(
                me.clone(),
                project.clone(),
                Known::BlockerResolved(BlockerResolved {
                    note: Some("orphaned task canceled".into()),
                }),
            )
            .re(blocker);
            if let Err(err) = client.write_unspooled(&resolve).await {
                refusal = Some(format!("{task}: {err:#}"));
                break;
            }
            resolved += 1;
        }
        let attempt = state.tasks.get(task).and_then(|t| t.attempt());
        if refusal.is_none() {
            let mut release = Envelope::new(
                me.clone(),
                project.clone(),
                Known::TaskUnassigned(TaskUnassigned {
                    reason: Some("retired".into()),
                }),
            )
            .task(task.clone());
            if let Some(attempt) = attempt {
                release = release.re(attempt);
            }
            if let Err(err) = client.write_unspooled(&release).await {
                refusal = Some(format!("{task}: {err:#}"));
            }
        }
        if refusal.is_none() {
            let mut cancel = Envelope::new(
                me.clone(),
                project.clone(),
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Canceled,
                }),
            )
            .task(task.clone());
            if let Some(attempt) = attempt {
                cancel = cancel.re(attempt);
            }
            if let Err(err) = client.write_unspooled(&cancel).await {
                refusal = Some(format!("{task}: {err:#}"));
            }
        }
        match refusal {
            Some(why) => failed.push(why),
            None => canceled += 1,
        }
    }
    println!("canceled {canceled} orphaned open tasks, resolved {resolved} open blockers");
    if !failed.is_empty() {
        bail!(
            "orphan sweep could not write {} task(s): {}",
            failed.len(),
            failed.join("; ")
        );
    }
    Ok(())
}

/// `tui --all` refuses what pins one hub, token, data or config dir (`pinned`: the env vars for
/// the last two): each instance uses its own, and a command the screen runs would inherit them and
/// go to the wrong instance.
fn refuse_pinned(cli: &Cli, pinned: bool) -> Result<()> {
    if cli.hub.is_some() || cli.token_file.is_some() || pinned {
        bail!(
            "tui --all reads each instance's own hub, token and config: unset --hub/AGENT_FLEET_HUB, --token-file/AGENT_FLEET_TOKEN_FILE, AGENT_FLEET_HOME and AGENT_FLEET_CONFIG_DIR"
        );
    }
    Ok(())
}

/// `tui --all`: a context for each instance under `base`, each with its own data dir, so its own
/// hub, token and replica, and the command line's other flags.
fn every_instance(matches: &clap::ArgMatches, base: &std::path::Path) -> Result<Vec<Ctx>> {
    Paths::instances_in(base)
        .into_iter()
        .map(|(name, _)| {
            let mut cli = Cli::from_arg_matches(matches)?;
            (cli.instance, cli.hub, cli.token_file) = (name.clone(), None, None);
            let dir = client::instance_dir(base, &name);
            Ok(Ctx {
                cli,
                paths: Paths { dir },
            })
        })
        .collect()
}

/// `init` and `repo`: the instance's config dir only; no hub.
fn machine_config(cmd: &Cmd, instance: &str) -> Result<()> {
    let dir =
        spawn::machine_dir(instance).context("no user config dir; set AGENT_FLEET_CONFIG_DIR")?;
    match cmd {
        Cmd::Init => {
            let found = setup::kinds_on_path();
            for (p, wrote) in setup::init(&dir, &found)? {
                let what = if wrote { "wrote" } else { "kept the existing" };
                println!("{what} {}", p.display());
            }
            if found.is_empty() {
                println!(
                    "no agent program ({}) on PATH: every profile is in; keep the ones you use",
                    setup::KINDS.join(", ")
                );
            } else {
                println!("profiles: {}", found.join(", "));
            }
            println!(
                "\nNext:\n  1. Read the comments in fleet.toml and brief.md and adjust them.\n  \
                 2. Start the hub: agent-fleet hub\n  \
                 3. Start the host: agent-fleet host --herdr-socket <socket> --session <name>\n  \
                 4. Connect a repository: agent-fleet repo add <owner/repo> [<checkout>]"
            );
            let found = setup::terminal_skills(&setup::user_skill_dirs());
            print!("{}", setup::skills_report(&found));
        }
        Cmd::Repo {
            cmd: RepoCmd::Add { repo, dir: co },
        } => {
            let co = match co {
                Some(d) => d.clone(),
                None => std::env::current_dir()?,
            };
            let (top, changed) = setup::add(&dir, repo, &co)?;
            let what = if changed {
                "connected"
            } else {
                "already connected:"
            };
            println!("{what} {repo} {}", top.display());
            let found = setup::terminal_skills(&setup::project_skill_dirs(&top));
            print!("{}", setup::skills_report(&found));
        }
        Cmd::Coordinator { program, pane, .. } => {
            let prompt = setup::coordinator_prompt(&dir)?;
            let Some(program) = program else {
                print!("{prompt}");
                return Ok(());
            };
            let argv = setup::coordinator_argv(
                program,
                &setup::write_prompt(&dir, setup::PROMPT_FILE, &prompt)?,
                pane.as_deref().map(|p| (p, COORDINATOR)),
                setup::COORDINATOR_OPENING,
                setup::coordinator_model(&dir)?.as_deref(),
            )?;
            if setup::registered(&dir)?.is_empty() {
                eprintln!(
                    "no connected repositories yet: `agent-fleet repo add <owner/repo>` in a checkout"
                );
            }
            let Some(pane) = pane else {
                use std::os::unix::process::CommandExt;
                let err = std::process::Command::new(&argv[0]).args(&argv[1..]).exec();
                return Err(anyhow::Error::new(err).context(format!("start {}", argv[0])));
            };
            let st = std::process::Command::new(&argv[0])
                .args(&argv[1..])
                .status()
                .with_context(|| format!("start {}", argv[0]))?;
            if !st.success() {
                bail!("{} {st}", argv.join(" "));
            }
            // herdr starts it unnamed (#402): without the name its tells are signed by the pane.
            let st = std::process::Command::new("herdr")
                .args(["agent", "rename", pane, COORDINATOR])
                .status()
                .context("herdr agent rename")?;
            if !st.success() {
                bail!("started, but not named: herdr agent rename {pane} {COORDINATOR} {st}");
            }
        }
        Cmd::Repo { cmd: RepoCmd::Ls } => {
            for (repo, co) in setup::registered(&dir)? {
                let gone = if co.is_dir() { "" } else { "  (missing)" };
                println!("{repo:<30} {}{gone}", co.display());
            }
        }
        Cmd::Repo {
            cmd: RepoCmd::Rm { repo },
        } => {
            setup::rm(&dir, repo)?;
            println!("disconnected {repo}");
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// What the detached finish child proved before its rotation attempt may start.
#[derive(Debug)]
struct RotationStart {
    state: State,
    session: String,
    handover: String,
    attempt: u32,
}

/// Record the replacement incarnation unless another writer already moved the rotation. A
/// table refusal means the race is over and the next read decides; an I/O error is real.
async fn complete_replacement_incarnation(dir: &std::path::Path, session: &str) -> Result<()> {
    let event = rotate::RotationEvent::NewIncarnation {
        session: session.to_string(),
    };
    match rotate::update_rotation(dir, &event).await {
        Ok(_) => {
            rotate::mark_handover_used(dir);
            Ok(())
        }
        Err(e) if e.downcast_ref::<rotate::RotationRefused>().is_some() => Ok(()),
        Err(e) => Err(e),
    }
}

/// Herdr already seeing an agent in the rotation's pane past durable `OldGone` is the
/// replacement, even before its `agent.up` folds: the host's check, on the same recorded pane.
/// Record that success unless another writer already moved the file.
async fn complete_pane_incarnation(
    dir: &std::path::Path,
    sock: &std::path::Path,
    rotation: &rotate::Rotation,
) -> Result<bool> {
    let rotate::Rotation::Rotating {
        attempt,
        session,
        step,
        pane,
        ..
    } = rotation
    else {
        return Ok(false);
    };
    if !matches!(step, rotate::Step::OldGone | rotate::Step::Starting { .. }) {
        return Ok(false);
    }
    // Past the old session's exit an unread pane may hold the replacement: refuse rather than
    // let the caller recover the attempt as failed. The host decides it after its grace.
    match rotate::holds_agent(sock, pane).await {
        Ok(true) => {}
        Ok(false) => return Ok(false),
        Err(e) => bail!("cannot read {pane} past the old session's exit; run again: {e:#}"),
    }
    let event = rotate::RotationEvent::Finish {
        attempt: *attempt,
        session: session.clone(),
        new_session: None,
    };
    match rotate::update_rotation(dir, &event).await {
        Ok(_) => {
            rotate::mark_handover_used(dir);
            Ok(true)
        }
        Err(e) if e.downcast_ref::<rotate::RotationRefused>().is_some() => Ok(false),
        Err(e) => Err(e),
    }
}

/// Report the dead-child recovery this reader just wrote. Only the reader owns that
/// transition — the host never sees the `Rotating` state again — so it must put the failure on
/// the fleet record itself.
async fn report_recovered_rotation(
    ctx: &Ctx,
    me: &Actor,
    state: &State,
    recovered: &rotate::RecoveredRotation,
) {
    let agent = if recovered.agent.is_empty() {
        me.id.clone()
    } else {
        recovered.agent.clone()
    };
    let failed = Known::RotateFailed(event::RotateFailed {
        agent: agent.clone(),
        reason: recovered.reason.clone(),
        session: Some(recovered.session.clone()),
        attempt: Some(recovered.attempt),
        at_shell: Some(recovered.at_shell),
    });
    if let Err(w) = ctx
        .write(Envelope::new(me.clone(), &ctx.cli.project, failed))
        .await
    {
        eprintln!("agent-fleet: rotate: write the recovered rotate.failed: {w:#}");
    }
    let how = if recovered.at_shell {
        format!(
            "start it with: agent-fleet coordinator claude --pane {}",
            recovered.pane
        )
    } else {
        "inspect the rotation and start it again".into()
    };
    let text = format!(
        "coordinator rotation of {agent} attempt {} failed: {}; {how}",
        recovered.attempt, recovered.reason
    );
    for to in rotate::failure_recipients(state, recovered.at_shell) {
        let body = Known::MsgSent(MsgSent {
            to: to.clone(),
            kind: "BLOCKED".into(),
            reference: "coordinator-rotate".into(),
            text: text.clone(),
            closes: Vec::new(),
            group: None,
        });
        if let Err(w) = ctx
            .write(Envelope::new(me.clone(), &ctx.cli.project, body))
            .await
        {
            eprintln!("agent-fleet: rotate: tell {to} about the recovered rotation: {w:#}");
        }
    }
}

/// Why `me`, up in `session`, cannot start the next attempt over `current` once recovery ran:
/// the one check of both the `coordinator rotate` parent and its finish child.
fn refuse_unstartable(current: &rotate::Rotation, me: &str, session: &str) -> Result<()> {
    let attempt = current.last_attempt();
    match current {
        rotate::Rotation::Rotating {
            agent,
            pid,
            pid_started,
            started,
            ..
        } => {
            if rotate::rotation_holder_alive(*pid, *pid_started, *started) {
                bail!("rotation attempt {attempt} is already in flight");
            }
            if !(agent.is_empty() || agent == me) {
                bail!(
                    "rotation attempt {attempt} belongs to {agent}; its host must recover and report it"
                );
            }
            bail!("rotation attempt {attempt} is still owned by its finish process");
        }
        rotate::Rotation::Done {
            session: rotated, ..
        } if rotated == session => bail!(
            "rotation attempt {attempt} is done, but the fleet still sees {me} in the rotated session; run again once its new agent.up has folded"
        ),
        _ => Ok(()),
    }
}

/// The checks and the first state-write of the detached finish child. Everything here happens
/// before the attempt exists in the rotation file, so a failure has no `rotate.failed` shape:
/// the caller reports it as a tell instead.
async fn rotation_start(
    ctx: &Ctx,
    me: &Actor,
    dir: &std::path::Path,
    pane: &str,
    sock: &std::path::Path,
) -> Result<RotationStart> {
    let state = ctx.state().await?;
    rotate::refuse_unless_coordinator(&state, &me.id)?;
    let Some(session) = state.session_of(&me.id) else {
        bail!("{} is not up in the fleet state; not rotating", me.id);
    };
    let handover = rotate::read_handover(dir, std::time::SystemTime::now())?;
    let before = rotate::read_rotation(dir).await?;
    if rotate::is_replacement_incarnation(&before, &session) {
        complete_replacement_incarnation(dir, &session).await?;
    } else {
        complete_pane_incarnation(dir, sock, &before).await?;
    }
    let at_shell = rotate::pane_at_shell(sock, pane).await;
    let reportable = matches!(
        &before,
        rotate::Rotation::Rotating { agent, .. } if agent.is_empty() || agent == &me.id
    );
    if reportable && let Some(recovered) = rotate::recover_dead_rotation(dir, at_shell).await? {
        report_recovered_rotation(ctx, me, &state, &recovered).await;
    }
    let mut current = rotate::read_rotation(dir).await?;
    let stale_incarnation = match &current {
        rotate::Rotation::Nudged { session: old, .. }
        | rotate::Rotation::Failed { session: old, .. } => old != &session,
        _ => false,
    };
    if stale_incarnation {
        current = rotate::update_rotation(
            dir,
            &rotate::RotationEvent::NewIncarnation {
                session: session.clone(),
            },
        )
        .await?;
    }
    refuse_unstartable(&current, &me.id, &session)?;
    let attempt = current.last_attempt() + 1;
    let pid = std::process::id();
    let start = rotate::RotationEvent::Start {
        session: session.clone(),
        attempt,
        agent: me.id.clone(),
        pid,
        pid_started: rotate::process_started(pid),
        started: Utc::now(),
        handover: handover.clone(),
        pane: pane.to_string(),
    };
    if let Err(e) = rotate::update_rotation(dir, &start).await {
        bail!("the rotation state refused this attempt: {e:#}");
    }
    Ok(RotationStart {
        state,
        session,
        handover,
        attempt,
    })
}

/// The parent tells the coordinator that a failure comes back as a tell. Before `Start` there
/// is no attempt to put on `rotate.failed`, so the failure itself is the tell.
async fn report_rotation_start_failure(
    ctx: &Ctx,
    me: &Actor,
    log_path: &std::path::Path,
    err: &anyhow::Error,
) {
    let reason = format!("{err:#}");
    eprintln!("agent-fleet: rotate: {reason}");
    let text = format!(
        "coordinator rotate failed before a new attempt started: {reason}. If no rotation is in flight, write a fresh handover and run `agent-fleet coordinator rotate` again; log: {}",
        log_path.display()
    );
    let body = Known::MsgSent(MsgSent {
        to: COORDINATOR.into(),
        kind: "BLOCKED".into(),
        reference: "coordinator-rotate".into(),
        text,
        closes: Vec::new(),
        group: None,
    });
    if let Err(w) = ctx
        .write(Envelope::new(me.clone(), &ctx.cli.project, body))
        .await
    {
        eprintln!("agent-fleet: rotate: tell the pre-start failure: {w:#}");
    }
}

async fn rotation_start_or_report(
    ctx: &Ctx,
    me: &Actor,
    dir: &std::path::Path,
    pane: &str,
    sock: &std::path::Path,
) -> Result<RotationStart> {
    let started = rotation_start(ctx, me, dir, pane, sock).await;
    if let Err(e) = &started {
        report_rotation_start_failure(ctx, me, &dir.join("coordinator-rotate.log"), e).await;
    }
    started
}

/// The `spawn.requested` of a spawn; `queued` is the entry it retries, its `re`.
fn spawn_request(
    me: Actor,
    project: &str,
    req: SpawnRequested,
    queued: Option<&str>,
) -> Envelope<Known> {
    let request = Envelope::new(me, project, Known::SpawnRequested(Box::new(req)));
    match queued {
        Some(q) => request.re(q),
        None => request,
    }
}

/// What `unqueue` says once its drop is written, by what the entry did.
fn unqueue_report(s: &State, id: &str, target: &str) -> Result<String> {
    match s.queued.get(id).map(|q| &q.phase) {
        Some(crate::queued::Phase::Left {
            outcome: Unqueued::Dropped,
            ..
        }) => Ok(format!("dropped queued spawn of {target}")),
        Some(crate::queued::Phase::Left { outcome, .. }) => {
            bail!("not dropped: {id} already left the queue: {outcome:?}")
        }
        _ => bail!("the drop of {id} is written but not confirmed yet: see `agent-fleet ps`"),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let matches = Cli::command().get_matches();
    let mut cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    if matches.value_source("instance") == Some(clap::parser::ValueSource::DefaultValue)
        && let Ok(session) = std::env::var("HERDR_SESSION")
        && let Ok(base) = Paths::base()
        && let Some(name) = client::session_instance(&base, &session)
    {
        cli.instance = name;
    }
    if let Cmd::Api {
        cmd: ApiCmd::Schema,
    } = cli.cmd
    {
        println!("{}", serde_json::to_string_pretty(&api_schema())?);
        return Ok(());
    }
    if let Cmd::Hook { cmd } = &cli.cmd {
        // A hook must never break the program it wraps: every error is swallowed inside, and
        // the bash guard and the wrapped status line run even when the instance directory
        // cannot be made.
        let paths = Paths::from_env(&cli.instance).ok();
        match cmd {
            HookCmd::Bash => {
                let mut input = String::new();
                std::io::Read::read_to_string(&mut std::io::stdin(), &mut input)?;
                if let Some(msg) = kill::hook(&input) {
                    eprintln!("{msg}");
                    std::process::exit(2);
                }
                if let Some((w, agent, pane)) = kill::herdr_hook(&input).await {
                    eprintln!("{}", kill::pane_refusal(&w, &agent, &pane));
                    if let Some(paths) = &paths {
                        let body = Known::PaneRefused(PaneRefused {
                            host: host_name(&cli),
                            pane,
                            agent,
                            command: w.cmd.chars().take(300).collect(),
                        });
                        signal::log(
                            paths,
                            cli.hub.as_deref(),
                            cli.token_file.as_deref(),
                            &cli.project,
                            &host_name(&cli),
                            body,
                        )
                        .await;
                    }
                    std::process::exit(2);
                }
            }
            HookCmd::Statusline { cmd } => {
                quota::statusline(
                    cmd,
                    paths.as_ref(),
                    cli.hub.as_deref(),
                    cli.token_file.as_deref(),
                    &cli.project,
                    &host_name(&cli),
                )
                .await;
                // Exit without the runtime's teardown: a lookup stuck on a blocking thread
                // (a hung DNS) would hold the process past the hook's budget.
                std::process::exit(0);
            }
            HookCmd::Signal { .. } => {
                let mut input = String::new();
                let _ = std::io::Read::read_to_string(&mut std::io::stdin(), &mut input);
                if let Some(paths) = &paths {
                    signal::hook(
                        paths,
                        cli.hub.as_deref(),
                        cli.token_file.as_deref(),
                        &cli.project,
                        &host_name(&cli),
                        &input,
                    )
                    .await;
                }
                std::process::exit(0);
            }
            HookCmd::Unread { .. } => {
                let mut input = String::new();
                let _ = std::io::Read::read_to_string(&mut std::io::stdin(), &mut input);
                if let Some(paths) = &paths
                    && let Some(out) = signal::unread_hook(
                        paths,
                        cli.hub.as_deref(),
                        cli.token_file.as_deref(),
                        &cli.project,
                        &host_name(&cli),
                        &input,
                        |k| std::env::var(k).ok(),
                    )
                    .await
                {
                    let _ = std::io::Write::write_all(
                        &mut std::io::stdout().lock(),
                        format!("{out}\n").as_bytes(),
                    );
                }
                std::process::exit(0);
            }
            HookCmd::Mail { .. } => {
                let mut input = String::new();
                let _ = std::io::Read::read_to_string(&mut std::io::stdin(), &mut input);
                if let Some(paths) = &paths
                    && let Some(out) = host::mail_hook(paths, |k| std::env::var(k).ok()).await
                {
                    // A closed stdout must not panic the hook: exit 0 whatever happens.
                    let _ = std::io::Write::write_all(
                        &mut std::io::stdout().lock(),
                        format!("{out}\n").as_bytes(),
                    );
                }
                std::process::exit(0);
            }
        }
        return Ok(());
    }
    if let Cmd::Init | Cmd::Coordinator { cmd: None, .. } | Cmd::Repo { .. } = &cli.cmd {
        return machine_config(&cli.cmd, &cli.instance);
    }
    if let Cmd::Dev { cmd } = &cli.cmd
        && !matches!(
            cmd,
            dev::Cmd::Ls { .. } | dev::Cmd::Clean { .. } | dev::Cmd::Agents | dev::Cmd::Prs
        )
    {
        return dev::run(cmd).await;
    }
    if let Cmd::Tui { all: true } = cli.cmd {
        let pinned = ["AGENT_FLEET_HOME", "AGENT_FLEET_CONFIG_DIR"]
            .iter()
            .any(|v| std::env::var_os(v).is_some());
        refuse_pinned(&cli, pinned)?;
        // No data dir is made for the instance it runs under: one that does not exist would
        // then be listed. It starts on that instance when it is listed, else on the first.
        let fleets = every_instance(&matches, &Paths::base()?)?;
        let on = fleets.iter().position(|c| c.cli.instance == cli.instance);
        return tui::run(&fleets, on.unwrap_or(0)).await;
    }
    let ctx = Ctx {
        paths: Paths::from_env(&cli.instance)?,
        cli,
    };
    let now = Utc::now();
    match &ctx.cli.cmd {
        Cmd::Api { .. } | Cmd::Init | Cmd::Coordinator { cmd: None, .. } | Cmd::Repo { .. } => {
            unreachable!()
        }
        Cmd::Coordinator {
            cmd: Some(CoordinatorCmd::Rotate { finish }),
            ..
        } => {
            let dir = spawn::machine_dir(&ctx.cli.instance)
                .context("no user config dir; set AGENT_FLEET_CONFIG_DIR")?;
            let (Ok(pane), Some(sock)) = (
                std::env::var("HERDR_PANE_ID"),
                std::env::var_os("HERDR_SOCKET_PATH").map(PathBuf::from),
            ) else {
                bail!(
                    "run rotate in the coordinator's herdr pane: HERDR_PANE_ID and HERDR_SOCKET_PATH are unset"
                );
            };
            let log_path = dir.join("coordinator-rotate.log");
            let me = ctx.me().await?;
            if let Some(pane) = finish {
                eprintln!("{now}: rotating {} in {pane}", me.id);
                let RotationStart {
                    state,
                    session,
                    handover,
                    attempt,
                } = rotation_start_or_report(&ctx, &me, &dir, pane, &sock).await?;
                let started = Known::RotateStarted(event::RotateStarted {
                    agent: me.id.clone(),
                    session: session.clone(),
                    attempt,
                });
                if let Err(e) = ctx
                    .write(Envelope::new(me.clone(), &ctx.cli.project, started))
                    .await
                {
                    eprintln!("agent-fleet: rotate: write rotate.started: {e:#}");
                }

                // #458: on the record, for `doctor` and the host's next nudge; told to `to`.
                // A stall is a step of Rotating, not a failure: only `over` writes rotate.failed.
                let report = async |reason: String, to: Vec<String>, over: bool, at_shell: bool| {
                    eprintln!("agent-fleet: rotate: {reason}");
                    if over {
                        let failed = Known::RotateFailed(event::RotateFailed {
                            agent: me.id.clone(),
                            reason: reason.clone(),
                            session: Some(session.clone()),
                            attempt: Some(attempt),
                            at_shell: Some(at_shell),
                        });
                        if let Err(w) = ctx
                            .write(Envelope::new(me.clone(), &ctx.cli.project, failed))
                            .await
                        {
                            eprintln!("agent-fleet: rotate: write rotate.failed: {w:#}");
                        }
                    }
                    let text = match over {
                        true => format!(
                            "coordinator rotate failed: {reason}. The handover is back at {}; log: {}",
                            rotate::handover_path(&dir).display(),
                            log_path.display()
                        ),
                        false => format!(
                            "coordinator rotate stalled: {reason}. Look at the pane; log: {}",
                            log_path.display()
                        ),
                    };
                    for to in to {
                        let body = Known::MsgSent(MsgSent {
                            to: to.clone(),
                            kind: "BLOCKED".into(),
                            reference: "coordinator-rotate".into(),
                            text: text.clone(),
                            closes: Vec::new(),
                            group: None,
                        });
                        if let Err(w) = ctx
                            .write(Envelope::new(me.clone(), &ctx.cli.project, body))
                            .await
                        {
                            eprintln!("agent-fleet: rotate: tell {to}: {w:#}");
                        }
                    }
                };

                let backup = rotate::rotating_path(&dir);
                if let Err(e) = std::fs::rename(rotate::handover_path(&dir), &backup) {
                    let reason = format!("move the handover aside for the rotation: {e}");
                    if let Err(w) =
                        rotate::fail_rotation(&dir, attempt, &session, reason.clone(), false).await
                    {
                        eprintln!(
                            "agent-fleet: rotate: record the failure: {w:#}; no rotate.failed is reported"
                        );
                        return Err(anyhow::Error::msg(reason));
                    }
                    report(reason.clone(), vec![COORDINATOR.to_string()], true, false).await;
                    return Err(anyhow::Error::msg(reason));
                }
                let prep = || -> Result<(String, Vec<String>)> {
                    let name = rotate::name_of(&me.id, pane)?.to_string();
                    let prompt =
                        rotate::rotated_prompt(&setup::coordinator_prompt(&dir)?, &handover);
                    // Its own file: a `coordinator claude` meanwhile must not drop the handover
                    // from the command a failure reports.
                    let file = setup::write_prompt(&dir, rotate::PROMPT_FILE, &prompt)?;
                    let argv = setup::coordinator_argv(
                        "claude",
                        &file,
                        Some((pane, &name)),
                        rotate::ROTATED_OPENING,
                        setup::coordinator_model(&dir)?.as_deref(),
                    )?;
                    Ok((name, argv))
                };
                let (name, argv) = match prep() {
                    Ok(prepared) => prepared,
                    Err(e) => {
                        let reason = format!("{e:#}");
                        if let Err(w) =
                            rotate::fail_rotation(&dir, attempt, &session, reason.clone(), false)
                                .await
                        {
                            eprintln!(
                                "agent-fleet: rotate: record the failure: {w:#}; no rotate.failed is reported"
                            );
                            return Err(e);
                        }
                        report(reason.clone(), vec![COORDINATOR.to_string()], true, false).await;
                        return Err(e);
                    }
                };

                // The nudge is this session's: acked once the rotation state owns the attempt,
                // never typed into the next one, and its snapshot never nudges that one (#414).
                rotate::retire_session(&ctx.paths.dir, &me.id);
                for ack in rotate_acks(&state, &me, &ctx.cli.project, Utc::now()) {
                    if let Err(e) = ctx.write(ack).await {
                        eprintln!("agent-fleet: rotate: ack the ROTATE nudge: {e:#}");
                    }
                }

                let (late_tx, mut late_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                let (step_tx, mut step_rx) =
                    tokio::sync::mpsc::unbounded_channel::<rotate::StepWrite>();
                let step_dir = dir.clone();
                let step_session = session.clone();
                let step_writer = tokio::spawn(async move {
                    while let Some((step, ack)) = step_rx.recv().await {
                        let written = match step {
                            rotate::Step::OldGone => {
                                rotate::record_old_gone(&step_dir, attempt, &step_session).await
                            }
                            _ => {
                                let event = rotate::RotationEvent::Step {
                                    attempt,
                                    session: step_session.clone(),
                                    step,
                                };
                                rotate::update_rotation(&step_dir, &event).await.map(|_| ())
                            }
                        };
                        if let Some(ack) = ack {
                            let _ = ack.send(written.map_err(|e| format!("{e:#}")));
                        } else if let Err(e) = written {
                            eprintln!("agent-fleet: rotate: write rotation step: {e:#}");
                        }
                    }
                });
                let swap = async move {
                    let done = rotate::finish_watched(
                        &sock,
                        pane,
                        &name,
                        &argv,
                        &backup,
                        &rotate::WAITS,
                        rotate::FinishWatch {
                            late: Some(&late_tx),
                            steps: Some(&step_tx),
                        },
                    )
                    .await;
                    drop(step_tx);
                    drop(late_tx);
                    if let Err(e) = step_writer.await {
                        eprintln!("agent-fleet: rotate: rotation step writer: {e:#}");
                    }
                    done.map(|()| name)
                };
                let stalls = async {
                    while let Some(why) = late_rx.recv().await {
                        let leads = match ctx.state().await {
                            Ok(s) => rotate::standing_leads(&s),
                            Err(_) => vec![COORDINATOR.to_string()],
                        };
                        report(why, leads, false, false).await;
                    }
                };
                let (done, ()) = tokio::join!(swap, stalls);
                let e = match done {
                    Ok(name) => {
                        // The file must know the swap succeeded before this process exits:
                        // the host fails a Rotating whose finish child is gone. A refusal is
                        // final; an I/O error is retried for a few seconds. Success is never
                        // printed while the authority did not record it.
                        let mut recorded = false;
                        let mut record_error = None;
                        for try_ in 0..5 {
                            match rotate::finish_rotation(&dir, attempt, &session).await {
                                Ok(_) => {
                                    recorded = true;
                                    break;
                                }
                                Err(e) if e.downcast_ref::<rotate::RotationRefused>().is_some() => {
                                    eprintln!(
                                        "agent-fleet: rotate: record the finished rotation: {e:#}"
                                    );
                                    record_error = Some(e);
                                    break;
                                }
                                Err(e) => {
                                    eprintln!(
                                        "agent-fleet: rotate: record the finished rotation: {e:#}"
                                    );
                                    record_error = Some(e);
                                    if try_ < 4 {
                                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                                    }
                                }
                            }
                        }
                        if !recorded {
                            let e = record_error.unwrap_or_else(|| {
                                anyhow::Error::msg("unknown rotation write error")
                            });
                            return Err(e.context(
                                "the rotation finished, but the rotation state did not record it",
                            ));
                        }
                        println!(
                            "{}: rotated: a fresh session of {name} started in {pane}",
                            Utc::now()
                        );
                        return Ok(());
                    }
                    Err(e) => e,
                };
                // The pane at its shell has no coordinator to read a tell now: the standing
                // leads hear of it, and the coordinator copy waits for the next role holder.
                // Otherwise the old session still holds the role.
                let at_shell = e.downcast_ref::<rotate::AtShell>().is_some();
                let reason = format!("{e:#}");
                if let Err(w) =
                    rotate::fail_rotation(&dir, attempt, &session, reason.clone(), at_shell).await
                {
                    eprintln!(
                        "agent-fleet: rotate: record the failure: {w:#}; no rotate.failed is reported"
                    );
                    // The host recorded the attempt done from a new session in the pane, yet this
                    // process saw its own start fail. That session is most likely the
                    // replacement, so no failure is declared; the coordinator role's holder
                    // gets a note to check the pane, never the standing leads.
                    if matches!(
                        rotate::read_rotation(&dir).await,
                        Ok(rotate::Rotation::Done { attempt: done, .. }) if done == attempt
                    ) {
                        report(
                            format!(
                                "its own start failed ({reason}), though the rotation was recorded done; check that {pane} holds the coordinator"
                            ),
                            vec![COORDINATOR.to_string()],
                            false,
                            false,
                        )
                        .await;
                    }
                    return Err(e);
                }
                // The failure is recorded: a failed state read still reports it.
                let to = ctx
                    .state()
                    .await
                    .map(|s| rotate::failure_recipients(&s, at_shell))
                    .unwrap_or_else(|_| vec![COORDINATOR.to_string()]);
                report(reason, to, true, at_shell).await;
                return Err(e);
            }
            let state = ctx.state().await?;
            rotate::refuse_unless_coordinator(&state, &me.id)?;
            rotate::name_of(&me.id, &pane)?;
            let mut current = rotate::read_rotation(&dir).await?;
            if let rotate::Rotation::Rotating {
                pid,
                pid_started,
                started,
                ..
            } = &current
            {
                if rotate::rotation_holder_alive(*pid, *pid_started, *started) {
                    bail!(
                        "rotation attempt {} is already in flight; progress in {}",
                        current.last_attempt(),
                        log_path.display()
                    );
                }
                if let Some(current_session) = state.session_of(&me.id)
                    && rotate::is_replacement_incarnation(&current, &current_session)
                {
                    complete_replacement_incarnation(&dir, &current_session).await?;
                } else if complete_pane_incarnation(&dir, &sock, &current).await? {
                } else {
                    let reportable = matches!(
                        &current,
                        rotate::Rotation::Rotating { agent, .. } if agent.is_empty() || agent == &me.id
                    );
                    let at_shell = rotate::pane_at_shell(&sock, &pane).await;
                    if reportable
                        && let Some(recovered) =
                            rotate::recover_dead_rotation(&dir, at_shell).await?
                    {
                        report_recovered_rotation(&ctx, &me, &state, &recovered).await;
                    }
                }
                current = rotate::read_rotation(&dir).await?;
            }
            let session = state.session_of(&me.id).unwrap_or_default();
            if let Err(e) = refuse_unstartable(&current, &me.id, &session) {
                bail!("{e:#}; progress in {}", log_path.display());
            }
            rotate::read_handover(&dir, std::time::SystemTime::now())?;
            let log = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .with_context(|| format!("open {}", log_path.display()))?;
            // Its own process group: the old session's exit must not take the swap with it.
            use std::os::unix::process::CommandExt;
            let child = std::process::Command::new(std::env::current_exe()?)
                .args(["--instance", &ctx.cli.instance, "coordinator", "rotate"])
                .args(["--finish", &pane])
                .stdin(std::process::Stdio::null())
                .stdout(log.try_clone()?)
                .stderr(log)
                .process_group(0)
                .spawn();
            if let Err(e) = child {
                return Err(anyhow::Error::new(e).context("start the rotation"));
            }
            println!(
                "rotating {}: end this turn now. Once you are idle you get /exit and a fresh session starts in {pane} with the handover; progress in {}, a failure comes back as a tell",
                me.id,
                log_path.display()
            );
        }
        Cmd::Coordinator {
            cmd: Some(CoordinatorCmd::Tick { dry_run, baseline }),
            ..
        } => {
            let dir = spawn::machine_dir(&ctx.cli.instance)
                .context("no user config dir; set AGENT_FLEET_CONFIG_DIR")?;
            let Some(_lock) = tick::try_lock(&dir)? else {
                println!("coordinator tick: already running");
                return Ok(());
            };
            let cfg = setup::tick_config(&dir)?;
            let state = ctx.state().await?;
            let path = tick::snapshot_path(&dir);
            let before = match tick::read_snapshot(&path) {
                Ok(snap) => snap.unwrap_or_default(),
                Err(e) => {
                    // The snapshot is a cache. A corrupt one must not silence every later wake.
                    eprintln!(
                        "agent-fleet: tick: ignoring the snapshot at {}: {e:#}",
                        path.display()
                    );
                    tick::Snapshot::default()
                }
            };
            let limits = match std::fs::read_to_string(dir.join("fleet.toml")) {
                Ok(src) => match spawn::FleetConfig::parse(&src) {
                    Ok(cfg) => cfg.limits(),
                    Err(e) => {
                        // The tick is the fleet's alarm path: a bad routing config must not keep
                        // every other change from reaching the coordinator.
                        eprintln!("agent-fleet: tick: fleet.toml limits unknown: {e:#}");
                        crate::state::Limits::default()
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    crate::state::Limits::default()
                }
                Err(e) => return Err(e).context("read fleet.toml"),
            };
            let mut snap = tick::Snapshot::fleet_with_limits(&state, &limits);
            if cfg.prs {
                let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
                let slugs: Vec<String> = setup::registered(&dir)?.keys().cloned().collect();
                let results = futures_util::future::join_all(slugs.into_iter().map(|slug| {
                    let gh = gh.clone();
                    async move { (slug.clone(), tick::open_prs(&gh, &slug).await) }
                }))
                .await;
                for (slug, result) in results {
                    match result {
                        Ok(prs) => {
                            for pr in &prs {
                                snap.add_pr(&slug, pr, Some(&before));
                            }
                        }
                        Err(e) => {
                            // A network or gh blip is not fleet state. Keep the previous entries
                            // for this repository and mark it unavailable once, so cron's missing
                            // gh or an expired login cannot freeze every PR silently forever.
                            eprintln!("agent-fleet: tick: PRs for {slug} unknown: {e:#}");
                            snap.prs_unavailable(&slug, &before);
                        }
                    }
                }
            }
            let probes: Vec<(String, String)> = cfg
                .probes
                .iter()
                .map(|(name, command)| (name.clone(), command.clone()))
                .collect();
            let results = futures_util::future::join_all(
                probes
                    .into_iter()
                    .map(|(name, command)| async move { (name, tick::run_probe(&command).await) }),
            )
            .await;
            for (name, result) in results {
                match result {
                    Ok(Some(output)) => snap.add_probe(&name, output),
                    Ok(None) => snap.probe_unavailable(&name, &before),
                    Err(e) => {
                        eprintln!("agent-fleet: tick: probe {name} unavailable: {e:#}");
                        snap.probe_unavailable(&name, &before);
                    }
                }
            }
            let changes = snap.diff(&before);
            if *dry_run {
                if changes.is_empty() {
                    println!("coordinator tick: no change");
                } else {
                    println!("{}", tick::render_changes(&changes));
                }
                return Ok(());
            }
            if *baseline {
                tick::write_snapshot(&path, &snap)?;
                println!(
                    "coordinator tick: baseline written ({} entries)",
                    snap.entries.len()
                );
                return Ok(());
            }
            if changes.is_empty() {
                println!("coordinator tick: no change");
                return Ok(());
            }
            let pending = tick::has_pending_tick(&state);
            let plan = tick::TickPlan::plan(changes.len(), state.coordinator().is_some(), pending);
            if plan == tick::TickPlan::Wake {
                let body = Known::MsgSent(MsgSent {
                    to: COORDINATOR.into(),
                    kind: tick::TICK_KIND.into(),
                    reference: tick::TICK_REF.into(),
                    text: tick::wake_prompt(&changes, &snap),
                    closes: Vec::new(),
                    group: None,
                });
                let by = Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{}", ctx.host_name()),
                };
                ctx.write(Envelope::new(by, &ctx.cli.project, body)).await?;
            }
            // The tell goes first: a snapshot write failure repeats a wake, while the opposite
            // order could lose one. Without a sent wake the snapshot is deliberately not written:
            // an unreported diff must stay a diff, not become the baseline.
            if plan.writes_snapshot() {
                tick::write_snapshot(&path, &snap)?;
            }
            match plan {
                tick::TickPlan::Wake => println!(
                    "coordinator tick: woke the coordinator ({} changes)",
                    changes.len()
                ),
                tick::TickPlan::WithholdPending => {
                    println!("coordinator tick: change withheld; a wake is already pending")
                }
                tick::TickPlan::WithholdNoCoordinator => {
                    println!("coordinator tick: change withheld; no root coordinator is up")
                }
                tick::TickPlan::Quiet => unreachable!(),
            }
        }
        Cmd::Hub { listen, db, check } => {
            if *check {
                let db = db.clone().unwrap_or_else(|| ctx.paths.hub_db());
                println!("ok: {} events", hub::check(&db, &ctx.paths.hub_tokens())?);
                return Ok(());
            }
            let token_file = ctx
                .cli
                .token_file
                .clone()
                .unwrap_or_else(|| ctx.paths.token());
            let token = client::read_or_create_token(&token_file)?;
            let tokens = hub::Tokens::load(token, &ctx.paths.hub_tokens())?;
            let db = db.clone().unwrap_or_else(|| ctx.paths.hub_db());
            hub::serve(listen, &db, &ctx.paths.hub_file(), tokens).await?;
        }
        Cmd::MintToken { scope, out } => {
            hub::mint(&ctx.paths.hub_tokens(), scope, out)?;
            eprintln!(
                "wrote a {scope} token to {}; restart the hub to accept it",
                out.display()
            );
        }
        Cmd::Host {
            herdr_socket,
            session,
            repos,
            locks,
            stall_min,
            waiting_min,
            stuck_act,
        } => {
            let cfg = host::Config {
                host: ctx.host_name(),
                session: session.clone(),
                herdr_socket: herdr_socket.clone(),
                replica: ctx.paths.replica(),
                data_dir: ctx.paths.dir.clone(),
                repos: repos
                    .iter()
                    .map(|(_, d)| d.to_string_lossy().into_owned())
                    .collect(),
                checkouts: repos
                    .iter()
                    .filter_map(|(slug, d)| {
                        slug.clone()
                            .or_else(|| spawn::slug_of(d))
                            .map(|s| (s, d.clone()))
                    })
                    .collect(),
                config_dir: spawn::machine_dir(&ctx.cli.instance),
                locks: locks.clone(),
                stall_min: *stall_min,
                waiting_min: *waiting_min,
                stuck_act: *stuck_act,
            };
            host::run(cfg, ctx.client()?).await?;
        }
        Cmd::Tui { all: false } => tui::run(std::slice::from_ref(&ctx), 0).await?,
        Cmd::Tui { all: true } => unreachable!("runs before the context"),
        Cmd::Dev { cmd } => {
            let s = match ctx.snapshot_state().await {
                Ok((s, note)) => {
                    if let Some(note) = note {
                        eprintln!("agent-fleet: {note}");
                    }
                    s
                }
                // No hub and no replica: no fleet here, so no fleet agent to keep a worktree for.
                Err(e) => {
                    eprintln!("agent-fleet: no fleet state, agents unknown: {e:#}");
                    State::default()
                }
            };
            let registered = match spawn::machine_dir(&ctx.cli.instance) {
                Some(d) => setup::registered(&d)?,
                None => Default::default(),
            };
            let cwd = std::env::current_dir()?;
            let here: Option<PathBuf> = scan::repo_of(&cwd.to_string_lossy()).await.map(Into::into);
            let host = ctx.host_name();
            let colour = std::io::stdout().is_terminal();
            match cmd {
                dev::Cmd::Ls { repo } | dev::Cmd::Clean { repo, .. } => {
                    let (clean, execute) = match cmd {
                        dev::Cmd::Clean { execute, .. } => (true, *execute),
                        _ => (false, false),
                    };
                    let repos = worktree::repos(registered, &s, &host, here, repo.as_deref())?;
                    print!("{}", worktree::run(&ctx, &repos, &s, clean, execute).await);
                }
                dev::Cmd::Agents => {
                    let Some(repo) = here else {
                        bail!("not in a git checkout");
                    };
                    let slug = spawn::slug_of(&repo).ok_or_else(|| {
                        anyhow::anyhow!("{} has no origin remote", repo.display())
                    })?;
                    let prs = prs::open_prs(&slug, false).unwrap_or_else(|e| {
                        eprintln!("agent-fleet: gh failed, PRs unknown: {e:#}");
                        Vec::new()
                    });
                    let repo = repo.to_string_lossy();
                    print!(
                        "{}",
                        prs::agents(&s, &host, &repo, &prs, &dev::slots()?, colour)
                    );
                }
                dev::Cmd::Prs => {
                    let repos: Vec<_> = worktree::repos(registered, &s, &host, here, None)?
                        .into_iter()
                        .map(|(slug, dir)| {
                            let prs = prs::open_prs(&slug, true);
                            (slug, dir, prs)
                        })
                        .collect();
                    print!("{}", prs::prs(&s, &host, &repos, colour));
                }
                _ => unreachable!("dev::run runs the rest"),
            }
        }
        Cmd::Instances => {
            for (name, hub) in Paths::instances()? {
                let mark = if name == ctx.cli.instance { "*" } else { " " };
                println!("{mark} {name:<20} {hub}");
            }
        }
        Cmd::Ps => {
            let checkouts = spawn::machine_dir(&ctx.cli.instance)
                .and_then(|d| setup::registered(&d).ok())
                .unwrap_or_default();
            let s = ctx.state().await?;
            // Detached jobs beyond the records: the reparented roots this host's
            // attribution gives to a live agent show under their owner too (#449).
            let host = ctx.host_name();
            let mut roots: Vec<ui::DetachedRoot> = Vec::new();
            {
                let procs = scan::Procs::read();
                let up: std::collections::HashSet<String> = s.agents.keys().cloned().collect();
                let trees: Vec<(String, String)> = s
                    .assigned_worktree_details(&host)
                    .into_iter()
                    .filter(|a| !a.in_place)
                    .filter_map(|a| a.worktree.map(|w| (scan::real(&w), a.agent)))
                    .collect();
                let attrib = scan::Attrib::of(&s, &host, &procs, trees, scan::env_mark);
                let recorded: std::collections::HashSet<u32> =
                    s.detached.values().map(|d| d.pid).collect();
                for (pid, agent) in scan::live_owned_roots(&procs, &attrib, &up) {
                    if recorded.contains(&pid) {
                        continue;
                    }
                    let p = &procs.0[&pid];
                    roots.push(ui::DetachedRoot {
                        host: host.clone(),
                        pid,
                        cmd: p.args.clone().unwrap_or_else(|| p.name.clone()),
                        agent,
                        since: p.started,
                    });
                }
            }
            print!("{}", ui::ps_in(&s, now, &checkouts, &roots))
        }
        Cmd::SelfUpdate => {
            let s = ctx.client()?.state().await?;
            // Up = a `host.health` in the last 3 minutes; they report every minute.
            let hosts: Vec<String> = s
                .hosts
                .iter()
                .filter(|(_, h)| now - h.ts < chrono::Duration::minutes(3))
                .map(|(name, _)| name.clone())
                .collect();
            if hosts.is_empty() {
                bail!("no host has reported in the last 3 minutes");
            }
            let body = Known::UpdateRequested(UpdateRequested::default());
            // `update.requested` lists `host` as its writer; that is a schema rule, not access
            // control (one shared token, actors name themselves). The request makes every host
            // rebuild and restart.
            let by = Actor {
                kind: ActorKind::Host,
                id: format!("host:{}", ctx.host_name()),
            };
            let id = ctx.write(Envelope::new(by, &ctx.cli.project, body)).await?;
            let waited = update::wait(&ctx.client()?, &id, &hosts).await;
            // The build this host now runs must be the one this shell's PATH finds (#332): also
            // when another host refused, and best effort, so a hub hiccup changes no outcome.
            if let Ok(s) = ctx.client()?.state().await
                && let Some(commit) = s
                    .hosts
                    .get(&ctx.host_name())
                    .and_then(|h| h.commit.as_deref())
                && let Some(w) = update::path_check(commit).await
            {
                eprintln!("\nWARNING: {}: {w}", ctx.host_name());
            }
            waited?;
        }
        Cmd::Sweep { host } => {
            let s = ctx.client()?.state().await?;
            // Up = a `host.health` in the last 3 minutes, as for `self-update`.
            let up: Vec<String> = s
                .hosts
                .iter()
                .filter(|(_, h)| now - h.ts < chrono::Duration::minutes(3))
                .map(|(name, _)| name.clone())
                .collect();
            let hosts = match &host {
                Some(h) if up.contains(h) => vec![h.clone()],
                Some(h) => bail!("host {h} has not reported in the last 3 minutes"),
                None if up.is_empty() => bail!("no host has reported in the last 3 minutes"),
                None => up,
            };
            // Any agent may ask; a shell outside a pane asks as this machine's host.
            let by = match ctx.me().await {
                Ok(a) => a,
                Err(_) => Actor {
                    kind: ActorKind::Host,
                    id: format!("host:{}", ctx.host_name()),
                },
            };
            let body = Known::SweepRequested(crate::event::SweepRequested { host: host.clone() });
            let id = ctx.write(Envelope::new(by, &ctx.cli.project, body)).await?;
            eprintln!("asked {}; waiting for the sweep", hosts.join(", "));
            let client = ctx.client()?;
            crate::sweep::wait_asked(
                || client.state(),
                &id,
                &hosts,
                std::time::Duration::from_secs(2),
                crate::sweep::ASK_WAIT,
                |h, r| println!("== {h}\n{r}\n"),
            )
            .await?;
        }
        Cmd::Digest => {
            let state = ctx.client()?.state().await?;
            println!(
                "{}",
                crate::slow::digest(&state, chrono::Utc::now(), &|_| {
                    crate::slow::Config::default()
                })
            );
        }
        Cmd::Stats {
            since,
            by,
            log,
            json,
        } => {
            let client = ctx.client()?;
            if *log {
                let v = client.stats(since.unwrap_or(24 * 3600)).await?;
                if *json {
                    println!("{}", serde_json::to_string_pretty(&v)?);
                } else {
                    print!("{}", ui::stats(&v)?);
                }
            } else {
                let window = chrono::Duration::seconds(since.unwrap_or(14 * 86400));
                let card = scorecard::compute(&client.all_events().await?, now, window, *by);
                if *json {
                    println!("{}", serde_json::to_string_pretty(&card)?);
                } else {
                    print!("{}", scorecard::render(&card));
                }
            }
        }
        Cmd::Proc { pid } => {
            let (verdict, detail) = if scan::alive(*pid) {
                let started = scan::Procs::read().0.get(pid).and_then(|p| p.started);
                watch::verdict_of(&ctx.state().await?, &ctx.host_name(), *pid, started, now)
            } else {
                ("gone", None)
            };
            println!(
                "{verdict}{}",
                detail.map(|d| format!(": {d}")).unwrap_or_default()
            );
        }
        Cmd::Adopt { pane, name } => {
            let (Some(sock), Ok(session)) = (
                std::env::var_os("HERDR_SOCKET_PATH").map(PathBuf::from),
                std::env::var("HERDR_SESSION"),
            ) else {
                bail!("run adopt in a herdr pane: HERDR_SOCKET_PATH and HERDR_SESSION are unset");
            };
            let state = ctx.state().await?;
            let host_name = ctx.host_name();
            let plan = adopt::plan(&state, &host_name, &session, pane, name)
                .map_err(anyhow::Error::msg)?;
            let got = host::herdr_call(&sock, "agent.get", json!({ "target": pane })).await?;
            if host::running_agent(&got).is_none() {
                bail!("pane {pane} holds no agent herdr knows");
            }
            host::herdr_call(
                &sock,
                "agent.rename",
                json!({ "target": pane, "name": name }),
            )
            .await?;
            let body = Known::AgentRenamed(event::AgentRenamed {
                agent: plan.agent.clone(),
                pane: pane.clone(),
                from: plan.from,
                rule: "adopt".into(),
            });
            ctx.write(Envelope::new(ctx.me().await?, &ctx.cli.project, body))
                .await?;
            println!(
                "adopted {pane} as {}; its host registers it within a tick if the hub got the event (check: agent-fleet ps; if the hub was down more than 10 min, run adopt again)",
                plan.agent
            );
        }
        Cmd::Doctor { json, apply } => {
            let state = ctx.state().await?;
            // The `worktree.procs` records are already vetted at publish: a pid a live
            // agent still owns was never recorded as killable (#449).
            let mut f = doctor::findings(&state, now);
            if let Some(base) = tmpdir::base() {
                f.extend(doctor::tmp_findings(&state, &ctx.host_name(), &base));
            }
            f.extend(doctor::target_findings(
                &state,
                &ctx.host_name(),
                doctor::TARGET_MAX,
            ));
            if let Some(root) = cache::root() {
                if *apply {
                    f.extend(doctor::cache_apply(&state, &ctx.host_name(), &root).await);
                } else {
                    f.extend(
                        doctor::cache_findings(&state, &ctx.host_name(), &root)
                            .into_iter()
                            .map(|mut x| {
                                x.detail += "; --apply removes it when unused";
                                x
                            }),
                    );
                }
            }
            let extra = doctor::extra_findings(&state, &ctx.host_name());
            let seen: std::collections::HashSet<String> =
                f.iter().map(|x| x.subject.clone()).collect();
            f.extend(extra.into_iter().filter(|x| !seen.contains(&x.subject)));
            // A live agent's marked process must never read ORPHAN: if one slipped a proof,
            // the finding says "fleet bug" and offers no kill (#449).
            doctor::self_check(&state, &ctx.host_name(), &mut f);
            if let Some(home) = std::env::var_os("HOME") {
                f.extend(doctor::devin_hooks(
                    &state,
                    &ctx.host_name(),
                    std::path::Path::new(&home),
                ));
            }
            // Only from inside a herdr pane: that session's herdr is the one to compare with.
            if let (Some(sock), Ok(session)) = (
                std::env::var_os("HERDR_SOCKET_PATH").map(PathBuf::from),
                std::env::var("HERDR_SESSION"),
            ) && let Ok(list) = host::herdr_call(&sock, "agent.list", json!({})).await
            {
                let panes: Vec<(String, Option<String>)> = list["agents"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|a| {
                        Some((
                            a["pane_id"].as_str()?.to_string(),
                            a["name"].as_str().map(str::to_string),
                        ))
                    })
                    .collect();
                f.extend(doctor::unknown_panes(
                    &state,
                    &ctx.host_name(),
                    &session,
                    &panes,
                ));
            }
            if let Some(commit) = state
                .hosts
                .get(&ctx.host_name())
                .and_then(|h| h.commit.as_deref())
                && let Some(w) = update::path_check(commit).await
            {
                f.push(doctor::Finding {
                    kind: "path",
                    subject: format!("{}:PATH", ctx.host_name()),
                    detail: w,
                });
            }
            let (cfg, cfg_err) =
                match orphanpr::config(std::path::Path::new("."), &ctx.cli.instance) {
                    Ok(c) => (c.unwrap_or_default(), None),
                    Err(e) => (Default::default(), Some(format!("{e:#}"))),
                };
            let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
            let (orphans, errs) = orphanpr::scan(&gh, &state, &cfg, now).await;
            for o in &orphans {
                let key = format!("{}#{}", o.repo, o.number);
                let mut detail = o.detail.clone();
                if *apply {
                    detail += &match &o.action {
                        orphanpr::Action::Close { .. } => orphanpr::close_note(&gh, o).await,
                        orphanpr::Action::Report(why) => {
                            format!("; {why}{}", tell_root(&ctx, &state, &key, &o.detail).await)
                        }
                    };
                } else {
                    detail += &match &o.action {
                        orphanpr::Action::Close { .. } => "; --apply closes it".to_string(),
                        orphanpr::Action::Report(why) => format!("; {why}"),
                    };
                }
                f.push(doctor::Finding {
                    kind: "orphan-pr",
                    subject: key,
                    detail,
                });
            }
            for (repo, e) in errs {
                f.push(doctor::Finding {
                    kind: "orphan-pr",
                    subject: repo,
                    detail: format!("could not read: {e}"),
                });
            }
            if let Some(e) = cfg_err {
                f.push(doctor::Finding {
                    kind: "orphan-pr",
                    subject: "fleet.toml".into(),
                    detail: format!("orphan PRs not checked: {e}"),
                });
            }
            if *json {
                println!("{}", serde_json::to_string_pretty(&f)?);
            } else {
                print!("{}", ui::doctor(&f));
            }
        }
        Cmd::Bench {
            events,
            concurrency,
        } => print!("{}", bench::run(*events, *concurrency).await?),
        Cmd::State { .. } => println!("{}", serde_json::to_string_pretty(&ctx.state().await?)?),
        Cmd::Ui { text: true, .. } => print!("{}", ui::board(&ctx.state().await?, now)),
        Cmd::Ui { url, .. } => {
            let hub = tui::Fleet::hub(&ctx);
            if *url {
                println!("{hub}/");
            } else {
                open_board(&hub, &read_token(&ctx)?)?;
            }
        }
        Cmd::Task { cmd } => match cmd {
            TaskCmd::Add {
                task,
                title,
                url,
                to,
                lead,
                queued,
                after,
            } => {
                let task = ctx.task_id(task);
                let project = ctx.project_of(&task);
                let me = ctx.me().await?;
                let agent = match to {
                    Some(a) => ctx.resolve_agent(a).await?,
                    None => me.id.clone(),
                };
                let client = ctx.client()?;
                let known = client.state().await.map_err(|err| {
                    anyhow::anyhow!("hub unreachable ({err}); task add is exclusive, so it is refused, not spooled")
                })?;
                if !known.tasks.contains_key(&task) {
                    let title = title.clone().unwrap_or_else(|| task.clone());
                    let created = Envelope::new(
                        me.clone(),
                        &project,
                        Known::TaskCreated(TaskCreated {
                            title,
                            url: url.clone(),
                        }),
                    );
                    client.write_exclusive(&created.task(&task)).await?;
                }
                if *queued {
                    if let Some(owner) = known.owner_of(&task) {
                        bail!(
                            "{task} is held by {owner}; --queued records only a task nobody owns"
                        );
                    }
                    add_deps(&ctx, &client, &me, &project, &task, &known, after).await?;
                    println!("{task} queued, no owner");
                    return Ok(());
                }
                if known.owner_of(&task) == Some(agent.as_str()) {
                    println!("{task} is already assigned to {agent}");
                    add_deps(&ctx, &client, &me, &project, &task, &known, after).await?;
                    return Ok(());
                }
                let assigned = claim_of(&known, me.clone(), &project, &task, &agent, lead.clone());
                let id = assigned.id.clone();
                client.write_exclusive(&assigned).await?;
                println!("task.assigned {id}: {task} → {agent}");
                add_deps(&ctx, &client, &me, &project, &task, &known, after).await?;
            }
            TaskCmd::Rm { orphaned: true, .. } => {
                sweep_orphaned_tasks(&ctx).await?;
            }
            TaskCmd::Rm {
                task: Some(task),
                release: true,
                ..
            } => {
                ctx.task_event(task, Known::TaskUnassigned(TaskUnassigned { reason: None }))
                    .await?;
            }
            TaskCmd::Rm {
                task: Some(task),
                release: false,
                ..
            } => {
                ctx.task_event(
                    task,
                    Known::TaskState(TaskStateChanged {
                        state: TaskState::Canceled,
                    }),
                )
                .await?;
            }
            TaskCmd::Rm { task: None, .. } => {
                unreachable!("clap requires a task without --orphaned")
            }
            TaskCmd::Done { task, failed } => {
                let state = if *failed {
                    TaskState::Failed
                } else {
                    TaskState::Completed
                };
                ctx.task_event(task, Known::TaskState(TaskStateChanged { state }))
                    .await?;
            }
            TaskCmd::Ls { all } => print!("{}", ui::tasks(&ctx.state().await?, *all, now)),
            TaskCmd::Show { task } => {
                let id = ctx.task_id(task);
                match ui::task(&ctx.state().await?, &id, now) {
                    Some(text) => print!("{text}"),
                    None => bail!("no task {id}"),
                }
            }
        },
        Cmd::Dep { cmd } => {
            let (task, body) = match cmd {
                DepCmd::Add { task, on } => (
                    task,
                    Known::DepAdded(Dep {
                        on: ctx.task_id(on),
                    }),
                ),
                DepCmd::Rm { task, on } => (
                    task,
                    Known::DepRemoved(Dep {
                        on: ctx.task_id(on),
                    }),
                ),
            };
            ctx.task_event(task, body).await?;
        }
        Cmd::Block {
            task,
            what,
            owner,
            until,
            pid,
        } => {
            let started = match pid {
                Some(p) => match scan::Procs::read().0.get(p) {
                    Some(proc) => proc.started,
                    None => bail!("pid {p}: no such process"),
                },
                None => None,
            };
            let body = BlockerRaised {
                what: what.clone(),
                owner: owner.clone(),
                unblocks_when: until.clone(),
                pid: *pid,
                started,
            };
            ctx.task_event(task, Known::BlockerRaised(body)).await?;
        }
        Cmd::Hook { .. } => unreachable!("handled before the context"),
        Cmd::Kill { pids, grace } => {
            // Pin each pid's process attempt before any check reads the process table: every
            // judgement below reads a later table, so a pid reused after this read fails the
            // same-attempt check before TERM instead of being judged as the process it replaced.
            let pinned = scan::Procs::read();
            let t = kill::table()?;
            let me = std::process::id();
            let host = ctx.host_name();
            let state = ctx
                .state()
                .await
                .inspect_err(|e| {
                    eprintln!("agent-fleet kill: no state, so no orphan or hung proof: {e:#}")
                })
                .ok();
            let orphans = state
                .as_ref()
                .map_or_else(Default::default, |s| doctor::killable(s, now, &host));
            // The scan is minutes old: the pid must still be the process the proof recorded (its
            // start time, every platform), and a cwd-backed proof's directory must still contain it.
            // A descendant keep's cover needs the live cwd too, which macOS only has through
            // the lsof-backed table. If the table or this pid's cwd cannot be read while a
            // cwd-declared keep stands, fail closed: the keep may cover this pid and the
            // missing cwd cannot disprove it.
            let has_covering_keep = state.as_ref().is_some_and(|s| {
                s.kepts()
                    .any(|k| k.host == host && k.cwd.is_some() && s.keep_live(k, now))
            });
            let live_table = if has_covering_keep {
                scan::table_wait().await
            } else {
                None
            };
            let table_unknown = has_covering_keep && live_table.is_none();
            let live = live_table.unwrap_or_else(scan::Procs::read);
            // Both signals bind the attempt `pinned` read, never whatever later reuses its pid:
            // the checks and the hung confirmation can take seconds.
            let first_started: std::collections::HashMap<u32, Option<chrono::DateTime<Utc>>> = pids
                .iter()
                .map(|&pid| (pid, pinned.0.get(&pid).and_then(|p| p.started)))
                .collect();
            // The whole-table read's cwds first; the per-pid `lsof` is only the fallback.
            let cwd_of_live = |pid: u32| {
                live.0
                    .get(&pid)
                    .and_then(|p| p.cwd.clone())
                    .or_else(|| scan::cwd_of(pid))
            };
            let still_orphaned = |pid: u32| {
                let started = live.0.get(&pid).and_then(|p| p.started);
                orphans.get(&pid).is_some_and(|proof| {
                    let keep_covered = table_unknown
                        || state.as_ref().is_some_and(|s| {
                            crate::scan::keep_covers(s, &live, &host, pid, now)
                                || crate::scan::keep_cover_unknown(s, &live, &host, pid, now)
                        });
                    let cwd =
                        cwd_of_live(pid).map(|c| c.trim_end_matches(" (deleted)").to_string());
                    let here = doctor::proof_cwd_matches(proof, cwd.as_deref());
                    !keep_covered && doctor::proof_attempt(proof, started) && here
                })
            };
            // A hung report is only a claim: any process that can read the host's token file can
            // post one. It counts when kill's own sample of the live process agrees with it, the
            // process that hung (not a later one with its pid) and idle by the watch's rules.
            // pid → why the sample disagrees, `None` when it agrees.
            let hung = state
                .as_ref()
                .map_or_else(Default::default, |s| doctor::hung_pids(s, &host, now));
            let claimed: Vec<u32> = pids
                .iter()
                .copied()
                .filter(|p| hung.contains_key(p))
                .collect();
            let checked: std::collections::HashMap<u32, Option<String>> = if claimed.is_empty() {
                Default::default()
            } else {
                let waiting = state
                    .iter()
                    .flat_map(|s| s.resources.values())
                    .filter(|r| r.host == host)
                    .flat_map(|r| {
                        r.waiting
                            .iter()
                            .map(|w| (w.pid, (r.resource.clone(), w.since)))
                    })
                    .collect();
                // The `ios` preset as the host reads it, from this machine's connected repos.
                let machine = spawn::machine_dir(&ctx.cli.instance);
                let ios = machine.as_deref().is_some_and(|m| {
                    setup::registered(m).is_ok_and(|r| spawn::ios_on(&r, Some(m)))
                });
                let sample = watch::Sample::take(&claimed, waiting, ios).await;
                claimed
                    .iter()
                    .map(|&p| {
                        let why = sample.contradicts(p, hung[&p], kill::command_of(&t, p));
                        (p, why)
                    })
                    .collect()
            };
            let hung_ok = |pid: u32| matches!(checked.get(&pid), Some(None));
            // The caller's worktree is the one the fleet assigned at spawn (`spawn.result`), or, for
            // a hand-started agent, where its host first saw it; never its pane's live cwd, which
            // follows a `cd`; and never a main checkout. No record fails closed.
            let homes = match (&state, ctx.me().await) {
                (Some(s), Ok(a)) => {
                    let here: Vec<_> = s
                        .worktrees
                        .values()
                        .filter(|w| w.state.host == host)
                        .collect();
                    let trees: Vec<_> = here
                        .iter()
                        .map(|w| (w.state.path.clone(), w.state.repo.clone()))
                        .collect();
                    let assigned: Vec<_> = s
                        .assigned_worktree_details(&host)
                        .into_iter()
                        .map(|a| (a.agent, a.worktree, a.in_place))
                        .collect();
                    // Held trees and process cwds are resolved paths: the trees, mains and
                    // assigned cwds go in resolved too, or a symlinked stored path would
                    // never meet the cwd that spells the same place as the OS reports it.
                    let mut h = kill::homes_real(&a.id, &assigned, &trees);
                    h.level = s.roles.get(&a.id).map(|r| r.level);
                    // The caller's env-marked and `run --detach`-recorded processes (#224)
                    // and everything under them — leftovers of a tree it killed too (#143):
                    // attribution walks the ancestors, so a marked root owns its whole
                    // subtree. Signalling stays narrow (#449): only a fleet-issued mark
                    // makes a kill of the agent's own — a pane mark alone never signals a
                    // daemon or a login shell's. kill's `t` has no pgid or start times;
                    // the scan's table does.
                    {
                        let sp = scan::Procs::read();
                        let attrib = scan::Attrib::of(s, &host, &sp, Vec::new(), scan::env_mark);
                        h.marked = scan::attributed(
                            &sp,
                            &attrib,
                            &a.id,
                            &std::collections::HashSet::new(),
                        )
                        .into_iter()
                        .map(|l| l.pid)
                        .collect();
                        // A named pid whose own environment carries the caller's job mark is
                        // its job, also once it left the recorded group (a server that set
                        // its own process group).
                        h.marked.extend(
                            pids.iter()
                                .copied()
                                .filter(|&p| scan::own_job(&sp, p, &a.id, scan::env_mark)),
                        );
                        // One that hides its environment (`PR_SET_DUMPABLE=0`) is its job by
                        // the session it started in (#470). No login-shell list: none is.
                        if let Ok(logins) = kill::login_shells() {
                            h.marked.extend(pids.iter().copied().filter(|&p| {
                                scan::own_session_job(
                                    &sp,
                                    p,
                                    &a.id,
                                    &host,
                                    &s.job_sessions,
                                    &logins,
                                )
                            }));
                        }
                    }
                    // A tree the caller holds here by record, marker or name: its job started
                    // over ssh has sshd for an ancestor, yet it is the caller's (#325).
                    let linked: Vec<String> = here
                        .iter()
                        .filter(|w| w.state.path != w.state.repo)
                        .map(|w| scan::real(&w.state.path))
                        .collect();
                    let recorded = |t: &str| {
                        s.spawns
                            .values()
                            .filter(|sp| sp.request.host == host)
                            .filter(|sp| {
                                sp.result().is_some_and(|r| {
                                    r.ok && r
                                        .worktree
                                        .as_deref()
                                        .is_some_and(|w| scan::real(w) == t)
                                })
                            })
                            .max_by_key(|sp| sp.since)
                            .map(|sp| sp.request.agent.clone())
                            .or_else(|| scan::marked_agent(t))
                    };
                    let root = scan::herdr_worktrees().map(|r| scan::real(&r.to_string_lossy()));
                    let live: Vec<&str> = s.agents.keys().map(String::as_str).collect();
                    h.held = kill::held_trees(&a.id, &linked, &recorded, root.as_deref(), &live);
                    // A gate tree its agent's job over ssh left here, named for it (#362).
                    let named = |t: &str| {
                        std::path::Path::new(t)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .and_then(|d| cache::tree_owner(s, d))
                    };
                    let leads = |x: &str| {
                        s.roles.get(x).and_then(|r| r.lead.as_deref()) == Some(a.id.as_str())
                    };
                    for t in kill::named_trees(&a.id, &linked, &recorded, &named, &leads) {
                        if !h.held.contains(&t) {
                            h.held.push(t);
                        }
                    }
                    // No list of logins: no held ground at all, rather than a person's shell.
                    match kill::login_shells() {
                        Ok(l) => h.sessions = l,
                        Err(e) => {
                            eprintln!(
                                "agent-fleet kill: no login-shell list, so no held trees: {e:#}"
                            );
                            h.held.clear();
                        }
                    }
                    h
                }
                _ => Default::default(),
            };
            // Why a held-tree kill was allowed, read before the process (and its cwd) can be
            // gone; the whole-table cwd answer avoids a per-pid `lsof` where there is one.
            let held: std::collections::HashMap<u32, String> = if homes.held.is_empty() {
                Default::default()
            } else {
                pids.iter()
                    .filter_map(|&pid| {
                        let tree = kill::held_in(&homes, cwd_of_live(pid).as_deref())?;
                        Some((pid, format!("; cwd in your worktree {tree}")))
                    })
                    .collect()
            };
            let same_attempt = |table: &scan::Procs, pid: u32| {
                scan::same_attempt(table, pid, first_started.get(&pid).copied().flatten())
            };
            let mut refused: Vec<(u32, String)> = pids
                .iter()
                .filter_map(|&pid| {
                    if let Some(why) = kill::ssh_master_refusal(&t, pid, &scan::args_of) {
                        return Some((pid, why));
                    }
                    kill::judge_in(
                        &t,
                        me,
                        pid,
                        |foreign| hung_ok(pid) || (!foreign && still_orphaned(pid)),
                        &homes,
                        &cwd_of_live,
                    )
                    .err()
                    .map(|why| match checked.get(&pid) {
                        Some(Some(no)) => (
                            pid,
                            format!("{why}; the hung report is not confirmed: {no}"),
                        ),
                        _ => (pid, why),
                    })
                })
                .collect();
            // The judgement above can read argv and cwds for seconds on a slow machine. After
            // it, and before any signal, prove every pid is still the attempt the first table
            // read; a refusal here goes through the same logged all-or-nothing path.
            let confirmed = scan::Procs::read();
            for &pid in pids {
                if refused.iter().any(|(p, _)| *p == pid) {
                    continue;
                }
                if !same_attempt(&confirmed, pid) {
                    refused.push((
                        pid,
                        format!("pid {pid}: no longer the process attempt the kill checks read"),
                    ));
                }
            }
            refused.sort_unstable_by_key(|(pid, _)| *pid);
            if !refused.is_empty() {
                let actor = ctx.me().await;
                for (pid, why) in &refused {
                    eprintln!("agent-fleet kill: REFUSED {why}");
                    let body = Known::KillRefused(KillRefused {
                        host: host.clone(),
                        pid: *pid,
                        name: t.get(pid).map_or("?".into(), |p| p.name.clone()),
                        reason: why.clone(),
                    });
                    let logged = match &actor {
                        Ok(a) => ctx
                            .write(Envelope::new(a.clone(), &ctx.cli.project, body))
                            .await
                            .map(|_| ()),
                        Err(err) => Err(anyhow::anyhow!("{err:#}")),
                    };
                    if let Err(err) = logged {
                        eprintln!("agent-fleet kill: refusal not logged: {err:#}");
                    }
                }
                bail!(
                    "killed nothing: {} of {} refused",
                    refused.len(),
                    pids.len()
                );
            }
            let signal = |pid: u32, sig| unsafe { libc::kill(pid as i32, sig) };
            for &pid in pids {
                signal(pid, libc::SIGTERM);
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(*grace);
            let mut left: Vec<u32> = pids.clone();
            while !left.is_empty() && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                left.retain(|&pid| scan::alive(pid));
            }
            let running = scan::Procs::read();
            let mut killed = std::collections::HashSet::new();
            for &pid in &left {
                if same_attempt(&running, pid) {
                    signal(pid, libc::SIGKILL);
                    killed.insert(pid);
                }
            }
            for &pid in pids {
                let how = if killed.contains(&pid) {
                    format!("KILL after {grace}s")
                } else {
                    "TERM".into()
                };
                let held = held.get(&pid).map_or("", String::as_str);
                let stray = if kill::stray_host(&t, pid) {
                    "; a stray agent-fleet host in an agent's tree"
                } else {
                    ""
                };
                let unconfirmed = if left.contains(&pid) && !killed.contains(&pid) {
                    "; KILL skipped: the pid no longer proves to be the same process"
                } else {
                    ""
                };
                println!(
                    "killed {pid} ({}): {how}{held}{stray}{unconfirmed}",
                    t.get(&pid).map_or("?", |p| &p.name)
                );
            }
        }
        Cmd::Keep {
            pid,
            why,
            until,
            for_agent,
        } => {
            if why.trim().is_empty() {
                bail!("--why says what the process is for");
            }
            if until.is_some_and(|u| u <= now) {
                bail!("--until is already past");
            }
            let host = ctx.host_name();
            let procs = scan::Procs::read();
            let Some(p) = procs.0.get(pid) else {
                bail!("pid {pid}: {}", kill::GONE);
            };
            let Some(started) = p.started else {
                bail!("pid {pid}: no start time; a keep cannot pin it against pid reuse");
            };
            let Some(cwd) = p
                .cwd
                .clone()
                .or_else(|| scan::cwd_of(*pid))
                .map(|c| scan::real(&c))
            else {
                bail!("pid {pid}: where it runs is unreadable — whose process is this?");
            };
            let state = ctx.state().await?;
            let trees: Vec<String> = state
                .worktrees
                .values()
                .filter(|w| w.state.host == host)
                .map(|w| scan::real(&w.state.path))
                .collect();
            let assigned: Vec<(String, Option<String>)> = state
                .assigned_worktrees(&host)
                .into_iter()
                .map(|(a, t)| (a, t.map(|t| scan::real(&t))))
                .collect();
            let me = ctx.me().await?;
            let known = |id: &str| state.agents.contains_key(id);
            kill::keep_parties(&me.id, &me.id, &known).map_err(|e| anyhow::anyhow!("{e}"))?;
            let tree_owner = kill::tree_owner(&assigned, &trees, &cwd);
            // --for resolves like tell's agent names, and only where it applies: a short name
            // names an up agent, a full id needs no lookup, an unknown name is refused.
            let for_agent = match (tree_owner.is_none(), for_agent) {
                (true, Some(name)) => Some(ctx.resolve_agent(name).await?),
                _ => for_agent.clone(),
            };
            let owner = kill::keep_owner(
                *pid,
                tree_owner,
                for_agent.as_deref(),
                &me.id,
                state.roles.get(&me.id).map(|r| r.level),
                |o| state.chain(o).contains(&me.id.as_str()),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?;
            kill::keep_parties(&me.id, &owner, &known).map_err(|e| anyhow::anyhow!("{e}"))?;
            ctx.write(Envelope::new(
                me,
                &ctx.cli.project,
                Known::ProcessKept(ProcessKept {
                    host,
                    pid: *pid,
                    agent: owner,
                    why: why.clone(),
                    until: *until,
                    started,
                    cwd: Some(cwd),
                }),
            ))
            .await?;
        }
        Cmd::Run { detach: _, cmd } => {
            use std::os::unix::process::CommandExt;
            let actor = ctx.me().await?;
            if actor.kind != ActorKind::Agent {
                bail!("agent-fleet run --detach: only an agent may record a detached job");
            }
            let (prog, args) = cmd
                .split_first()
                .context("agent-fleet run --detach -- <command> [args…]")?;
            // The log file's name wants the child's pid: open a temporary one, rename after
            // the spawn.
            let dir = ctx.paths.dir.join("run");
            std::fs::create_dir_all(&dir)?;
            let tmp = dir.join(format!(".tmp-{}", ulid::Ulid::new()));
            let out = std::fs::File::create(&tmp)?;
            let err = out.try_clone()?;
            let mut c = std::process::Command::new(prog);
            // Its own session, so its own process group too (pid == pgid == sid): the session
            // is the job's subtree alone, never the caller's terminal or pane (#470). No
            // stdin, output to the log. The job mark is `AGENT_FLEET_JOB` —
            // `AGENT_FLEET_AGENT` is the human's CLI identity and attributes nobody.
            // SAFETY: setsid is async-signal-safe and touches no memory of this process.
            unsafe {
                c.pre_exec(|| {
                    if libc::setsid() < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            c.args(args)
                .env("AGENT_FLEET_JOB", &actor.id)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::from(out))
                .stderr(std::process::Stdio::from(err));
            let child = c.spawn().with_context(|| format!("run {prog}"))?;
            let pid = child.id();
            let log = dir.join(format!("{pid}.log"));
            let log = std::fs::rename(&tmp, &log).map_or(tmp.clone(), |_| log);
            drop(child); // never waited on: it outlives this command
            // The record pins the leader by its start time; a job that died at once — or
            // whose start cannot be read — cannot be attributed and is stopped, not left
            // running as a stray.
            let leader = scan::Procs::read().0.get(&pid).cloned();
            let started = leader.as_ref().and_then(|p| p.started);
            let Some(started) = started else {
                unsafe { libc::kill(-(pid as i32), libc::SIGTERM) };
                bail!("the detached job's start time could not be read; it was stopped");
            };
            let body = Known::ProcessDetached(ProcessDetached {
                host: ctx.host_name(),
                pid,
                agent: actor.id.clone(),
                cmd: Some(cmd.join(" ")),
                started: Some(started),
                // Its own session, which outlives the leader (#470); only when it is one.
                sid: leader.and_then(|p| p.sid).filter(|&s| s == pid),
            });
            if let Err(e) = ctx
                .write(Envelope::new(actor, &ctx.cli.project, body))
                .await
            {
                // Unrecorded it still carries the env marker, but the group must not run on
                // without its handle: stop it.
                unsafe { libc::kill(-(pid as i32), libc::SIGTERM) };
                return Err(e.context("proc.detached not written; the job was stopped"));
            }
            println!("detached {pid} (group {pid}): {}", cmd.join(" "));
            println!("log: {}", log.display());
        }
        Cmd::Resource { cmd } => {
            let (name, host, resources, max, until) = match cmd {
                ResourceCmd::Limit {
                    name,
                    resources,
                    max,
                    until,
                    host,
                } => (name, host, resources.clone(), *max, *until),
                ResourceCmd::Unlimit { name, host } => (name, host, Vec::new(), 0, None),
            };
            let body = Known::ResourceLimit(ResourceLimit {
                host: host.clone().unwrap_or_else(|| ctx.host_name()),
                name: name.clone(),
                resources,
                max,
                until,
            });
            let e = Envelope::new(ctx.me().await?, &ctx.cli.project, body);
            ctx.write(e).await?;
        }
        Cmd::Unblock { blocker, note } => {
            let e = Envelope::new(
                ctx.me().await?,
                &ctx.cli.project,
                Known::BlockerResolved(BlockerResolved { note: note.clone() }),
            );
            ctx.write(e.re(blocker)).await?;
        }
        Cmd::Ask {
            cmd: sub,
            task,
            question,
            options,
            recommendation,
            context,
        } => match sub {
            Some(AskCmd::Ls) => print!("{}", ui::asks(&ctx.state().await?, now)),
            Some(AskCmd::Withdraw { ask, reason }) => {
                let id = ctx.ask_id(ask).await?;
                let e = Envelope::new(
                    ctx.me().await?,
                    &ctx.cli.project,
                    Known::AskWithdrawn(AskWithdrawn {
                        reason: reason.clone(),
                    }),
                );
                ctx.write(e.re(&id)).await?;
            }
            None => {
                let (Some(task), Some(question)) = (task, question) else {
                    bail!("raise an ask: agent-fleet ask <task> <question>");
                };
                let body = AskRaised {
                    question: question.clone(),
                    options: options.clone(),
                    recommendation: recommendation.clone(),
                    context: context.clone(),
                    cause: None,
                };
                ctx.task_event(task, Known::AskRaised(body)).await?;
            }
        },
        Cmd::Role {
            agent,
            level,
            lead,
            domain,
            clear,
        } => {
            let id = ctx.role_agent(agent).await?;
            if let (None, false) = (level, clear) {
                print!("{}", ui::role(&ctx.state().await?, &id, now));
                return Ok(());
            }
            let me = ctx.me().await?;
            let data = if *clear {
                AgentRole {
                    agent: id,
                    level: None,
                    lead: None,
                    domain: None,
                }
            } else {
                let level = level.unwrap();
                let lead = if level == Level::RootCoordinator {
                    if lead.is_some() {
                        bail!("a root-coordinator takes no lead; drop --lead");
                    }
                    None
                } else {
                    match lead {
                        Some(l) => Some(ctx.role_agent(l).await?),
                        None if id != me.id => Some(me.id.clone()),
                        None => bail!("who does {id} report to? a {level} needs --lead <agent>"),
                    }
                };
                AgentRole {
                    agent: id,
                    level: Some(level),
                    lead,
                    domain: domain.clone(),
                }
            };
            ctx.write(Envelope::new(me, &ctx.cli.project, Known::AgentRole(data)))
                .await?;
        }
        Cmd::Spawn {
            target,
            title,
            scope,
            name,
            branch,
            in_place,
            brief: brief_file,
            profile,
            host,
            level,
            expect,
            set,
            dry_run,
            no_wait,
            no_queue,
            queued,
        } => {
            let (repo, issue_n) = spawn::parse_target(target)?;
            let issue = match (issue_n, title) {
                (Some(_), Some(_)) => bail!("--title is for a target with no issue"),
                (Some(n), None) => spawn::gh_issue(&repo, n).await?,
                (None, Some(t)) => spawn::Issue {
                    repo: repo.clone(),
                    title: t.clone(),
                    labels: Vec::new(),
                },
                (None, None) => bail!("{repo} names no issue: say what the work is with --title"),
            };
            let (cfg, cfg_dir) = spawn::find_for(&ctx.cli.instance, &repo)?;
            // With no fleet state, caps and quotas are consulted as empty — say so.
            let (state, note) = ctx.snapshot_state().await.unwrap_or_else(|e| {
                (
                    State::default(),
                    Some(format!(
                        "no fleet state ({e:#}); caps and quotas not consulted"
                    )),
                )
            });
            if let Some(n) = note {
                eprintln!("agent-fleet: {n}");
            }
            let d = match spawn::decide(
                &cfg,
                &issue,
                &spawn::Overrides {
                    profile: profile.as_deref(),
                    host: host.as_deref(),
                    level: *level,
                },
                &state,
                &ctx.host_name(),
            ) {
                Ok(d) => d,
                Err(e) if e.downcast_ref::<spawn::OverLimits>().is_some() && !*dry_run => {
                    if *no_queue {
                        eprintln!("agent-fleet: {e:#}");
                        std::process::exit(queued::EXIT_OVER_LIMITS);
                    }
                    // Kept, not lost (#374): this host retries it until the limits allow.
                    let me = ctx
                        .me()
                        .await
                        .map_err(|m| anyhow::anyhow!("{e:#}; not queued: {m:#}"))?;
                    let target_ref = match issue_n {
                        Some(n) => format!("{repo}#{n}"),
                        None => repo.clone(),
                    };
                    match queued::admit(
                        &state,
                        &ctx.host_name(),
                        &target_ref,
                        issue_n.is_some(),
                        Utc::now(),
                    ) {
                        Err(why) => bail!("{e:#}; not queued: {why}"),
                        Ok(Some(id)) => {
                            println!(
                                "already queued {target_ref} ({id}): {e:#}; `agent-fleet unqueue {id}` drops it"
                            );
                            return Ok(());
                        }
                        Ok(None) => {}
                    }
                    let args = queued::kept_args(
                        std::env::args().skip(1),
                        &ctx.cli.instance,
                        &ctx.cli.project,
                    );
                    let dir = std::env::current_dir()?.display().to_string();
                    let reason = format!("{e:#}");
                    let body = Known::SpawnQueued(SpawnQueued {
                        target: target_ref.clone(),
                        args,
                        host: ctx.host_name(),
                        dir,
                        reason: reason.clone(),
                    });
                    let id = ctx
                        .write(Envelope::new(me, spawn::task_project(&repo), body))
                        .await?;
                    let place = ctx
                        .client()?
                        .state()
                        .await
                        .ok()
                        .and_then(|s| queued::place(&s, &id))
                        .map_or_else(String::new, |p| format!(", place {p}"));
                    println!(
                        "queued {target_ref} ({id}{place}): {reason}; {} retries it for up to 2 h (`agent-fleet unqueue {id}` drops it)",
                        ctx.host_name()
                    );
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
            let prof = &cfg.profiles[&d.profile];
            let name = name.clone().unwrap_or_else(|| match issue_n {
                Some(n) => format!("{}{n}", prof.prefix),
                // herdr caps an agent name at 32 characters.
                None => format!(
                    "{}{}",
                    prof.prefix,
                    spawn::title_slug(&issue.title, 32usize.saturating_sub(prof.prefix.len()))
                ),
            });
            if let Some(why) = spawn::name_problem(&name) {
                bail!("{why}");
            }
            let branch = branch.clone().unwrap_or_else(|| name.clone());
            let agent = format!("agent:{}/{}/{name}", d.host, cfg.session);
            if state.agents.contains_key(&agent) {
                bail!("{agent} is already up");
            }
            if state.spawns.values().any(|s| {
                s.result().is_none()
                    && s.request.agent == agent
                    && Utc::now() - s.since <= spawn::REQUEST_MAX_AGE
            }) {
                bail!("a spawn for {agent} is already pending");
            }
            let me = ctx.me().await;
            let lead = match &me {
                Ok(a) => a.id.clone(),
                Err(_) if *dry_run => "?".into(),
                Err(e) => return Err(anyhow::anyhow!("{e:#}")),
            };
            let task = match issue_n {
                Some(n) => spawn::task_id(&repo, n),
                None => spawn::title_task_id(&repo, &name),
            };
            let target_ref = match issue_n {
                Some(n) => format!("{repo}#{n}"),
                None => repo.clone(),
            };
            let mut vals = cfg.vars.clone();
            for (k, v) in set {
                vals.insert(k.clone(), v.clone());
            }
            for (k, v) in [
                ("NAME", name.as_str()),
                ("KIND", d.profile.as_str()),
                ("PROGRAM", prof.kind.as_str()),
                ("SLUG", repo.as_str()),
                ("ISSUE", &issue_n.map_or(String::new(), |n| n.to_string())),
                ("REF", target_ref.as_str()),
                ("TASK", task.as_str()),
                ("TITLE", issue.title.as_str()),
                ("BRANCH", branch.as_str()),
                ("SCOPE", scope.as_deref().unwrap_or("")),
                ("HOST", d.host.as_str()),
                ("LEVEL", &d.level.to_string()),
                ("LEAD", &spawn::lead_name(&state, &lead)),
                ("HANDOFF", ""),
            ] {
                vals.insert(k.into(), v.to_string());
            }
            let src = std::fs::read_to_string(cfg_dir.join(&cfg.brief))
                .with_context(|| format!("read {}", cfg_dir.join(&cfg.brief).display()))?;
            let brief = spawn::render(spawn::brief_body(&src), &vals)?;
            let machine = spawn::machine_dir(&ctx.cli.instance)
                .context("no user config dir; set AGENT_FLEET_CONFIG_DIR")?;
            let brief = match brief_file {
                Some(f) => std::fs::read_to_string(f)
                    .with_context(|| format!("read brief {}", f.display()))?,
                None => setup::brief_for(d.level, brief, &machine)?,
            };
            if brief.trim().is_empty() {
                bail!("the brief is empty");
            }
            if *dry_run {
                println!("spawn {target_ref} \"{}\"", issue.title);
                println!("rule      {}", d.why);
                println!("config    {}", cfg_dir.join("fleet.toml").display());
                println!("profile   {} (kind {})", d.profile, prof.kind);
                println!("host      {}", d.host);
                println!("session   {}", cfg.session);
                println!("name      {name}");
                println!("branch    {branch}");
                println!("level     {}", d.level);
                println!("lead      {lead}");
                println!("task      {task}");
                println!("--- brief ---");
                print!("{brief}");
                return Ok(());
            }
            let events = match expect {
                Some(_) => Vec::new(),
                None => ctx.events().await?,
            };
            let expect = slow::resolve(
                &events,
                Utc::now(),
                &d.profile,
                expect.map(|s| s as u64),
                &cfg.slow,
            );
            println!(
                "spawn {target_ref} → {} ({}) on {} as {name} · {}",
                d.profile, prof.kind, d.host, d.why
            );
            let me = me.map_err(|e| anyhow::anyhow!("{e:#}"))?;
            // A queue retry that runs twice (its claim went stale with the hub unreachable)
            // repeats the task writes below; only the first request counts.
            if !state.tasks.contains_key(&task) {
                let created = Envelope::new(
                    me.clone(),
                    spawn::task_project(&repo),
                    Known::TaskCreated(TaskCreated {
                        title: issue.title.clone(),
                        url: issue_n.map(|n| format!("https://github.com/{repo}/issues/{n}")),
                    }),
                );
                ctx.client()?.write_exclusive(&created.task(&task)).await?;
            }
            // What the waiting CLI may still need to assign with (a host older than #376).
            let assign = Envelope::new(
                me.clone(),
                spawn::task_project(&repo),
                Known::TaskAssigned(TaskAssigned {
                    expect: Some(expect),
                    agent: agent.clone(),
                    lead: Some(lead.clone()),
                }),
            )
            .task(&task);
            let agent_id = agent.clone();
            let req = SpawnRequested {
                name,
                agent,
                host: d.host.clone(),
                session: cfg.session.clone(),
                repo: repo.clone(),
                issue: issue_n,
                branch,
                profile: d.profile.clone(),
                brief,
                level: Some(d.level),
                lead: Some(lead),
                worktree: None,
                replaces: None,
                in_place: *in_place,
                expect: Some(expect),
                why: d.why.clone(),
            };
            let request = spawn_request(me, &ctx.cli.project, req, queued.as_deref());
            let id = ctx.write(request).await?;
            // The host assigns the task on an ok `spawn.result`, issue or not (#376).
            if !no_wait {
                spawn::wait_result(&ctx.client()?, &id).await?;
                // The host only logs a failed assignment: say it here, where someone reads it.
                // An unowned open task is assigned here, for a host older than #376; a 409 then
                // means the host did it after all.
                let state = ctx.client()?.state().await.ok();
                let owner = state.as_ref().and_then(|s| {
                    s.tasks
                        .get(&task)
                        .and_then(|t| t.owner().map(str::to_string))
                });
                let may_assign = spawn_fallback_may_assign(state.as_ref(), &task);
                match owner.as_deref() {
                    Some(o) if o == agent_id => {}
                    None if may_assign => match ctx.client()?.write_exclusive(&assign).await {
                        Ok(_) => println!("task.assigned {task}"),
                        Err(e)
                            if e.downcast_ref::<client::Refused>()
                                .is_some_and(|r| r.status == reqwest::StatusCode::CONFLICT) => {}
                        Err(e) => eprintln!("warning: {task} is not assigned to {agent_id}: {e:#}"),
                    },
                    None => eprintln!(
                        "warning: {task} is not assigned to {agent_id}: the hub did not prove it open and unowned"
                    ),
                    Some(o) => eprintln!(
                        "warning: {task} is not assigned to {agent_id}: {o} holds it; the host's log says why"
                    ),
                }
            }
        }
        Cmd::Unqueue { id } => {
            let state = ctx.state().await?;
            let Some(q) = state.queued.get(id) else {
                bail!("no queued spawn {id} (`agent-fleet ps` lists them)");
            };
            let me = ctx.me().await?;
            if me.id != q.by {
                bail!("{id} was queued by {}; only it can drop it", q.by);
            }
            if let crate::queued::Phase::Left { outcome, .. } = &q.phase {
                bail!("{id} already left the queue: {outcome:?}");
            }
            let body = Known::SpawnUnqueued(SpawnUnqueued {
                outcome: Unqueued::Dropped,
                detail: format!("dropped by {}", me.id),
            });
            let project = q.project.clone();
            let target = q.request.target.clone();
            ctx.write(Envelope::new(me, project, body).re(id)).await?;
            // The write is not the drop: a start may have folded first, or it may be spooled.
            let after = ctx.state().await?;
            println!("{}", unqueue_report(&after, id, &target)?);
        }
        Cmd::Handoff { agent, to, note } => {
            let state = ctx.state().await?;
            let Some(sp) = spawn::find_spawn(&state, agent).cloned() else {
                bail!("{agent} has no spawn record; it was not spawned by the fleet");
            };
            if spawn::replacement_open(&state, &sp.request.agent) {
                bail!("{} was already handed off", sp.request.name);
            }
            let (cfg, cfg_dir) = spawn::find_for(&ctx.cli.instance, &sp.request.repo)?;
            let to = match to {
                Some(t) => t.clone(),
                None => cfg
                    .profiles
                    .get(&sp.request.profile)
                    .and_then(|p| p.fallback.clone())
                    .with_context(|| {
                        format!(
                            "profile {:?} has no fallback; pass --to",
                            sp.request.profile
                        )
                    })?,
            };
            let title = match sp.request.issue {
                Some(i) => spawn::gh_issue(&sp.request.repo, i)
                    .await
                    .map(|x| x.title)
                    .unwrap_or_else(|_| format!("#{i}")),
                None => String::new(),
            };
            let mut req = spawn::handoff_request(
                &state,
                &cfg,
                &cfg_dir,
                &sp,
                &to,
                note.as_deref().unwrap_or(""),
                &title,
                spawn::machine_dir(&ctx.cli.instance).as_deref(),
            )?;
            spawn::canonicalize_worktree_at_writer(&mut req, &ctx.host_name());
            if state.agents.contains_key(&req.agent) {
                bail!("{} is already up", req.agent);
            }
            let id = ctx
                .write(Envelope::new(
                    ctx.me().await?,
                    &sp.project,
                    Known::SpawnRequested(Box::new(req)),
                ))
                .await?;
            spawn::wait_result(&ctx.client()?, &id).await?;
        }
        Cmd::Retire {
            agent,
            worktree,
            decide,
            replace_lead,
        } => {
            if let Some(wt) = worktree {
                let state = ctx.state().await?;
                let done = retire::run_path(&retire::PathArgs {
                    state: &state,
                    wt,
                    host: &ctx.host_name(),
                    decide: *decide,
                    machine: spawn::machine_dir(&ctx.cli.instance),
                    data_dir: &ctx.paths.dir,
                })
                .await;
                if done.ok {
                    println!("{}", done.text);
                } else {
                    eprintln!("{}", done.text);
                    std::process::exit(1);
                }
                return Ok(());
            }
            let agent = agent.as_ref().expect("clap requires one of them");
            let state = ctx.state().await?;
            let host = ctx.host_name();
            let Some(sp) = spawn::find_spawn(&state, agent).cloned() else {
                // The record aged out (#390): an up agent here whose first cwd is a tree the
                // fleet made for it still retires by name.
                let Some(u) =
                    retire::unrecorded(&state, agent, &host).map_err(anyhow::Error::msg)?
                else {
                    bail!(
                        "{agent} has no spawn record and no tree the fleet made for it can be shown here; `agent-fleet retire --worktree <path>` retires a tree by path"
                    );
                };
                let sock = std::env::var_os("HERDR_SOCKET_PATH").map(PathBuf::from);
                let done = retire::run_unrecorded(
                    &u,
                    &retire::PathArgs {
                        state: &state,
                        wt: &u.tree,
                        host: &host,
                        decide: *decide,
                        machine: spawn::machine_dir(&ctx.cli.instance),
                        data_dir: &ctx.paths.dir,
                    },
                    sock.as_deref(),
                )
                .await;
                if done.ok {
                    println!("{}", done.text);
                } else {
                    eprintln!("{}", done.text);
                    std::process::exit(1);
                }
                return Ok(());
            };
            // A domain-lead or root-coordinator is a standing lead: its retire is fleet
            // business, never a silent local close. It always goes through the hub, even on the
            // agent's own host, so the log carries the refused `retire.result` or the request's
            // `replace_lead` reason — only the host may write a retire's result.
            let standing = matches!(
                state.roles.get(&sp.request.agent).map(|r| r.level),
                Some(event::Level::DomainLead | event::Level::RootCoordinator)
            );
            // The agent's host runs the retire: its herdr socket closes the pane, its checkout
            // and hook retire the tree. From any other host the request goes through the hub.
            if sp.request.host != host || standing {
                // A short name is reused across hosts: never retire a remote agent by a name that
                // also names another one.
                let mut same: Vec<&str> = state
                    .spawns
                    .values()
                    .filter(|o| spawn::short(&o.request.agent) == agent.as_str())
                    .map(|o| o.request.agent.as_str())
                    .collect();
                same.sort();
                same.dedup();
                if same.len() > 1 {
                    bail!(
                        "{agent} names {} agents ({}): use the full id",
                        same.len(),
                        same.join(", ")
                    );
                }
                let body = Known::RetireRequested(event::RetireRequested {
                    agent: sp.request.agent.clone(),
                    host: sp.request.host.clone(),
                    decide: decide.map(|d| d.to_string()),
                    rule: None,
                    replace_lead: replace_lead.clone(),
                });
                if standing && replace_lead.is_none() {
                    // The answer is the standing-lead refusal, and the host's `retire.result`
                    // is the logged refusal: don't hold the operator on a host that may be
                    // down. Best-effort — the refusal stands whether the write lands or not.
                    if let Err(e) = ctx
                        .write(Envelope::new(ctx.me().await?, &sp.project, body))
                        .await
                    {
                        eprintln!("the refusal was not logged: {e:#}");
                    }
                    eprintln!("standing lead; leads are not retired");
                    std::process::exit(1);
                }
                let id = ctx
                    .write(Envelope::new(ctx.me().await?, &sp.project, body))
                    .await?;
                eprintln!(
                    "{agent} runs on {}: asked its host to retire it",
                    sp.request.host
                );
                let done = retire::wait_result(&ctx.client()?, &id).await?;
                if done.ok {
                    println!("{}", done.text);
                } else {
                    eprintln!("{}", done.text);
                    std::process::exit(1);
                }
                return Ok(());
            }
            let here = retire::Here {
                state: &state,
                sp: &sp,
                host: &host,
                decide: *decide,
                replace_lead: replace_lead.as_deref(),
                machine: spawn::machine_dir(&ctx.cli.instance),
                cwd_checkout: git_toplevel().ok().map(PathBuf::from),
                data_dir: &ctx.paths.dir,
                sock: std::env::var_os("HERDR_SOCKET_PATH").map(PathBuf::from),
                recheck: None,
            };
            let done = retire::run_here(&here).await;
            let (agent, repo) = (&sp.request.agent, &sp.request.repo);
            let sweeps = retire::sweep_requests(&state, agent, repo, &host, now, done.outcome);
            let mut asked = Vec::new();
            // The retire is done: no identity to write with must not lose its line.
            let me = if sweeps.is_empty() {
                None
            } else {
                ctx.me()
                    .await
                    .inspect_err(|e| {
                        eprintln!("no other host was asked to take {agent}'s trees: {e:#}")
                    })
                    .ok()
            };
            for r in sweeps.into_iter().filter(|_| me.is_some()) {
                let there = r.host.clone();
                let actor = me.clone().expect("filtered");
                match ctx
                    .write(Envelope::new(actor, &sp.project, Known::TreesRequested(r)))
                    .await
                {
                    Ok(id) => asked.push((there, id)),
                    Err(e) => eprintln!("{there} was not asked to take {agent}'s trees: {e:#}"),
                }
            }
            if let Some(body) = done.blocked
                && let Err(e) = ctx
                    .write(Envelope::new(
                        ctx.me().await?,
                        &ctx.cli.project,
                        Known::MsgSent(body),
                    ))
                    .await
            {
                eprintln!("the lead was not told: {e:#}");
            }
            if done.ok {
                println!("{}", done.text);
                for line in retire::wait_sweeps(&ctx.client()?, &asked).await {
                    println!("{line}");
                }
            } else {
                eprintln!("{}", done.text);
                std::process::exit(1);
            }
        }
        Cmd::Verdict {
            target,
            verdict,
            sha,
        } => {
            let (repo, Some(pr)) = spawn::parse_target(target)? else {
                bail!("not <owner/repo>#<pr>: {target}");
            };
            let v = match verdict.to_ascii_lowercase().as_str() {
                "ready" => event::Verdict::Ready,
                "changes" => event::Verdict::Changes,
                _ => bail!("the verdict is READY or CHANGES, not {verdict:?}"),
            };
            if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
                bail!("{sha:?} is not the head's full sha (40 hex digits)");
            }
            let me = ctx.pane_pinned_me().await?;
            ctx.write(Envelope::new(
                me.clone(),
                &ctx.cli.project,
                Known::ReviewVerdict(event::ReviewVerdict {
                    repo: repo.clone(),
                    pr,
                    sha: sha.clone(),
                    verdict: v,
                    at_head: None,
                }),
            ))
            .await?;
            // The fold judges the writer, so a verdict is only a verdict when the fold keeps
            // it — a refused one's comment is never posted, and a kept refused record names
            // its reason.
            let key = state::State::verdict_key(&repo, pr);
            let s = ctx.state().await.with_context(|| {
                format!("wrote the verdict but cannot confirm the fold keeps it: {key}")
            })?;
            use crate::pr_lifecycle::VerdictState;
            let is_mine = |at: &str, by: &str, kept: event::Verdict| {
                by == me.id && kept == v && at.eq_ignore_ascii_case(sha)
            };
            match s.verdict_of(&repo, pr) {
                Some(VerdictState::Ready { sha: at, by, .. })
                    if is_mine(at, by, event::Verdict::Ready) => {}
                Some(VerdictState::Changes { sha: at, by, .. })
                    if is_mine(at, by, event::Verdict::Changes) => {}
                Some(VerdictState::Refused { by, why, .. }) if by == &me.id => {
                    bail!("the verdict is refused: {why}")
                }
                Some(VerdictState::Ready { sha: at, by, .. }) => bail!(
                    "the kept verdict for {key} is READY at {} by {by}; this one counts for nothing",
                    &at[..8.min(at.len())]
                ),
                Some(VerdictState::Changes { sha: at, by, .. }) => bail!(
                    "the kept verdict for {key} is CHANGES at {} by {by}; this one counts for nothing",
                    &at[..8.min(at.len())]
                ),
                Some(VerdictState::Refused { by, why, .. }) => bail!(
                    "the kept verdict for {key} is a refused one by {by} ({why}); this one counts for nothing"
                ),
                Some(VerdictState::None) | None => bail!(
                    "the verdict is not in the hub's fold yet; the event is logged — retry to confirm it lands"
                ),
            }
            let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
            // The trail names only the agent's short name: the full id carries a hostname
            // this public repository must not get.
            let short = me.id.rsplit('/').next().unwrap_or(&me.id);
            merge::post_verdict(&gh, &repo, pr, v, sha, short).await?;
        }
        Cmd::ReviewPosted {
            target,
            sha,
            findings,
        } => {
            let (repo, Some(pr)) = spawn::parse_target(target)? else {
                bail!("not <owner/repo>#<pr>: {target}");
            };
            if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
                bail!("{sha:?} is not the head's full sha (40 hex digits)");
            }
            let me = ctx.pane_pinned_me().await?;
            ctx.write(Envelope::new(
                me.clone(),
                &ctx.cli.project,
                Known::ReviewPosted(event::ReviewPosted {
                    repo: repo.clone(),
                    pr,
                    sha: sha.clone(),
                    findings: *findings,
                }),
            ))
            .await?;
            let s = ctx.state().await.with_context(|| {
                format!("wrote the review but cannot confirm the fold keeps it: {repo}#{pr}")
            })?;
            match review_post_outcome(s.open_pr(&repo, pr), &me.id, sha, *findings) {
                Ok(None) => {}
                Ok(Some(note)) => eprintln!("{repo}#{pr}: {note}"),
                Err(why) => bail!("{repo}#{pr}: {why}"),
            }
        }
        Cmd::Merge {
            target,
            sha,
            allow_pin_rewind,
            skip_review,
        } => {
            let (repo, Some(pr)) = spawn::parse_target(target)? else {
                bail!("not <owner/repo>#<pr>: {target}");
            };
            let gh = std::env::var("AGENT_FLEET_GH").unwrap_or_else(|_| "gh".into());
            let cfg = merge::plan(&gh, &repo, pr).await?;
            let host = ctx.host_name();
            if let Some(there) = cfg.host.filter(|h| *h != host) {
                let body = Known::MergeRequested(event::MergeRequested {
                    repo: repo.clone(),
                    pr,
                    sha: sha.clone(),
                    host: there.clone(),
                    allow_pin_rewind: allow_pin_rewind.clone(),
                    skip_review: skip_review.clone(),
                });
                let id = ctx
                    .write(Envelope::new(ctx.me().await?, &ctx.cli.project, body))
                    .await?;
                eprintln!("{repo}#{pr} merges on {there} ([merge] host): asked it");
                let done = merge::wait_result(&ctx.client()?, &id).await?;
                if done.ok {
                    println!("{}", done.text);
                } else {
                    eprintln!("{}", done.text);
                    std::process::exit(1);
                }
                return Ok(());
            }
            let machine = spawn::machine_dir(&ctx.cli.instance);
            let here = git_toplevel().ok().map(PathBuf::from);
            let co = || merge::checkout(&repo, machine.as_deref(), here.clone());
            let hub = ctx.state().await.ok();
            let hub_now = {
                let client = ctx.client().ok();
                move || {
                    let client = client.clone();
                    Box::pin(async move {
                        match client {
                            Some(c) => c.state().await.ok(),
                            None => None,
                        }
                    })
                        as std::pin::Pin<
                            Box<dyn std::future::Future<Output = Option<State>> + Send>,
                        >
                }
            };
            let ask = merge::Ask {
                gh: &gh,
                host: &host,
                repo: &repo,
                pr,
                sha,
                allow_pin_rewind: allow_pin_rewind.as_deref(),
                skip_review: skip_review.as_deref(),
                hub: hub.as_ref(),
                hub_now: Some(&hub_now),
                checkout: &co,
                tick: std::time::Duration::from_secs(1),
            };
            match merge::run(&ask, &|l| eprintln!("{l}")).await {
                Ok(m) => {
                    println!("{}", merge::merged_line(&repo, pr, &m));
                    if let Some(done) = merge::terminal_done(&repo, pr, m, skip_review.as_deref()) {
                        let body = Known::MergeDone(done);
                        if let Err(e) = async {
                            ctx.write(Envelope::new(ctx.me().await?, &ctx.cli.project, body))
                                .await
                        }
                        .await
                        {
                            eprintln!("merged, but merge.done was not logged: {e:#}");
                        }
                    } else {
                        eprintln!("{}", merge::queued_note(&repo, pr, sha));
                    }
                }
                Err(e) => {
                    // A closed PR's merge lifecycle is over: spend its kept verdict and
                    // implementer binding, as a merge does.
                    if e.downcast_ref::<merge::NotOpen>().is_some() {
                        let body = Known::MergeDone(event::MergeDone {
                            repo: repo.clone(),
                            pr,
                            sha: sha.clone(),
                            commit: None,
                            skip_review: None,
                        });
                        if let Err(e) = async {
                            ctx.write(Envelope::new(ctx.me().await?, &ctx.cli.project, body))
                                .await
                        }
                        .await
                        {
                            eprintln!("merge.done was not logged: {e:#}");
                        }
                    }
                    eprintln!("{e:#}");
                    std::process::exit(1);
                }
            }
        }
        Cmd::Read => {
            let me = ctx.me().await?;
            let state = ctx.state().await?;
            let now = chrono::Utc::now();
            let mail = state.unread_for(&me.id, now);
            if mail.is_empty() {
                println!("no unread tells");
            }
            for (id, m) in &mail {
                println!("{}", ui::mail_line(id, m));
            }
            for ack in read_acks(&state, &me, &ctx.cli.project, now) {
                ctx.write(ack).await?;
            }
        }
        Cmd::Sent => {
            let me = ctx.me().await?;
            let state = ctx.state().await?;
            print!("{}", ui::outbox(&state, &me.id, chrono::Utc::now()));
        }
        Cmd::Broadcast {
            all,
            repo,
            holders,
            host,
            leads,
            kind,
            reference,
            text,
        } => {
            let audience = match (all, repo, holders, host, leads) {
                (true, None, None, None, false) => broadcast::Audience::All,
                (false, Some(r), None, None, false) => broadcast::Audience::Repo(r.clone()),
                (false, None, Some(h), host, false) => broadcast::Audience::Holders {
                    resource: h.clone(),
                    host: host.clone(),
                },
                (false, None, None, Some(h), false) => broadcast::Audience::Host(h.clone()),
                (false, None, None, None, true) => broadcast::Audience::Leads,
                _ => bail!(
                    "name exactly one audience: --all, --repo, --holders [--host], --host or --leads"
                ),
            };
            let (state, replica) = ctx.snapshot_state().await?;
            if let Some(note) = &replica {
                eprintln!("agent-fleet: {note}");
            }
            let me = ctx.me().await?;
            let checkouts = match spawn::machine_dir(&ctx.cli.instance) {
                Some(d) => setup::registered(&d)?,
                None => Default::default(),
            };
            let out = broadcast::resolve(&state, &audience, &me.id, &checkouts);
            if out.to.is_empty() {
                bail!(
                    "nobody to tell: no agent that is up matches {}{}",
                    audience.via(),
                    if out.skipped > 0 {
                        format!(" (skipped {} outside the tree)", out.skipped)
                    } else {
                        String::new()
                    }
                );
            }
            let said = text.join(" ");
            let via = audience.via();
            if me.kind == event::ActorKind::Agent && !broadcast::may_broadcast(&state, &me.id) {
                let Some(ask) =
                    broadcast::forward(&state, &me.id, &via, out.to.len(), kind, reference, &said)
                else {
                    bail!("no lead or coordinator to forward the proposed broadcast to");
                };
                let lead = ask.to.clone();
                ctx.write(Envelope::new(me, &ctx.cli.project, Known::MsgSent(ask)))
                    .await?;
                println!(
                    "not sent: only the coordinator and domain leads broadcast; proposed to {} as an ASK ({} agents, {via})",
                    short(&lead),
                    out.to.len()
                );
                return Ok(());
            }
            let group = ulid::Ulid::new().to_string();
            let letters = broadcast::letters(&out.to, &via, &me.id, kind, reference, &said, &group);
            let total = letters.len();
            let mut failed = Vec::new();
            for m in letters {
                let to = m.to.clone();
                if let Err(e) = ctx
                    .write(Envelope::new(
                        me.clone(),
                        &ctx.cli.project,
                        Known::MsgSent(m),
                    ))
                    .await
                {
                    failed.push(format!("{} ({e:#})", short(&to)));
                }
            }
            if !failed.is_empty() {
                bail!(
                    "broadcast {group}: {}/{total} written; failed: {}",
                    total - failed.len(),
                    failed.join(", ")
                );
            }
            let names = out
                .to
                .iter()
                .map(|a| short(a))
                .collect::<Vec<_>>()
                .join(", ");
            let skipped = if out.skipped == 0 {
                String::new()
            } else {
                format!("; skipped {} outside the tree", out.skipped)
            };
            println!("broadcast {group}: {total} agents ({via}): {names}{skipped}");
        }
        Cmd::Tell {
            agent,
            kind,
            reference,
            text,
            force,
        } => {
            let (state, replica) = ctx.snapshot_state().await?;
            if let Some(note) = &replica {
                eprintln!("agent-fleet: {note}");
            }
            let to = tell_to(&state, agent)?;
            let said = text.join(" ");
            {
                let me = ctx.me().await?;
                if me.kind == event::ActorKind::Agent
                    && broadcast::is_loop(
                        &state,
                        &me.id,
                        &to,
                        kind,
                        reference,
                        &said,
                        chrono::Utc::now(),
                    )
                {
                    let n = broadcast::LOOP_LIMIT;
                    match broadcast::loop_forward(
                        &state,
                        &me.id,
                        kind,
                        reference,
                        &said,
                        chrono::Utc::now(),
                    ) {
                        Some(ask) => {
                            let lead = ask.to.clone();
                            ctx.write(Envelope::new(me, &ctx.cli.project, Known::MsgSent(ask)))
                                .await?;
                            println!(
                                "not sent: the same {kind} already went to {n} other agents; forwarded to {} as an ASK",
                                short(&lead)
                            );
                        }
                        None => println!(
                            "not sent: the same {kind} already went to {n} other agents and your lead was told; a broadcast is for them to send"
                        ),
                    }
                    return Ok(());
                }
            }
            let busy = state
                .recipient(&to)
                .and_then(|r| state.agents.get(r))
                .is_some_and(|a| !matches!(a.state, AgentState::Idle | AgentState::Done));
            let recipient_queues = state
                .recipient(&to)
                .and_then(|r| state.agents.get(r))
                .is_some_and(|a| {
                    a.state == AgentState::Working && state::queues_input(a.kind.as_deref())
                });
            let waiting = state.pending_for(&to).0 + 1;
            let me = ctx.me().await?;
            // The replica never sees the acks `read` spooled, so it cannot gate: let it through.
            let gated = if replica.is_some() {
                eprintln!("agent-fleet: unread tells not checked (hub unreachable)");
                Ok(said.clone())
            } else {
                report_text(
                    &state,
                    &me.id,
                    kind,
                    said.clone(),
                    *force,
                    chrono::Utc::now(),
                )
            };
            let text = match gated {
                Ok(t) => t,
                Err(unread) => {
                    eprintln!("{unread}");
                    eprintln!(
                        "agent-fleet: {kind} refused, you have unread tells above; act on them, run `agent-fleet read`, then tell again (emergency: `agent-fleet tell --force <agent> {kind} <ref> <text>`, flag before the text)"
                    );
                    std::process::exit(1);
                }
            };
            if text != said {
                eprintln!("agent-fleet: sent past unread tells (--force)");
            }
            let body = MsgSent {
                to: to.clone(),
                kind: kind.clone(),
                reference: reference.clone(),
                text,
                closes: Vec::new(),
                group: None,
            };
            ctx.write(Envelope::new(me, &ctx.cli.project, Known::MsgSent(body)))
                .await?;
            if busy {
                let how = if recipient_queues {
                    "queued, read at its next tool call (`hook unread`) or turn boundary"
                } else {
                    "delivers at its next tool call (`hook mail`) or when idle"
                };
                println!("queued: {} busy, {how} ({waiting} pending)", short(agent));
            }
        }
    }
    Ok(())
}

/// Kinds that report the work finished: the lead must not get one from an agent that skipped its mail.
const REPORT_KINDS: [&str; 4] = ["DONE", "MERGED", "READY", "REPORT"];

/// The text of a report-kind tell `me` sends. With unread tells it is refused (`Err` holds them,
/// one per line) unless `force`, which records them in the text so the lead sees it.
fn report_text(
    s: &State,
    me: &str,
    kind: &str,
    text: String,
    force: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<String, String> {
    let mail = s.unread_for(me, now);
    if !REPORT_KINDS
        .iter()
        .any(|k| k.eq_ignore_ascii_case(kind.trim()))
        || mail.is_empty()
    {
        return Ok(text);
    }
    if !force {
        let lines: Vec<String> = mail.iter().map(|(id, m)| ui::mail_line(id, m)).collect();
        return Err(lines.join("\n"));
    }
    let tells: Vec<String> = mail
        .iter()
        .map(|(_, m)| format!("{} {} from {}", m.kind, m.reference, short(&m.from)))
        .collect();
    let plural = if tells.len() == 1 { "" } else { "s" };
    Ok(format!(
        "{text} [forced past {} unread tell{plural}: {}]",
        tells.len(),
        tells.join(", ")
    ))
}

/// `agent-fleet read`'s acks: one `msg.read` from `me` per tell `unread_for` shows it.
fn read_acks(
    s: &State,
    me: &Actor,
    project: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<Envelope<Known>> {
    s.unread_for(&me.id, now)
        .into_iter()
        .map(|(id, _)| Envelope::new(me.clone(), project, Known::MsgRead(MsgRead {})).re(id))
        .collect()
}

/// `coordinator rotate`'s acks: the ROTATE nudges to `me` still unread, which this session
/// acted on by rotating.
fn rotate_acks(
    s: &State,
    me: &Actor,
    project: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<Envelope<Known>> {
    read_acks(s, me, project, now)
        .into_iter()
        .filter(|a| {
            a.re.as_ref()
                .and_then(|id| s.mail.get(id).filter(|m| m.queued()).map(|m| &m.msg))
                .is_some_and(|m| m.kind == rotate::NUDGE_KIND)
        })
        .collect()
}

/// The top of the git checkout holding the current directory.
fn git_toplevel() -> Result<String> {
    let out = std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .context("run git rev-parse --show-toplevel")?;
    if !out.status.success() {
        bail!(
            "not in a git checkout, and the agent's repository is not connected (`agent-fleet repo add`)"
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The up agent whose short name is `name`.
fn up_named(s: &State, name: &str) -> Result<String> {
    let found: Vec<&String> = s.agents.keys().filter(|a| short(a) == name).collect();
    match found.as_slice() {
        [one] => Ok((*one).clone()),
        [] => bail!("no agent named {name} is up (see `agent-fleet ps`)"),
        many => bail!(
            "{name} is ambiguous: {}",
            many.iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The `msg.sent.to` of `tell <agent>`: `coordinator` while an up agent holds the role, else an
/// up agent. A message to anyone else would sit undelivered, so it is refused here instead.
fn tell_to(s: &State, agent: &str) -> Result<String> {
    if agent == COORDINATOR {
        if s.coordinator().is_none() {
            bail!(
                "nobody holds the coordinator role: no agent that is up declared root-coordinator (`agent-fleet role me root-coordinator`)"
            );
        }
        return Ok(COORDINATOR.into());
    }
    if !agent.starts_with("agent:") {
        return up_named(s, agent);
    }
    if !s.agents.contains_key(agent) {
        bail!("{agent} is not up; nothing would deliver the message (see `agent-fleet ps`)");
    }
    Ok(agent.into())
}

/// One tell to the root coordinator per PR while it is unanswered; the result is a detail suffix.
async fn tell_root(ctx: &Ctx, s: &state::State, key: &str, text: &str) -> String {
    let Some(root) = orphanpr::root_of(s) else {
        return " (no root coordinator to tell)".into();
    };
    if orphanpr::already_told(s, &root, key) {
        return " (coordinator already told)".into();
    }
    let sent = async {
        let body = MsgSent {
            to: root,
            kind: "orphan-pr".into(),
            reference: key.into(),
            text: format!("{key} has no live agent: {text}"),
            closes: Vec::new(),
            group: None,
        };
        ctx.write(Envelope::new(
            ctx.me().await?,
            &ctx.cli.project,
            Known::MsgSent(body),
        ))
        .await
    }
    .await;
    match sent {
        Ok(_) => " (coordinator told)".into(),
        Err(e) => format!(" (tell failed: {e:#})"),
    }
}

/// Writes an executable test script. A child process writes it, never this one: a write
/// descriptor here would be shared by any child another test thread forks meanwhile, and
/// running the script then fails with "Text file busy" (a rename would not help: same inode).
#[cfg(test)]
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

/// The `task.assigned` that `task add` writes. A reclaim of a finished task names the terminal
/// state it reopens: the hub refuses one that does not.
fn claim_of(
    known: &State,
    me: Actor,
    project: &str,
    task: &str,
    agent: &str,
    lead: Option<String>,
) -> Envelope<Known> {
    let assigned = Envelope::new(
        me,
        project,
        Known::TaskAssigned(TaskAssigned {
            expect: None,
            agent: agent.to_string(),
            lead,
        }),
    )
    .task(task);
    match known.tasks.get(task).and_then(|t| t.terminal()) {
        Some(terminal) => assigned.re(terminal),
        None => assigned,
    }
}

/// What `review-posted` reports once its post is written: `Ok(None)` the lifecycle counts it,
/// `Ok(Some(note))` it keeps it pending (the reviewer's spawn result has not landed yet; the fold
/// promotes it then, so the reviewer has nothing to fix), `Err` it does not count.
fn review_post_outcome(
    open: Option<&crate::pr_lifecycle::OpenPr>,
    me: &str,
    sha: &str,
    findings: u64,
) -> std::result::Result<Option<String>, String> {
    use crate::pr_lifecycle::{ReviewState, same_sha};
    let review = open.map(|o| &o.review);
    match review {
        Some(ReviewState::Reviewed {
            sha: at,
            findings: n,
            by,
            ..
        }) if by == me && *n == findings && at.eq_ignore_ascii_case(sha) => return Ok(None),
        Some(ReviewState::Requested {
            sha: at, reviewer, ..
        }) if reviewer == me
            && same_sha(at, sha)
            && open.is_some_and(|o| {
                o.review_posts
                    .iter()
                    .any(|p| p.by == me && p.findings == findings && same_sha(&p.sha, sha))
            }) =>
        {
            return Ok(Some(format!(
                "the review at {} is kept pending until its spawn result lands; it counts then, nothing to fix",
                &sha[..8]
            )));
        }
        _ => {}
    }
    Err(format!(
        "the review does not count at {}: this agent is not the reviewer the lifecycle names, or the sha moved",
        &sha[..8]
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_request_names_its_queue_entry_and_unqueue_says_what_happened() {
        let req: SpawnRequested = serde_json::from_value(serde_json::json!({
            "name": "a", "agent": "agent:h/s/a", "host": "h", "session": "s", "repo": "o/r",
            "branch": "a", "profile": "p", "brief": "", "why": ""
        }))
        .unwrap();
        let me = Actor {
            kind: crate::event::ActorKind::Agent,
            id: "agent:h/s/lead".into(),
        };
        let linked = spawn_request(me.clone(), "p", req.clone(), Some("Q1"));
        assert_eq!(linked.into_event().re.as_deref(), Some("Q1"));
        assert_eq!(spawn_request(me, "p", req, None).into_event().re, None);

        let mut s = State::default();
        let with = |outcome| crate::queued::Queued {
            request: serde_json::from_value(serde_json::json!({
                "target": "o/r#1", "args": [], "host": "h", "dir": "/w", "reason": "load"
            }))
            .unwrap(),
            by: "agent:h/s/lead".into(),
            project: "p".into(),
            since: chrono::Utc::now(),
            phase: crate::queued::Phase::Left {
                outcome,
                spawn: None,
                detail: String::new(),
                told: true,
                at: chrono::Utc::now(),
            },
            tell_sent: false,
        };
        s.queued.insert("d".into(), with(Unqueued::Dropped));
        s.queued.insert("s".into(), with(Unqueued::Started));
        assert!(
            unqueue_report(&s, "d", "o/r#1")
                .unwrap()
                .starts_with("dropped")
        );
        assert!(unqueue_report(&s, "s", "o/r#1").is_err());
        assert!(unqueue_report(&s, "gone", "o/r#1").is_err());
    }

    /// #590: worktrees that share one cargo target dir share one test binary, judged fresh by
    /// source mtimes, so `cargo test` in one tree can run a binary another tree built and
    /// report its green. cargo runs unit tests in the package root; a binary built elsewhere
    /// carries that other root.
    #[test]
    fn this_test_binary_was_built_from_this_tree() {
        // The tree that built it may be gone: keep its path, so the message below still prints.
        let built = std::fs::canonicalize(env!("CARGO_MANIFEST_DIR"))
            .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        let here = std::env::current_dir().unwrap().canonicalize().unwrap();
        assert_eq!(
            built, here,
            "this test binary was built from another checkout: give each worktree its own cargo \
             target dir (#590)"
        );
    }

    #[test]
    fn task_add_reclaims_a_finished_task_by_naming_its_terminal_state() {
        let a = "agent:h/s/a";
        let me = Actor {
            kind: ActorKind::Agent,
            id: a.into(),
        };
        let first = claim_of(&State::default(), me.clone(), "p", "task:p/1", a, None);
        assert!(first.re.is_none(), "a first claim names nothing");
        let first = first.into_event();
        let done = Envelope::new(
            me.clone(),
            "p",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .task("task:p/1")
        .re(&first.id)
        .into_event();
        let done_id = done.id.clone();
        let known = State::fold(&[first, done]);
        let again = claim_of(&known, me, "p", "task:p/1", a, None);
        assert_eq!(again.re.as_deref(), Some(done_id.as_str()));
        assert_eq!(known.refuses_task_event(&again.into_event()), None);
    }

    /// #509: a post kept pending because the reviewer's spawn result has not landed is not a
    /// refusal the reviewer must fix; another agent's post is.
    #[test]
    fn a_review_post_kept_pending_for_its_spawn_result_is_said_not_refused() {
        use crate::pr_lifecycle::{OpenPr, ReviewPost, ReviewState};
        let (me, sha) = ("agent:h/s/s-rv7-01234567", "01234567".repeat(5));
        let now = chrono::Utc::now();
        let open = OpenPr {
            review: ReviewState::Requested {
                sha: sha.clone(),
                worker: "agent:h/s/dv-7".into(),
                spawn: "sp".into(),
                task: "task:r/s-rv7-01234567".into(),
                reviewer: me.into(),
                since: now,
                down_since: None,
            },
            review_posts: vec![ReviewPost {
                sha: sha.clone(),
                findings: 2,
                by: me.into(),
                at: now,
            }],
            ..Default::default()
        };
        let note = review_post_outcome(Some(&open), me, &sha, 2)
            .expect("pending is not a refusal")
            .expect("pending is said");
        assert!(
            note.contains("pending until its spawn result lands"),
            "{note}"
        );
        let e = review_post_outcome(Some(&open), "agent:h/s/other", &sha, 2).unwrap_err();
        assert!(e.contains("not the reviewer"), "{e}");
    }

    /// The principal's test for #126: a busy Claude agent gets a tell; at its next turn `agent-fleet read`
    /// acks it, so it is read and never rung again; one left unacked is due for a retransmit.
    #[test]
    fn a_tell_read_at_the_next_turn_is_acked_and_an_unacked_one_comes_due() {
        let now = chrono::Utc::now();
        let ev = |id: &str, actor: Actor, re: Option<&str>, mins: i64, body| {
            let mut e = Envelope::new(actor, "p", body);
            e.id = id.into();
            e.re = re.map(str::to_string);
            let mut e = e.into_event();
            e.ts = now - chrono::Duration::minutes(mins);
            e
        };
        let agent = |id: &str| Actor {
            kind: ActorKind::Agent,
            id: id.into(),
        };
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let b = "agent:h/s/b";
        let tell = |id: &str, mins| {
            ev(
                id,
                agent("agent:h/s/a"),
                None,
                mins,
                Known::MsgSent(MsgSent {
                    to: b.into(),
                    kind: "ASK".into(),
                    reference: "r".into(),
                    text: id.into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
        };
        // Queued into b's busy pane: delivered, with an ack asked for.
        let delivered = |id: &str, re: &str, mins| {
            ev(
                id,
                host.clone(),
                Some(re),
                mins,
                Known::MsgDelivered(MsgDelivered {
                    to: b.into(),
                    observed: AgentState::Working,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: None,
                }),
            )
        };
        let mut s = State::fold(&[tell("t1", 20), delivered("d1", "t1", 19)]);
        let acks = read_acks(&s, &agent(b), "p", now);
        assert_eq!(acks.len(), 1);
        assert_eq!(acks[0].re.as_deref(), Some("t1"));
        assert_eq!(acks[0].actor.id, b);
        for a in acks {
            s.apply(&a.into_event());
        }
        assert!(s.unread().is_empty() && s.mail["t1"].ended().is_some());
        assert!(read_acks(&s, &agent(b), "p", now).is_empty(), "read once");
        // Never read: due for a retransmit once its backoff is up.
        s.apply(&tell("t2", 10));
        s.apply(&delivered("d2", "t2", 6));
        let u = &s.unread()["t2"];
        assert!(now - u.delivered >= host::retransmit_after(u.rings));
        // Another agent's read acks nothing of b's.
        assert!(read_acks(&s, &agent("agent:h/s/c"), "p", now).is_empty());
    }

    /// A hub, a live up root coordinator and its CLI context for rotation tests.
    async fn rotation_rig(
        dir: &tempfile::TempDir,
    ) -> (Ctx, Actor, Client, tokio::task::JoinHandle<()>, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let seed = Client::new(&base, "tok".into(), data.join("spool"));
        let c = "agent:h/s/coordinator";
        let up = Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        );
        let session = up.id.clone();
        seed.write(&up).await.unwrap();
        seed.write(&Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: c.into(),
            },
            "p",
            Known::AgentRole(AgentRole {
                agent: c.into(),
                level: Some(Level::RootCoordinator),
                lead: None,
                domain: None,
            }),
        ))
        .await
        .unwrap();
        let cli = Cli::try_parse_from([
            "agent-fleet",
            "--hub",
            &base,
            "--token-file",
            token.to_str().unwrap(),
            "--as",
            c,
            "--project",
            "p",
            "coordinator",
            "rotate",
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data },
        };
        let me = Actor {
            kind: ActorKind::Agent,
            id: c.into(),
        };
        (ctx, me, seed, server, session)
    }

    /// A rotation reader that recovers a dead finish child puts that failure on the fleet
    /// record itself. Otherwise a retry before the host's next minute would make the failure
    /// vanish into the local file.
    #[tokio::test]
    async fn a_recovered_dead_rotation_is_reported_by_the_reader() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: me.id.clone(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        let started = rotation_start(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
            .await
            .unwrap();
        assert_eq!(started.attempt, 2, "the retry starts after the recovery");
        let s = seed.state().await.unwrap();
        assert!(
            matches!(
                s.rotations.get(&me.id),
                Some(crate::state::Rotation::Failed { attempt: 1, .. })
            ),
            "the recovered failure folded: {:?}",
            s.rotations
        );
        assert!(
            s.mail.values().map(|m| &m.msg).any(|m| {
                m.to == COORDINATOR
                    && m.kind == "BLOCKED"
                    && m.reference == "coordinator-rotate"
                    && m.text.contains("attempt 1")
                    && m.text.contains("finish process")
            }),
            "the recovery is told: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        server.abort();
    }

    /// A rotation another agent id owns is not consumed by the coordinator that inherited the
    /// role: only that agent or its host may write the failure, so the dead child waits for the
    /// host rather than vanishing into the local file.
    #[tokio::test]
    async fn a_foreign_dead_rotation_is_left_for_its_host_to_report() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: "agent:h/s/old-coordinator".into(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        let err = rotation_start(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("host"),
            "the refusal names the owner that may report it: {err:#}"
        );
        assert!(
            matches!(
                rotate::read_rotation(&cfg).await.unwrap(),
                rotate::Rotation::Rotating { attempt: 1, .. }
            ),
            "the foreign recovery is left for the host"
        );
        let s = seed.state().await.unwrap();
        assert!(
            s.mail
                .values()
                .map(|m| &m.msg)
                .all(|m| m.reference != "coordinator-rotate"),
            "no half-reported failure: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        server.abort();
    }

    /// A rotation file from before `Rotating` carried its agent id is ambiguous. The current
    /// coordinator that recovers it is the same fallback the host uses, so the fleet record is
    /// not lost merely because the old file cannot name its writer.
    #[tokio::test]
    async fn a_legacy_dead_rotation_is_reported_as_the_current_coordinator() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: String::new(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        let started = rotation_start(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
            .await
            .unwrap();
        assert_eq!(started.attempt, 2);
        let s = seed.state().await.unwrap();
        assert!(
            matches!(
                s.rotations.get(&me.id),
                Some(crate::state::Rotation::Failed { attempt: 1, .. })
            ),
            "the legacy recovery folds against the current coordinator: {:?}",
            s.rotations
        );
        assert!(
            s.mail
                .values()
                .any(|m| m.msg.reference == "coordinator-rotate"
                    && m.msg
                        .text
                        .contains(&format!("rotation of {} attempt 1", me.id))),
            "the tell names the agent it was reported as: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        server.abort();
    }

    /// A dead finish child whose replacement is already the caller is a completed rotation,
    /// never a recovered failure. The CLI reader applies the same incarnation proof as the host
    /// before it may consume the dead pid.
    #[tokio::test]
    async fn a_dead_childs_new_incarnation_is_not_reported_as_a_failure_by_a_retry() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        std::fs::write(rotate::rotating_path(&cfg), "old handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: "old-session".into(),
                attempt: 1,
                agent: me.id.clone(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            rotate::Step::ExitSent {
                dialog_answered: false,
            },
            rotate::Step::OldGone,
        ] {
            rotate::update_rotation(
                &cfg,
                &rotate::RotationEvent::Step {
                    attempt: 1,
                    session: "old-session".into(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        let started = rotation_start(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
            .await
            .unwrap();
        assert_eq!(started.attempt, 2, "the caller asked for another rotation");
        assert_eq!(started.session, session);
        assert!(
            cfg.join("coordinator-handover.md.used").exists(),
            "the dead child's handover is consumed before the new attempt"
        );
        let s = seed.state().await.unwrap();
        assert!(
            !matches!(
                s.rotations.get(&me.id),
                Some(crate::state::Rotation::Failed { .. })
            ),
            "the successful incarnation is not failed: {:?}",
            s.rotations
        );
        assert!(
            !s.mail
                .values()
                .map(|m| &m.msg)
                .any(|m| m.reference == "coordinator-rotate" && m.kind == "BLOCKED"),
            "no failure tell: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        server.abort();
    }

    /// Herdr seeing an agent in the pane past durable `OldGone` is the same success proof for a
    /// CLI reader as it is for the host, even before the replacement's `agent.up` folds. Without
    /// it a retry reports the successful rotation as a dead-child failure. The caller, still seen
    /// in the rotated session, cannot start the next attempt until its own `agent.up` folds.
    #[tokio::test]
    async fn a_cli_reader_takes_an_agent_in_the_past_exit_pane_as_the_rotation_success() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        std::fs::write(rotate::rotating_path(&cfg), "old handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: session.clone(),
                attempt: 1,
                agent: me.id.clone(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        for step in [
            rotate::Step::ExitSent {
                dialog_answered: false,
            },
            rotate::Step::OldGone,
        ] {
            rotate::update_rotation(
                &cfg,
                &rotate::RotationEvent::Step {
                    attempt: 1,
                    session: session.clone(),
                    step,
                },
            )
            .await
            .unwrap();
        }
        let sock = dir.path().join("herdr.sock");
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        let fake = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let (rd, mut wr) = stream.into_split();
                    if let Ok(Some(_line)) = BufReader::new(rd).lines().next_line().await {
                        let body = serde_json::json!({
                            "result": { "agent": { "agent": "claude", "agent_status": "working" } }
                        });
                        wr.write_all(
                            format!(
                                "{body}
"
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                    }
                });
            }
        });
        let err = rotation_start(&ctx, &me, &cfg, "w:1", &sock)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("again"),
            "a caller still seen in the rotated session is asked to wait for its agent.up: {err:#}"
        );
        assert!(
            matches!(
                rotate::read_rotation(&cfg).await.unwrap(),
                rotate::Rotation::Done { attempt: 1, .. }
            ),
            "the pane's agent completed the rotation"
        );
        assert!(
            cfg.join("coordinator-handover.md.used").exists(),
            "the proved replacement consumed the handover"
        );
        let s = seed.state().await.unwrap();
        assert!(
            !matches!(
                s.rotations.get(&me.id),
                Some(crate::state::Rotation::Failed { .. })
            ),
            "the pane's replacement is not reported as a failure: {:?}",
            s.rotations
        );
        assert!(
            !s.mail
                .values()
                .map(|m| &m.msg)
                .any(|m| m.reference == "coordinator-rotate" && m.kind == "BLOCKED"),
            "no failure tell: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        fake.abort();
        server.abort();
    }

    /// A fresh incarnation started by hand must not wait for the host's next minute before it
    /// can rotate: the rotation file's stale `Failed` session is reset by the same incarnation
    /// proof the host uses.
    #[tokio::test]
    async fn a_new_incarnation_can_rotate_after_a_failure_without_the_host() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, me, _seed, server, session) = rotation_rig(&dir).await;
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::write(rotate::handover_path(&cfg), "handover").unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Start {
                session: "old-session".into(),
                attempt: 1,
                agent: me.id.clone(),
                pid: 999_999,
                pid_started: Some(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
                started: Utc::now(),
                handover: "handover".into(),
                pane: "w:1".into(),
            },
        )
        .await
        .unwrap();
        rotate::update_rotation(
            &cfg,
            &rotate::RotationEvent::Fail {
                attempt: 1,
                session: "old-session".into(),
                reason: "the old session stayed".into(),
                at_shell: false,
                at: Utc::now(),
            },
        )
        .await
        .unwrap();
        let started = rotation_start(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
            .await
            .unwrap();
        assert_eq!(started.session, session);
        assert_eq!(started.attempt, 2);
        assert!(matches!(
            rotate::read_rotation(&cfg).await.unwrap(),
            rotate::Rotation::Rotating { attempt: 2, .. }
        ));
        server.abort();
    }

    /// A detached finish child can fail before its attempt enters the rotation file (here:
    /// the role is gone). The parent already promised a tell, so that failure is reported
    /// instead of living only in the rotation log.
    #[tokio::test]
    async fn a_rotation_that_cannot_start_reports_before_the_finish_child_exits() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let seed = Client::new(&base, "tok".into(), data.join("spool"));
        let c = "agent:h/s/coordinator";
        seed.write(&Envelope::new(
            Actor {
                kind: ActorKind::Host,
                id: "host:h".into(),
            },
            "p",
            Known::AgentUp(AgentUp {
                agent: c.into(),
                host: "h".into(),
                kind: Some("claude".into()),
                state: AgentState::Idle,
                pane: Some("w:1".into()),
            }),
        ))
        .await
        .unwrap();
        let cli = Cli::try_parse_from([
            "agent-fleet",
            "--hub",
            &base,
            "--token-file",
            token.to_str().unwrap(),
            "--as",
            c,
            "--project",
            "p",
            "coordinator",
            "rotate",
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data },
        };
        let me = Actor {
            kind: ActorKind::Agent,
            id: c.into(),
        };
        let cfg = dir.path().join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        let err =
            rotation_start_or_report(&ctx, &me, &cfg, "w:1", std::path::Path::new("/missing"))
                .await
                .unwrap_err();
        assert!(err.to_string().contains("root-coordinator"), "{err:#}");
        let s = seed.state().await.unwrap();
        assert!(
            s.mail.values().map(|m| &m.msg).any(|m| {
                m.to == COORDINATOR
                    && m.kind == "BLOCKED"
                    && m.reference == "coordinator-rotate"
                    && m.text.contains("before a new attempt started")
                    && m.text.contains("root-coordinator")
            }),
            "the pre-start failure is a BLOCKED tell: {:?}",
            s.mail.values().map(|m| &m.msg).collect::<Vec<_>>()
        );
        server.abort();
    }

    /// #414: the session that runs `coordinator rotate` acks its own ROTATE nudge, so the host
    /// never types it into the next session; any other tell carries over to that session, and
    /// its read there ends the retransmits.
    #[test]
    fn a_rotate_acks_its_nudge_and_the_next_session_reads_the_rest() {
        let now = chrono::Utc::now();
        let ev = |id: &str, actor: Actor, re: Option<&str>, mins: i64, body| {
            let mut e = Envelope::new(actor, "p", body);
            e.id = id.into();
            e.re = re.map(str::to_string);
            let mut e = e.into_event();
            e.ts = now - chrono::Duration::minutes(mins);
            e
        };
        let c = "agent:h/s/coordinator";
        let agent = |id: &str| Actor {
            kind: ActorKind::Agent,
            id: id.into(),
        };
        let host = Actor {
            kind: ActorKind::Host,
            id: "host:h".into(),
        };
        let tell = |id: &str, kind: &str, mins| {
            ev(
                id,
                host.clone(),
                None,
                mins,
                Known::MsgSent(MsgSent {
                    to: c.into(),
                    kind: kind.into(),
                    reference: "r".into(),
                    text: id.into(),
                    closes: Vec::new(),
                    group: None,
                }),
            )
        };
        let delivered = |id: &str, re: &str, mins| {
            ev(
                id,
                host.clone(),
                Some(re),
                mins,
                Known::MsgDelivered(MsgDelivered {
                    to: c.into(),
                    observed: AgentState::Idle,
                    rung: None,
                    attempts: Some(1),
                    ack: true,
                    session: None,
                }),
            )
        };
        let up = |id: &str, mins| {
            ev(
                id,
                host.clone(),
                None,
                mins,
                Known::AgentUp(AgentUp {
                    agent: c.into(),
                    host: "h".into(),
                    kind: Some("claude".into()),
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
        };
        let mut s = State::fold(&[
            up("u0", 60),
            tell("rot", rotate::NUDGE_KIND, 40),
            delivered("d1", "rot", 39),
            tell("ask", "ASK", 38),
            delivered("d2", "ask", 37),
        ]);
        let acks = rotate_acks(&s, &agent(c), "p", now);
        assert_eq!(acks.len(), 1, "the nudge alone");
        assert_eq!(acks[0].re.as_deref(), Some("rot"));
        for a in acks {
            s.apply(&a.into_event());
        }
        // The rotation: same name, a new session.
        s.apply(&ev(
            "down",
            host.clone(),
            None,
            30,
            Known::AgentDown(AgentDown {
                agent: c.into(),
                reason: Some("agent left the pane".into()),
                session: None,
            }),
        ));
        s.apply(&up("u1", 29));
        assert!(
            !s.unread().contains_key("rot"),
            "never rung into the next session"
        );
        assert!(s.unread().contains_key("ask"), "other tells carry over");
        for a in read_acks(&s, &agent(c), "p", now) {
            s.apply(&a.into_event());
        }
        assert!(s.unread().is_empty() && s.mail["ask"].ended().is_some());
    }

    #[tokio::test]
    async fn tui_all_reads_each_instance_from_its_own_dir_hub_and_token() {
        let base = tempfile::tempdir().unwrap();
        let named = client::instance_dir(base.path(), "side");
        std::fs::create_dir_all(&named).unwrap();
        // Nothing listens on either port: the default has a replica, `side` has none.
        for (dir, hub) in [
            (base.path(), "127.0.0.1:9"),
            (named.as_path(), "127.0.0.1:19"),
        ] {
            std::fs::write(dir.join("hub"), format!("http://{hub}")).unwrap();
            std::fs::write(dir.join("token"), "t").unwrap();
        }
        Store::open(&base.path().join("replica.db")).unwrap();
        // Not instances: a stray file, a name --instance refuses, a second `default`.
        let others = base.path().join("instances");
        std::fs::write(others.join(".DS_Store"), "").unwrap();
        std::fs::create_dir(others.join("not one")).unwrap();
        std::fs::create_dir(others.join("default")).unwrap();
        let matches = Cli::command()
            .try_get_matches_from(["agent-fleet", "--project", "p", "tui", "--all"])
            .unwrap();
        let mut cli = Cli::from_arg_matches(&matches).unwrap();
        (cli.hub, cli.token_file) = (None, None);
        assert!(refuse_pinned(&cli, false).is_ok() && refuse_pinned(&cli, true).is_err());
        cli.hub = Some("http://x".into());
        assert!(refuse_pinned(&cli, false).is_err());
        // Even when the command line names another hub and token, each instance uses its own.
        let matches = Cli::command()
            .try_get_matches_from([
                "agent-fleet",
                "--hub",
                "http://x:1",
                "--token-file",
                "/nope",
                "--project",
                "p",
                "tui",
                "--all",
            ])
            .unwrap();
        let fleets = every_instance(&matches, base.path()).unwrap();
        let names: Vec<&str> = fleets.iter().map(|c| c.cli.instance.as_str()).collect();
        assert_eq!(names, ["default", "side"]);
        assert_eq!(tui::Fleet::hub(&fleets[0]), "http://127.0.0.1:9");
        assert_eq!(tui::Fleet::hub(&fleets[1]), "http://127.0.0.1:19");
        // A command from the screen names its instance and no other instance's hub or token.
        let argv = tui::Fleet::cli(&fleets[1]);
        assert!(
            argv.windows(2).any(|w| w == ["--instance", "side"]),
            "{argv:?}"
        );
        assert!(!argv.iter().any(|a| a == "--hub" || a == "--token-file"));
        // Its hub down, the default falls back to its own replica; `side` has none, so an error.
        let (_, note) = fleets[0].snapshot_state().await.unwrap();
        assert!(note.unwrap().starts_with("hub unreachable"));
        assert!(fleets[1].snapshot_state().await.is_err());
    }

    #[test]
    fn a_repo_arg_with_an_equals_inside_a_path_stays_a_path() {
        assert_eq!(
            parse_repo("o/r=/co/dir").unwrap(),
            (Some("o/r".into()), PathBuf::from("/co/dir"))
        );
        assert_eq!(
            parse_repo("/plain/dir").unwrap(),
            (None, PathBuf::from("/plain/dir"))
        );
        // `foo=2` is a path containing '=', not a slug: `foo` has no slash.
        assert_eq!(parse_repo("foo=2").unwrap(), (None, PathBuf::from("foo=2")));
        // `/p=2`: the left side starts with '/', so it is a path.
        assert_eq!(parse_repo("/p=2").unwrap(), (None, PathBuf::from("/p=2")));
    }

    #[test]
    fn tell_refuses_a_dead_agent_and_an_unheld_coordinator_role() {
        let mut s = State::default();
        let up = |s: &mut State, id: &str| {
            s.agents.insert(
                id.into(),
                state::Agent {
                    life: String::new(),
                    host: "h".into(),
                    kind: None,
                    pane: None,
                    state: AgentState::Idle,
                    since: Utc::now(),
                    worked: None,
                    finished: None,
                    session: String::new(),
                    usage: None,
                },
            );
        };
        let err = |r: Result<String>| r.unwrap_err().to_string();
        assert!(err(tell_to(&s, "agent:h/s/w9:p1")).contains("is not up"));
        assert!(err(tell_to(&s, "w9:p1")).contains("no agent named"));
        assert!(err(tell_to(&s, COORDINATOR)).contains("nobody holds the coordinator role"));
        up(&mut s, "agent:h/s/w1:p1");
        assert_eq!(tell_to(&s, "agent:h/s/w1:p1").unwrap(), "agent:h/s/w1:p1");
        assert_eq!(tell_to(&s, "w1:p1").unwrap(), "agent:h/s/w1:p1");
        s.roles.insert(
            "agent:h/s/w1:p1".into(),
            state::Role {
                level: Level::RootCoordinator,
                lead: None,
                domain: None,
                by: "agent:h/s/w1:p1".into(),
                since: Utc::now(),
            },
        );
        // The role name stays in the message, so delivery follows the role to its holder.
        assert_eq!(tell_to(&s, COORDINATOR).unwrap(), COORDINATOR);
    }

    #[test]
    fn a_report_with_unread_tells_is_refused_unless_forced() {
        let mut s = State::default();
        let me = "agent:h/s/dv-1";
        let now = Utc::now();
        let send =
            |s: &State, kind: &str, force| report_text(s, me, kind, "shipped".into(), force, now);
        // Clean path: no unread tells.
        for k in REPORT_KINDS {
            assert_eq!(send(&s, k, false).unwrap(), "shipped");
        }
        s.mail.insert(
            "01A".into(),
            crate::tell::Mail::sent(state::Msg {
                from: "agent:h/s/lead".into(),
                to: me.into(),
                kind: "ASK".into(),
                reference: "o/r#1".into(),
                text: "rebase first".into(),
                since: Utc::now(),
            }),
        );
        for k in REPORT_KINDS {
            let err = send(&s, k, false).unwrap_err();
            assert!(
                err.contains("rebase first"),
                "{k} lists the unread tell: {err}"
            );
        }
        assert!(
            send(&s, "done", false).is_err(),
            "kind case does not matter"
        );
        assert_eq!(
            send(&s, "OPEN", false).unwrap(),
            "shipped",
            "other kinds pass"
        );
        assert_eq!(
            send(&s, "DONE", true).unwrap(),
            "shipped [forced past 1 unread tell: ASK o/r#1 from lead]"
        );
    }

    #[test]
    fn tell_force_parses_before_the_text_and_defaults_off() {
        let f = |a: &[&str]| match Cli::try_parse_from(a).unwrap().cmd {
            Cmd::Tell { force, text, .. } => (force, text),
            _ => panic!("not a tell"),
        };
        let (force, text) = f(&[
            "agent-fleet",
            "tell",
            "--force",
            "lead",
            "DONE",
            "r",
            "all",
            "done",
        ]);
        assert!(force && text == ["all", "done"]);
        assert!(!f(&["agent-fleet", "tell", "lead", "DONE", "r", "t"]).0);
    }

    #[test]
    fn coordinator_rotate_is_a_subcommand_and_a_program_still_parses() {
        let f = |a: &[&str]| match Cli::try_parse_from(a).unwrap().cmd {
            Cmd::Coordinator { cmd, program, .. } => (cmd, program),
            _ => panic!("not coordinator"),
        };
        let (cmd, program) = f(&["agent-fleet", "coordinator", "rotate"]);
        assert!(matches!(cmd, Some(CoordinatorCmd::Rotate { finish: None })) && program.is_none());
        let (cmd, program) = f(&["agent-fleet", "coordinator", "tick", "--dry-run"]);
        assert!(
            matches!(
                cmd,
                Some(CoordinatorCmd::Tick {
                    dry_run: true,
                    baseline: false
                })
            ) && program.is_none()
        );
        let (cmd, program) = f(&["agent-fleet", "coordinator", "claude", "--pane", "p1"]);
        assert!(cmd.is_none() && program.as_deref() == Some("claude"));
        assert!(f(&["agent-fleet", "coordinator"]).0.is_none());
    }

    #[test]
    fn dev_clean_yes_is_execute() {
        let exec = |a: &[&str]| match Cli::try_parse_from(a).unwrap().cmd {
            Cmd::Dev {
                cmd: dev::Cmd::Clean { execute, .. },
            } => execute,
            _ => panic!("not dev clean"),
        };
        assert!(!exec(&["agent-fleet", "dev", "clean"]));
        assert!(exec(&["agent-fleet", "dev", "clean", "--execute"]));
        assert!(exec(&["agent-fleet", "dev", "clean", "--yes"]));
    }

    #[test]
    fn ask_keeps_its_raise_shape_and_gains_ls_and_withdraw() {
        // `ask <task> <question>` still raises; `ls` and `withdraw` are subcommands.
        let raised = Cli::try_parse_from([
            "agent-fleet",
            "ask",
            "task:p/1",
            "which one?",
            "--option",
            "a",
        ])
        .unwrap();
        match raised.cmd {
            Cmd::Ask {
                cmd: None,
                task,
                question,
                options,
                ..
            } => {
                assert_eq!(task.as_deref(), Some("task:p/1"));
                assert_eq!(question.as_deref(), Some("which one?"));
                assert_eq!(options, ["a"]);
            }
            _ => panic!("not a raise"),
        }
        assert!(matches!(
            Cli::try_parse_from(["agent-fleet", "ask", "ls"])
                .unwrap()
                .cmd,
            Cmd::Ask {
                cmd: Some(AskCmd::Ls),
                ..
            }
        ));
        match Cli::try_parse_from([
            "agent-fleet",
            "ask",
            "withdraw",
            "task:p/1",
            "--reason",
            "moot",
        ])
        .unwrap()
        .cmd
        {
            Cmd::Ask {
                cmd: Some(AskCmd::Withdraw { ask, reason }),
                ..
            } => {
                assert_eq!(ask, "task:p/1");
                assert_eq!(reason, "moot");
            }
            _ => panic!("not ask withdraw"),
        }
        assert!(
            Cli::try_parse_from(["agent-fleet", "ask", "withdraw", "x"]).is_err(),
            "--reason is required"
        );
    }

    #[test]
    fn task_rm_orphaned_is_a_mode_not_a_single_task() {
        let orphaned = Cli::try_parse_from(["agent-fleet", "task", "rm", "--orphaned"]).unwrap();
        let Cmd::Task {
            cmd:
                TaskCmd::Rm {
                    task,
                    release,
                    orphaned,
                },
        } = orphaned.cmd
        else {
            panic!("not task rm")
        };
        assert!(orphaned && !release && task.is_none());
        assert!(
            Cli::try_parse_from(["agent-fleet", "task", "rm", "task:p/1", "--orphaned"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["agent-fleet", "task", "rm", "--orphaned", "--release"]).is_err()
        );
        assert!(Cli::try_parse_from(["agent-fleet", "task", "rm"]).is_err());
    }

    #[tokio::test]
    async fn task_rm_orphaned_cancels_dead_and_ownerless_tasks_and_resolves_blockers() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let seed = Client::new(&base, "tok".into(), data.join("spool"));
        let actor = |id: &str, kind: ActorKind| Actor {
            kind,
            id: id.into(),
        };
        let assign = |task: &str, owner: &str| {
            Envelope::new(
                actor(owner, ActorKind::Agent),
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: owner.into(),
                    lead: None,
                }),
            )
            .task(task)
        };
        let assigned1 = assign("task:p/1", "agent:h/s/dead");
        seed.write_exclusive(&assigned1).await.unwrap();
        let assigned2 = assign("task:p/2", "agent:h/s/dead");
        let attempt2 = assigned2.id.clone();
        seed.write_exclusive(&assigned2).await.unwrap();
        seed.write_unspooled(
            &Envelope::new(
                actor("agent:h/s/dead", ActorKind::Agent),
                "p",
                Known::TaskUnassigned(TaskUnassigned { reason: None }),
            )
            .task("task:p/2")
            .re(attempt2),
        )
        .await
        .unwrap();
        seed.write(
            &Envelope::new(
                actor("agent:h/s/dead", ActorKind::Agent),
                "p",
                Known::BlockerRaised(BlockerRaised {
                    what: "wait".into(),
                    owner: None,
                    unblocks_when: None,
                    pid: None,
                    started: None,
                }),
            )
            .task("task:p/1"),
        )
        .await
        .unwrap();
        seed.write(&Envelope::new(
            actor("agent:h/s/sweeper", ActorKind::Agent),
            "p",
            Known::AgentRole(AgentRole {
                agent: "agent:h/s/sweeper".into(),
                level: Some(Level::RootCoordinator),
                lead: None,
                domain: None,
            }),
        ))
        .await
        .unwrap();
        seed.write(&Envelope::new(
            actor("host:h", ActorKind::Host),
            "p",
            Known::AgentUp(AgentUp {
                agent: "agent:h/s/live".into(),
                host: "h".into(),
                kind: None,
                state: AgentState::Idle,
                pane: None,
            }),
        ))
        .await
        .unwrap();
        seed.write_exclusive(&assign("task:p/3", "agent:h/s/live"))
            .await
            .unwrap();
        seed.write(
            &Envelope::new(
                actor("agent:h/s/dead", ActorKind::Agent),
                "p",
                Known::TaskCreated(TaskCreated {
                    title: "queued".into(),
                    url: None,
                }),
            )
            .task("task:p/4"),
        )
        .await
        .unwrap();

        let args = vec![
            "agent-fleet".into(),
            "--hub".into(),
            base.clone(),
            "--token-file".into(),
            token.to_string_lossy().into_owned(),
            "--as".into(),
            "agent:h/s/sweeper".into(),
            "--project".into(),
            "p".into(),
            "task".into(),
            "rm".into(),
            "--orphaned".into(),
        ];
        let cli = Cli::try_parse_from(args).unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data },
        };
        sweep_orphaned_tasks(&ctx).await.unwrap();
        let s = seed.state().await.unwrap();
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Canceled);
        assert_eq!(s.tasks["task:p/1"].owner(), None);
        assert_eq!(s.tasks["task:p/2"].state(), TaskState::Canceled);
        assert_eq!(s.tasks["task:p/3"].state(), TaskState::Working);
        assert_eq!(
            s.tasks["task:p/4"].state(),
            TaskState::Submitted,
            "a submitted task that never had an owner is queued work: the sweep leaves it"
        );
        assert!(s.blockers.is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn an_ownership_write_is_refused_not_spooled_from_a_replica() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&data.join("replica.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let owner = "agent:h/s/a";
        let seed = Client::new(&base, "tok".into(), data.join("spool.jsonl"));
        seed.write_exclusive(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Agent,
                    id: owner.into(),
                },
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: owner.into(),
                    lead: None,
                }),
            )
            .task("task:p/1"),
        )
        .await
        .unwrap();
        server.abort();

        let cli = Cli::try_parse_from(vec![
            "agent-fleet".into(),
            "--hub".into(),
            base,
            "--token-file".into(),
            token.to_string_lossy().into_owned(),
            "--as".into(),
            owner.into(),
            "--project".into(),
            "p".into(),
            "task".into(),
            "done".into(),
            "task:p/1".into(),
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data.clone() },
        };
        let err = ctx
            .task_event(
                "task:p/1",
                Known::TaskState(TaskStateChanged {
                    state: TaskState::Completed,
                }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not spooled"), "{err:#}");
        assert!(!data.join("spool.jsonl").exists());
    }

    #[tokio::test]
    async fn an_ownership_write_names_the_current_attempt_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&data.join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let owner = "agent:h/s/a";
        let seed = Client::new(&base, "tok".into(), data.join("spool.jsonl"));
        let assignment = Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: owner.into(),
            },
            "p",
            Known::TaskAssigned(TaskAssigned {
                expect: None,
                agent: owner.into(),
                lead: None,
            }),
        )
        .task("task:p/1");
        seed.write_exclusive(&assignment).await.unwrap();

        let cli = Cli::try_parse_from(vec![
            "agent-fleet".into(),
            "--hub".into(),
            base,
            "--token-file".into(),
            token.to_string_lossy().into_owned(),
            "--as".into(),
            owner.into(),
            "--project".into(),
            "p".into(),
            "task".into(),
            "done".into(),
            "task:p/1".into(),
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data },
        };
        ctx.task_event(
            "task:p/1",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Completed,
            }),
        )
        .await
        .unwrap();

        let events = seed.all_events().await.unwrap();
        let done = events
            .iter()
            .find(|e| matches!(&e.body, Body::Known(Known::TaskState(_))))
            .expect("the state write reached the hub");
        assert_eq!(done.re.as_deref(), Some(assignment.id.as_str()));
        server.abort();
    }

    #[tokio::test]
    async fn a_tui_task_action_on_a_replaced_attempt_is_refused_and_not_spooled() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&data.join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let owner = "agent:h/s/a";
        let seed = Client::new(&base, "tok".into(), dir.path().join("seed-spool.jsonl"));
        let me = Actor {
            kind: ActorKind::Agent,
            id: owner.into(),
        };
        let claim = || {
            Envelope::new(
                me.clone(),
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: owner.into(),
                    lead: None,
                }),
            )
            .task("task:p/1")
        };
        let first = claim();
        seed.write_exclusive(&first).await.unwrap();
        let release = Envelope::new(
            me.clone(),
            "p",
            Known::TaskUnassigned(TaskUnassigned { reason: None }),
        )
        .task("task:p/1")
        .re(&first.id);
        seed.write_exclusive(&release).await.unwrap();
        seed.write_exclusive(&claim()).await.unwrap();

        let cli = Cli::try_parse_from(vec![
            "agent-fleet".into(),
            "--hub".into(),
            base,
            "--token-file".into(),
            token.to_string_lossy().into_owned(),
            "--as".into(),
            owner.into(),
            "--project".into(),
            "p".into(),
            "tui".into(),
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data.clone() },
        };
        // The screen showed the first claim; the cancel was confirmed after the reclaim.
        let err = <Ctx as tui::Fleet>::task(
            &ctx,
            "task:p/1",
            Known::TaskState(TaskStateChanged {
                state: TaskState::Canceled,
            }),
            Some(first.id.clone()),
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("older assignment"), "{err:#}");
        let events = seed.all_events().await.unwrap();
        assert!(
            !events
                .iter()
                .any(|e| matches!(&e.body, Body::Known(Known::TaskState(_)))),
            "the stale cancel did not land"
        );
        assert!(
            std::fs::read_to_string(data.join("spool.jsonl"))
                .unwrap_or_default()
                .is_empty(),
            "a refused ownership write is not spooled"
        );
        server.abort();
    }

    #[test]
    fn a_finished_task_is_not_open_for_the_spawn_assignment_fallback() {
        let t0 = Utc::now();
        let mut s = State::default();
        s.tasks.insert(
            "task:p/1".into(),
            crate::state::task_for_test(
                "p",
                "t",
                TaskState::Completed,
                Some("agent:h/s/a".into()),
                t0,
            ),
        );
        s.tasks.insert(
            "task:p/2".into(),
            crate::state::task_for_test("p", "t", TaskState::Working, None, t0),
        );
        assert!(!spawn_fallback_may_assign(Some(&s), "task:p/1"));
        assert!(spawn_fallback_may_assign(Some(&s), "task:p/2"));
        assert!(spawn_fallback_may_assign(Some(&s), "task:p/never-created"));
        assert!(
            !spawn_fallback_may_assign(None, "task:p/1"),
            "an unreadable hub state is not proof the task is open"
        );
    }

    #[tokio::test]
    async fn orphan_sweep_reports_a_refused_task_and_continues() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = hub::router(
            hub::Hub::new(Store::open(&dir.path().join("hub.db")).unwrap()).unwrap(),
            "tok".into(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = dir.path().join("token");
        std::fs::write(&token, "tok").unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let seed = Client::new(&base, "tok".into(), data.join("spool"));
        let actor = |id: &str| Actor {
            kind: ActorKind::Agent,
            id: id.into(),
        };
        let assign = |task: &str, owner: &str| {
            Envelope::new(
                actor(owner),
                "p",
                Known::TaskAssigned(TaskAssigned {
                    expect: None,
                    agent: owner.into(),
                    lead: None,
                }),
            )
            .task(task)
        };
        let release = |task: &str, owner: &str| {
            Envelope::new(
                actor(owner),
                "p",
                Known::TaskUnassigned(TaskUnassigned { reason: None }),
            )
            .task(task)
        };
        let assigned1 = assign("task:p/1", "agent:h/s/dead");
        let attempt1 = assigned1.id.clone();
        seed.write_exclusive(&assigned1).await.unwrap();
        seed.write_unspooled(&release("task:p/1", "agent:h/s/dead").re(attempt1))
            .await
            .unwrap();
        let assigned2 = assign("task:p/2", "agent:h/s/sweeper");
        let attempt2 = assigned2.id.clone();
        seed.write_exclusive(&assigned2).await.unwrap();
        seed.write_unspooled(&release("task:p/2", "agent:h/s/sweeper").re(attempt2))
            .await
            .unwrap();

        let cli = Cli::try_parse_from(vec![
            "agent-fleet".into(),
            "--hub".into(),
            base.clone(),
            "--token-file".into(),
            token.to_string_lossy().into_owned(),
            "--as".into(),
            "agent:h/s/sweeper".into(),
            "--project".into(),
            "p".into(),
            "task".into(),
            "rm".into(),
            "--orphaned".into(),
        ])
        .unwrap();
        let ctx = Ctx {
            cli,
            paths: Paths { dir: data },
        };
        let err = sweep_orphaned_tasks(&ctx).await.unwrap_err();
        assert!(err.to_string().contains("task:p/1"), "{err:#}");
        let s = seed.state().await.unwrap();
        assert_eq!(s.tasks["task:p/1"].state(), TaskState::Working);
        assert_eq!(
            s.tasks["task:p/2"].state(),
            TaskState::Canceled,
            "one refused task must not keep the rest orphaned"
        );
        server.abort();
    }

    #[test]
    fn hook_mail_eats_any_arguments() {
        assert!(Cli::try_parse_from(["agent-fleet", "hook", "mail", "--bogus", "x"]).is_ok());
    }

    #[test]
    fn spawn_expect_is_a_positive_duration() {
        let expect = |a: &[&str]| match Cli::try_parse_from(a).unwrap().cmd {
            Cmd::Spawn { expect, .. } => expect,
            _ => panic!("not spawn"),
        };
        assert_eq!(
            expect(&["agent-fleet", "spawn", "o/r#1", "--expect", "30m"]),
            Some(30 * 60)
        );
        assert!(Cli::try_parse_from(["agent-fleet", "spawn", "o/r#1", "--expect", "0m"]).is_err());
    }

    #[test]
    fn stats_defaults_to_the_scorecard_and_log_keeps_the_old_vitals() {
        let stats = |a: &[&str]| match Cli::try_parse_from(a).unwrap().cmd {
            Cmd::Stats {
                since,
                by,
                log,
                json,
            } => (since, by, log, json),
            _ => panic!("not stats"),
        };
        assert_eq!(
            stats(&["agent-fleet", "stats"]),
            (None, scorecard::By::Profile, false, false)
        );
        assert_eq!(
            stats(&["agent-fleet", "stats", "--log", "--since", "7d", "--json"]),
            (Some(7 * 86400), scorecard::By::Profile, true, true)
        );
        assert_eq!(
            stats(&["agent-fleet", "stats", "--by", "kind"]).1,
            scorecard::By::Kind
        );
        assert!(Cli::try_parse_from(["agent-fleet", "stats", "--by", "bogus"]).is_err());
    }

    #[test]
    fn hook_unread_eats_any_arguments() {
        assert!(Cli::try_parse_from(["agent-fleet", "hook", "unread"]).is_ok());
        assert!(Cli::try_parse_from(["agent-fleet", "hook", "unread", "--bogus", "-f"]).is_ok());
    }

    #[test]
    fn hook_signal_eats_any_arguments() {
        // Exit 2 from a Stop or UserPromptSubmit hook blocks Claude Code — `hook signal`
        // parses whatever comes after `signal` and always exits 0.
        assert!(Cli::try_parse_from(["agent-fleet", "hook", "signal"]).is_ok());
        assert!(
            Cli::try_parse_from(["agent-fleet", "hook", "signal", "--bogus", "x", "-f"]).is_ok()
        );
    }

    /// `--for dv-3956b` resolves like tell's agent names: the up agent's full id; an
    /// unknown or ambiguous short name is refused.
    #[test]
    fn up_named_resolves_a_short_name_to_the_full_id_and_refuses_unknown() {
        let up = |a: &str| {
            Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::AgentUp(AgentUp {
                    agent: a.into(),
                    host: "h".into(),
                    kind: None,
                    state: AgentState::Idle,
                    pane: None,
                }),
            )
            .into_event()
        };
        let mut s = State::default();
        s.apply(&up("agent:h/s/dv-3956b"));
        s.apply(&up("agent:h/s/dv-292"));
        assert_eq!(up_named(&s, "dv-3956b").unwrap(), "agent:h/s/dv-3956b");
        let unknown = up_named(&s, "dv-nope").unwrap_err().to_string();
        assert!(unknown.contains("no agent named dv-nope"), "{unknown}");
        s.apply(&up("agent:h/t/dv-3956b"));
        assert!(
            up_named(&s, "dv-3956b")
                .unwrap_err()
                .to_string()
                .contains("ambiguous")
        );
        // a downed agent is no resolution target
        s.apply(
            &Envelope::new(
                Actor {
                    kind: ActorKind::Host,
                    id: "host:h".into(),
                },
                "p",
                Known::AgentDown(AgentDown {
                    agent: "agent:h/t/dv-3956b".into(),
                    reason: None,
                    session: None,
                }),
            )
            .into_event(),
        );
        assert_eq!(up_named(&s, "dv-3956b").unwrap(), "agent:h/s/dv-3956b");
    }
}
