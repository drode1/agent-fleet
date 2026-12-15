# The fleet protocol, v1

agent-fleet coordinates many coding agents running in terminal panes across a few machines. It answers
two questions: *what is everyone doing?* and *did my message actually arrive?*

Three rules carry the design:

1. **The protocol is an event schema.** Every fact is a typed event in an append-only log.
   State is a fold over the events (`state = fold(events)`), and every view is a function of the
   state. A new feature is a new event type plus one reducer case.
2. **Messages are doorbells; events are the truth.** A prompt typed into an agent's terminal can
   be lost. So the message is an event first (`msg.sent`), and delivery is a second event
   (`msg.delivered`). A lost doorbell is visible as sent and not delivered, and it is retried.
3. **Humans are authenticated, agents do not speak for them.** An event whose actor is a human
   may only enter through a human-only channel. The one channel is the board's answer route,
   `POST /board/answer`, behind the shared hub token; `POST /events` refuses `actor.kind = human` outright.

## Topology

```
        agent-fleet hub  (one process: SQLite log, reducer, HTTP + SSE, the only sequencer)
           ▲  events / SSE
           │
   agent-fleet host (one per machine and herdr session) ── herdr socket ──▶ agent panes
           ▲
   fleet CLI (agents) ── local spool when the hub is unreachable
```

- **Hub** (`agent-fleet hub`): appends events, folds them, serves `/state` and an SSE feed. It is the
  single sequencer for the task-ownership writes (`task.assigned`, `task.unassigned` and
  `task.state`). It binds a specific
  address (default `127.0.0.1:7710`) and refuses `0.0.0.0` / `::`.
- **Host agent** (`agent-fleet host`): one per machine and herdr session. It publishes presence from
  herdr's push events, reports machine load, memory and disk health, keeps a full local replica
  of the log, and delivers doorbells to its agents.
- **CLI** (`agent-fleet …`): what agents use. Ordinary writes go to a local spool when the hub is down
  and replay later. Exclusive writes refuse instead; the task-ownership writes are exclusive.

The hub is never on a hot path: local locks, builds and merges do not depend on it. Hub down
means degraded visibility, not stopped work.

## Envelope

```jsonc
{
  "id": "01K…",                       // ULID chosen by the writer; replaying it is a no-op
  "v": 1,                              // schema version of this type
  "ts": "2026-01-01T12:00:00Z",
  "type": "blocker.raised",
  "actor": { "kind": "agent", "id": "agent:host1/main/builder" },
  "project": "demo",
  "task": "task:demo/42",              // optional
  "re": "01K…",                        // optional: the event this one answers or closes
  "data": { … }                        // type-specific
}
```

Ids are stable strings: `agent:<host>/<session>/<name>`, `host:<name>`, `human:<handle>`,
`task:<project>/<name>`; an issue's task is `task:<repo name>/<issue>`, so a spawn's assignment and the
agent's own `AGENT_FLEET_PROJECT=<repo name> task add <issue>` name the same task. `<host>` is `AGENT_FLEET_HOST` (default: the system hostname); `agent-fleet host`
and the CLI on one machine read the same setting, so an agent's writes and its presence carry
the same id. `actor.id` must start with its kind (`agent:`, `host:`).

One process's event ids sort in the order it issued them, also within one millisecond. An
`agent.up`'s id can therefore be compared as a session's opening time, as a decoded ULID (either
case), never as text.

`agent-fleet api schema` prints the JSON Schema of every event and of the state; it is committed as
[`schema/agent-fleet.schema.json`](../schema/agent-fleet.schema.json) and a test fails when it goes stale.
The schema describes the shape. The rules below are stricter: required envelope fields per type,
allowed writers, ULID ids, `v: 1`, no unknown envelope keys, and a size limit.

## Types (v1)

| Family | Type | `data` | Envelope needs | Written by |
|---|---|---|---|---|
| presence | `agent.up` | agent, host, kind?, state, pane? — the agent is born: its event id opens the agent's session; one older than the session the agent is up in, or was last in before its down, changes nothing | | host |
| | `agent.state` | agent, state (`idle` `working` `blocked` `done` `unknown`), session? (the `agent.up` id it belongs to) — one naming another session changes nothing; one naming none is folded (older writers) | | host |
| | `agent.seen` | agent, session (the id of the `agent.up` that opened it), state — the heartbeat of an agent already up in the same pane with the same program; one of any other session, or of an agent that is not up, changes nothing | | host |
| | `agent.down` | agent, reason?, session? — one naming another session than the agent's current one changes nothing, so a late down of an older incarnation leaves the new one up; one naming none takes the agent down; one for an agent that is not up changes nothing, so a repeated or late down never releases what was given to the id since | | host |
| | `agent.cleared` | agent: the conversation that was rung is over (its program changed session in place, or its pane is back at a shell), so the tells rung to it have had no ring; written by its host | | host |
| | `agent.renamed` | agent, pane, from?, rule — the fleet, not herdr, set the agent's name (`pane-name-memory`: herdr dropped it when the agent restarted in its pane; `session`: herdr restored an unnamed pane running the last session (`agent_session.value`) of a known agent that is not up elsewhere, kept per host in `sessions.json` in its data dir — a pane back at its shell holds no agent and is not `agent.up`; if it held a known agent the hub had up, by session or herdr name, that is reported once to its lead (the root coordinator's to every up domain lead) as a `BLOCKED` with the `herdr pane run` command that resumes it, nothing started; `adopt`: `agent-fleet adopt <pane> <name>`, which the pane's host registers as an `agent.up` and takes the pane-id record down, reason `adopted as <name>`); written just before the `agent.up` (or, on a re-listing, `agent.seen`) that carries it; the role held by `from`, and every role whose lead is `from`, move to `agent` | | agent, host, human |
| | `host.health` | host, disk_free (worktree volume), disk_total, agents, machine? (load1/load5/load15, cores, memory_used/memory_total, swap_used/swap_total), disk? (the statvfs sample time and cached `dust` breakdown; a cache entry carries `agent` when a spawn proof attributes it), repos[]?, claude_untrusted[]? (sent, empty or not, by every host that can read its home; those of `repos` whose checkout Claude Code would ask to trust, "Is this a project you trust?", for one of the repository's claude profiles: the checkout itself (its path or its real one) not trusted in the `.claude.json` that profile's pane reads; Claude takes a worktree's main checkout by that exact key only, so a trusted folder above the checkout does not count; a worktree under a trusted folder of its own is trusted too, which the list does not see, so it may name a repository Claude would not ask about, never the reverse), stats?, commit? (the commit its binary was built from), behind_since? (since when its 5-minute fetch has found `origin/main` ahead of that commit; every minute) | | host |
| | `agent.usage` | agent, rss_kb?, cpu_pct?, procs?, cwd?, session? (the `agent.up` id the sample is of; one naming another session changes nothing, one naming none is folded) (each scan) | | host |
| | `agent.role` | agent, level? (`root-coordinator` `domain-lead` `implementation-lead` `implementer`; absent `level` removes the role), lead?, domain? | | agent, host |
| machine | `worktree.state` | host, path, repo, branch?, head, unpushed, dirty, dirty_submodules? (of dirty, moved submodule pointers), files[] (only what still differs from the default branch), last_commit, in_main?, herdr? (a linked worktree under herdr's worktree directory: `[worktrees] directory` in its config, default `~/.herdr/worktrees`) (on change) | | host |
| | `worktree.gone` | host, path (a `worktree.state` not newer than it does not bring the tree back) | | host |
| | `worktree.retiring` | host, path, by, at, agent? (a retire owns the tree: until `worktree.retire_ended`, a successful `spawn.result` for a spawn that claims `path` or names `agent` is refused, and the host launches no spawn on it; written only by host `host`, which is `by`; `at` is the attempt) | | host |
| | `worktree.retire_ended` | host, path, done (true: removed; false: kept), at (the `at` of the `worktree.retiring` it ends: an end of another attempt, or from another host, is refused) | | host |
| | `worktree.procs` | host, path, procs, rss_kb, cpu_pct, names[], pids[], orphaned, read_at? (each scan; `procs: 0` once when they end; on macOS the working directories come from the scan's `lsof` read) | | host |
| | `agent.quota` | host, kind, windows[] ({name, used_pct, resets_at?}), plan?, exhausted, read_at (each minute, when anything but `read_at` changes) | | host |
| resource | `resource.taken` | host, resource, pid, cwd?, scope?, since | | host |
| | `resource.waiting` | host, resource, pid, cwd?, scope?, since | | host |
| | `resource.released` | host, resource, pid? (without `pid`: nobody holds or waits) | | host |
| | `resource.limit` | host, name, resources[], max, until? (empty `resources` removes it) | | agent, host |
| safety | `kill.refused` | host, pid, name, reason | | agent, host |
| | `pane.refused` | host, pane, agent, command (the herdr argv found, joined; its first 300 characters) | | agent, host |
| task | `task.created` | title, url? | task | agent, host |
| | `task.assigned` | agent, lead?, expect? ({seconds, source}) — **exclusive** | task; a handoff takeover carries `re` = the assignment it takes over, and a reclaim of a finished task carries `re` = the terminal state it reopens, once that event is a logged event | agent, host |
| | `task.unassigned` | reason? — **exclusive** | task, `re` = the assignment it releases (legacy writes may lack it) | agent, host |
| | `task.state` | state (`submitted` `working` `input-required` `completed` `failed` `canceled`) — **exclusive** | task, `re` = the assignment it reports on (legacy writes may lack it) | agent, host |
| | `task.dep.added` / `task.dep.removed` | on (task is blocked by `on`) | task | agent, host |
| blocker | `blocker.raised` | what, owner?, unblocks_when?, pid?, started? (`pid`: a process on the raiser's host it waits on, `started` when that process started) | task | agent, host |
| | `blocker.resolved` | note? (the raiser's host writes one once the blocker's `pid` is gone or started at another time) | re = the raise | agent, host |
| question | `ask.raised` | question, options[], recommendation?, context?, cause? (`<cause>@<host>`: the root's host's escalation of a stall only a person can clear, see Slow work) | task (none on a host's escalation) | agent, host |
| comms | `msg.sent` | to (an agent id, or `coordinator`), kind, ref, text, closes? (a host digest, `DEADLETTER` or `UNREAD`), group? (a broadcast) | re? (a `DEADLETTER` or `UNREAD`: the tell) | agent, host |
| | `ask.answered` | answer, approve?, approves?, msg — **human only**, via `POST /board/answer` | re = the ask | human |
| | `ask.withdrawn` | reason — drops the ask unanswered, it decides nothing: only the asker, an agent on its lead chain, or the root coordinator, and for a host's escalation any host or the root coordinator (403 otherwise; 409 when already answered or withdrawn), `agent-fleet ask withdraw` | re = the ask | agent, host |
| | `msg.delivered` | to, observed, rung?, attempts?, session? | re = the send | host |
| | `msg.read` | — | re = the send | agent (the recipient) |
| | `handoff` | to, next, done?, evidence[], learned? | task | agent |
| spawn | `spawn.requested` | name, agent, host, session, repo, issue?, branch, profile, brief, level?, lead?, worktree?, in_place?, replaces?, expect? ({seconds, source}), why | re? (a `spawn.queued`: this is its retry — the request is the entry's `started` close, and one naming a `Left` entry never existed) | agent, host |
| | `spawn.started` | agent, run — the host began the request and will run it, written before it touches a worktree, pane or agent; `run` is the host process. Folds only from the host the request names, once, before an answer. A request an earlier host process started and that is unanswered when the host restarts is adopted and answered ok when its agent is already up and was seen `working` since the start (its pane from herdr, its worktree from the request or the request branch), and the success then does what any success does (role, tasks, closing a replaced agent); while a retire owns that tree it waits for the retire to end. An agent that is up but not provably briefed, or whose pane or tree cannot be proved, is answered failed 15 minutes after the start, and left running. With no agent up it is answered `host restarted`, never run again; one no process started is run | re = the request | host |
| | `spawn.result` | agent, ok, pane?, worktree?, error? — folds only from the host the request names, for the agent it names; the spawn table (`spawn_next`) refuses a second answer, except that an ok after `expired` or a failure is a correction to up. Because replica order is not causal, an answer that folds before its request is held, and the held answers apply through the same table, in order, when the request lands | re = the request | host |
| | `spawn.queued` | target, args, host, dir, reason — a spawn refused for the host's load, disk, memory or swap limit, kept for `host` to retry. The entry is one state machine: `Waiting` (tries so far) → `Trying` (the `spawn.retry` attempt) → `Left` (the outcome and whether the requester was told); a `Left` entry is kept a day, like an answered spawn | | agent, host |
| | `spawn.retry` | attempt — the entry's host claims attempt `attempt` before it runs it; a host that stops mid-attempt leaves the entry `Trying` (retried after the claim goes stale), never an unwritten retry. An attempt no newer than the last one claimed is refused | re = the `spawn.queued` | host |
| | `spawn.unqueued` | outcome (`started`, `dropped`, `expired`, `failed`), detail? — the entry `Left` the queue; `dropped` only from its requester, the rest only from its host. `started` is normally the retry's own `spawn.requested` closing it (`re` = the entry); a `spawn.unqueued` `started` closes only an entry with no `spawn.retry` claim; `expired`/`failed` leave the requester a `SPAWN-FAILED` tell (`re` = the entry) that marks the entry `told` when it folds | re = the `spawn.queued` | agent, host |
| | `retire.requested` | agent, host, decide?, rule? (set when a rule asked: `idle.auto_retire`), replace_lead? (the reason a standing lead may be replaced) — the agent's host runs `retire` itself | | agent, host |
| | `retire.result` | agent, ok, outcome? (`retired`, `stashed`, `kept`, `gone`, `refused`, `expired`), text — folds only from the host the request names, for the agent it names, once (a removal also replaces `expired`) | re = the request | host |
| | `trees.requested` | agent, host, repo — after a retire, asks another up host to take the trees the agent left there | | agent, host |
| | `trees.result` | agent, ok, text — what was taken and what stayed, with why | re = the request | host |
| | `merge.requested` | repo, pr, sha, host, allow_pin_rewind?, skip_review? — `[merge] host` runs `merge` itself | | agent, host |
| | `merge.result` | ok, text | re = the request | host |
| | `merge.done` | repo, pr, sha, commit?, skip_review? — a PR `merge` merged or found it no longer open; it ends the PR lifecycle attempt that existed when it was written. The terminal value keeps the `<repo>#<pr>` key, so an open ask naming it can be shown likely moot and spooled READY, review or verdict events of the ended attempt fold to no change; a READY written after the end is evidence of a reopened PR's new attempt | | agent, host |
| | `review.verdict` | repo, pr, sha, verdict (`ready`, `changes`), at_head? — a verdict on the PR at that sha by `agent-fleet verdict`, which also posts the `VERDICT:` trail comment; `merge` reads the verdict in the PR lifecycle, never the comment. The lifecycle counts the verdict only when the writer is the reviewer it names for the PR at that sha whose spawn succeeded, a lead or root (the implementer's chain included), or the reviewer spawned for it by a lead or root under the legacy `reviewer` profile rule; the PR's own implementer's is refused — the implementer being the first worker whose READY tell named the PR (leads, roots and the reviewer never bind), moving with the work through a handoff, with each replaced predecessor still an implementer of that same work — kept with why only while nothing accepted stands, so `merge` can name its writer. A `changes` verdict is a veto and is never refused on writer grounds. The newest accepted verdict at the PR's live head decides. The hub reads that head with `gh` as it takes the event and writes `at_head` (true or false) itself, dropping any value the writer sent. When the lookup fails the hub refuses the verdict (409, `hub could not read the PR head: <cause>`); it is absent only on events logged before the field. A verdict at the live head replaces a kept one at another sha, and a verdict the hub saw was not at the live head never does. An unobserved one does not erase a kept verdict at the live head or at the newest READY's sha unless it names the sha of a newer READY. A `changes` at a sha is replaced by a `ready` at that sha only from the same writer. The writer is whoever the hub token authenticates — the hub does not authenticate per agent, so in a herdr pane `agent-fleet verdict` pins the pane's agent and refuses a disagreeing `--as` | | agent |
| | `review.posted` | repo, pr, sha, findings — the independent reviewer's durable report evidence, written by `agent-fleet review-posted` after its PR comment and before its task closes. The PR lifecycle counts it only from the reviewer it names for the PR at that sha, and only once that reviewer spawn has answered ok; because replica order is not causal, the fold keeps a post that arrives before that proof and promotes it when the proof lands; `review-posted` then says the post is pending until the spawn result lands and exits 0, and exits non-zero only when the post does not count. A fresh READY starts a new attempt, which a prior attempt's post cannot satisfy. The comment remains the human-readable trail. The writer is whoever the hub token authenticates — the hub does not authenticate per agent, so in a herdr pane the command pins the pane's agent and refuses a disagreeing `--as` | | agent |
| | `agent.unmanaged` | host, pid, program?, cwd?, since? — no `program` clears the report; only `host:<host>` may write or clear it | | host |
| | `proc.orphaned` | host, pid, cwd?, why?, since?, started? — one proof state keyed `<host>:<pid>`, with `started` the process-attempt id and `since` that attempt's first proof. A positive proof without `started` folds nothing; `stray in a live worktree` is the report-only state, every other proof the killable `Orphan` state. No `why` is the scan's clear: it touches no keep, nor the service state of its own attempt, and, for this or a newer attempt, leaves an `Unproved` tombstone even with no record yet, so a proof it superseded, folded late, is refused. While a keep stands, a proof of any attempt of that pid is refused. Only `host:<host>` may write or clear it. A write of an older process attempt, or a stale write of the same attempt, is refused. `kill` accepts the proof only from the `Orphan` state and only while the live process's start time is the recorded `started` exactly | | host |
| | `proc.service` | host, pid, unit?, started? — a process a service manager runs, reported only for pids an orphan proof would otherwise hold: a systemd `*.service` cgroup member (a `*.scope` — a login session, a pane — a slice or the root is never one, and whatever the scan's own unit is exempts nothing), or a `launchctl list` job (not `application.*`, not `agent-fleet.*`); service-managed is intentional, never an orphan. It is another state of the same `<host>:<pid>` proof record; a positive report without `started` folds nothing. No `unit` clears the service state; folded only from the host actor it names (`host:<host>`) | | host |
| | `proc.kept` | host, pid, agent, why, until?, started, cwd? — the owning agent (or its lead, via `agent-fleet keep`) declares the process intentional, another state of the same `<host>:<pid>` proof record; `cwd` is where it ran, so a descendant inside that tree started after it is covered too. For a process no worktree owns, `agent` is `--for` or the caller, written by the named agent itself, a domain-lead or the root-coordinator. Wherever the writer's pane is, the fold accepts it only while writer and owner are agents the hub knows up and the writer is the owner, in its lead chain, a domain-lead or the root-coordinator. A re-keep replaces, and an `until` already past folds nothing. A keep is never refused as stale against a scan written on the host's clock | | agent |
| | `proc.unkept` | host, pid, started — the host's scan ends the keep of that process attempt because the process is gone or a zombie. Another start on the kept pid is no end (a stepped wall clock moves a Linux start): a reused pid stays kept, failing closed, until its process exits too. Only `host:<host>` may write it, and a start that does not name the standing keep's attempt folds nothing | | host |
| | `proc.hog` | host, pgid, procs, pids[]? (first members, at most 1024), cpu_pct?, chain[], started?, since?, stopped?, stopped_at? — a process group at or over 50% CPU for three scans and at least 15 min, owned by no agent pane or held lock; no `cpu_pct` and no `stopped` clears the report; folded only from the host actor it names (`host:<host>`) | | host |
| | `proc.hung` | host, pid, pids[]?, agent?, command?, started?, evidence?, since?, checked?, notice? — the topmost hung process an agent started and the hung ones under it (the watch tick, every 2 min); no `evidence` clears the report. `notice` is `{state: untold}`, `owner_told` or `escalated` (with `at`) and only moves forward; no `notice` keeps the stored one (no writer sets it yet; a binary without the field drops a record that carries it, so every reader upgrades before the first writer does). A report naming another `started` starts a new episode; a clear whose `started` is older than the stored one is refused, and one with no `started` clears whatever stands; folded only from the host actor it names (`host:<host>`) | | host |
| | `proc.detached` | host, pid, agent, cmd?, started?, sid? (the job's own session, Linux: `run --detach` starts it with `setsid`, so sid == pid; kept in `State.job_sessions` past the record's clear, until the agent's `agent.down` or the host's clear with `sid`, sent once no live process holds that session and its number may be reused, or its pid already leads a process newer than the job; neither clear judges a job started after the host's process-table read; a clear with `sid` ends the session and leaves the group records alone; the same agent's later leader record, `sid == pid` and started after the session's job, takes its reused session over; another agent's record never moves a session, as its `started` is its own claim: only the host's end clear does, handing the session to the group record at that pid when it started after the ended session, #477) — a `run --detach` process group: `pid` is the leader's, which is also the group id, `agent` the owner its retire stops, `started` pins the leader against pid reuse; folded only from the agent it names, with `started`; no `started` clears the record, only from the host actor it names (`host:<host>`) — the leader is gone or its pid was reused | | agent, host |
| | `agent.stuck` | agent, cause?, detail, until?, session? — no `cause` clears the record. One for an agent that is not up, naming another session than the agent's current one (#477), or a `cause` written before the agent last started working, is dropped | | host |
| | `agent.signal` | agent, program, signal, detail? — a stop kind (`rate_limit`, `quota`, `error`, `account`, `permission`, `question`, `context_full`, `compacting`) stops the agent; `compacted` ends a `compacting` stop only; `idle` changes nothing; `prompt`, `turn_end`, `resumed` and unmapped ones end the stop. Dropped: of an agent that is not up, or written before the current incarnation's `agent.up` | | agent, host |
| update | `update.requested` | host?, target? (read only, no release writes it yet) — every host (or only `host`) pulls, then rebuilds and restarts when the pulled commits change the binary; written by `agent-fleet self-update` as `host:<this machine>`, and by a host's own timer for itself | | host |
| | `update.result` | host, ok, commit?, error? (`{host, outcome}` with `current`, `skipped`, `replaced` or `failed` is also read, for the next release to write) — folded only from the host actor it names, only for a host the request asks (any host when it names none), first answer per host | re = the request | host |
| sweep | `sweep.requested` | host? — every host (or only `host`) runs its disk sweep now, with the same proofs, past its timers and pressure triggers, stale target caches going however much room the disk has (Docker prune and the repos' `[sweep] clean` keep their own free-space gates); written by `agent-fleet sweep`; only a host acts on it, for itself, at most an hour after it | | agent, host, human |
| | `sweep.result` | host, report (freed space per filesystem, what was removed and kept, and why) — folded only from the host actor it names, first answer per host | re = the request | host |
| rotate | `rotate.nudged` | agent, session, why — the host asked the root coordinator `agent` to rotate the `agent.up` incarnation `session`; the fold takes it only from that agent host's actor and only while `agent` holds the root-coordinator role, into `State.rotations` | | host |
| | `rotate.started` | agent, session, attempt — `agent` began rotation `attempt` of `session`; attempts increase monotonically, and a start of an older attempt or another session folds nothing. The fold takes it only while `agent` holds the root-coordinator role | | agent |
| | `rotate.failed` | agent, reason, session?, attempt?, at_shell? — rotation `attempt` of `session` failed; the rotating coordinator writes its own, and its host may write the one failure the session cannot (the detached finish process is gone). The fold takes it only while `agent` holds the root-coordinator role, or when that attempt's accepted start already proves it was the coordinator's. A legacy report without `session` or `attempt` is kept in the log but folds nothing. A session- and attempt-tagged report of any newer attempt folds even when its `rotate.started` was lost. The failure stands in `State.rotations` (a `doctor` `rotate` finding) until a new incarnation of `agent` comes up | | agent, host |

`ask.answered` closes an `ask.raised` from the board's Inbox. The hub writes it together with the
`msg.sent` (kind `ANSWER`, or `APPROVED` when `approve` is true; `ref` = the ask) that rings the
asker's doorbell, so an answer is never recorded without its message. `msg` names that send, and
the host's `msg.delivered` for it is the ack: the Inbox item reads *sent*, then *acked*. `approve`
is a separate, explicit act, never implied by picking an option, and `approves` holds the exact
question text it applies to. Only asks from a `root-coordinator`, `domain-lead` or
`implementation-lead` are in the Inbox and answerable; an implementer's lead answers for it.

`ask.withdrawn` drops an `ask.raised` that went stale — the PR merged, a later release
superseded the gate, the human answered in chat — without deciding anything, so it is not
limited to the board's human channel: `agent-fleet ask withdraw <ask-id|task> --reason <text>`
(the task names its one open ask; several asks for the id, `agent-fleet ask ls` lists the open
ones) writes it for the asker, an agent on the asker's lead chain or the root coordinator. The
sequencer refuses anyone else (403), an ask already answered or withdrawn (409) and an ask
that does not exist (400). The fold takes the ask off the open asks and keeps it, with the
reason and the writer, for 24 h.

Task states follow the A2A task lifecycle names, so tools that know A2A read them as-is.
Ownership is one explicit phase in the fold, not a state field beside an owner field: `queued`;
`owned` (owner, the `task.assigned` id that opened the ownership, when it opened, and the open
sub-state `working`/`input-required`); `orphaned` (last owner, that assignment id and the open
sub-state); or `finished` (outcome, closer, the terminal `task.state` id, and the assignment and
last owner it closed with, when it had any). A finished task has no live owner; the finisher is
history readers may show, never a claim the sequencer protects.

The sequencer and the fold use one transition table. A task exists from its `task.created`, or
from the `task.assigned` that first sights it; a state or release write before either is refused.
Dependency and handoff writes are not sightings either: they apply only to a task that exists.
A claim moves `queued` or `orphaned` to `owned` with a new attempt; a claim of `finished` is an
explicit reclaim and reopens it as `working`, except that a handoff takeover never reopens a
finished task. The reclaim names the terminal `task.state` it reopens in `re`: a claim written
before that close but sequenced after it is refused, not silently made the new owner. A second
claim of an `owned` task is refused except the handoff takeover. The owner, an agent on its lead
chain or the root coordinator may write `working`/`input-required`, a terminal state, or a
release for an owned task. Those `task.state` and `task.unassigned` writes name the current
assignment id in `re`, and a handoff takeover names the assignment it takes over; a write naming
an older attempt is refused. Events written before attempts existed carry no `re`; the fold
skips the actor and one-PR checks for that history, but the table's other refusals apply to it
too, so a refold drops a terminal after a terminal, a bare reopen, progress on a queued or
released task, and a write about a task that was never created. The sequencer refuses a new
write that omits the attempt once the assignment is a logged event. `submitted` on an owned task, a bare non-terminal state on a
finished task, and terminal after terminal are refused. A terminal state by the last owner, its
lead chain or the root coordinator closes an orphaned task; any other progress on one is refused.
A terminal state closes a still queued task (there is no owner to protect).

Attempts are a rolling-upgrade migration, not a second ordering system. Writers that read the
hub's `/state` and send the current attempt or terminal id can run against an old hub, which
accepts `re` without enforcing it; therefore writers and host daemons upgrade before the hub.
Once the hub upgrades it refolds the whole log: pre-upgrade writes that carried no `re` keep the
order they were originally sequenced in, while their assignment and terminal event ids become the
attempts new writers must name. A hub-first upgrade makes old writers unable to release or finish
tasks those writers already own and is not a supported order.

Ownership is tied to a live implementer or implementation-lead pane, not to a pane that has
already gone: an `agent.down` moves that owner's open tasks to `orphaned` in the fold and
resolves the blockers open on those tasks. A domain-lead or root-coordinator task survives `agent.down`,
because that role survives the restart and its holder comes back under the same id. An explicit
retire is different: a `retire.result` of `retired`, `stashed` or `gone` releases the owner's open
tasks and drops its process keeps whatever level it holds; `kept`, `refused` and `expired` release
nothing. A request is `requested` until its one answer closes it with that outcome. It pins the
agent's life (the `agent.up` that began it; a re-up in the same pane keeps it) at the moment it was
asked: a newer life, or for `idle.auto_retire` new work since, is refused by the host, and a late
answer releases nothing of a newer life. The host answers a request older than 15 min `expired`; a session that does not run the agent does so only after 30 min. If the retire ran all the same, its `retired`, `stashed` or `gone` replaces that `expired` and releases as above. This release is part of the
fold, not a synthetic event appended behind anyone's back. A domain-lead or root-coordinator is a
standing lead: `agent-fleet retire` refuses one (`standing lead; leads are not retired`) wherever
the command runs, unless `--replace-lead <reason>` says why the lead is being replaced. Every retire
by agent name goes through the hub, even on the agent's own host: the hub's append order is the
order whose fold pins the agent's life, and only the host may write a retire's result. For a
standing lead the refused `retire.result` is the logged refusal, and the request carries the
replacement's reason as `replace_lead`. The host journals a taken request before running it and
the exact answer and its follow-up events before publishing them (`retire-spool` in the instance
data dir): after a restart it sends them again rather than run the retire again, while a crash
before the answer was complete takes the request up again. The CLI asks nothing of a host that
has sent no health for 3 min and says to restart it. The journal gives up after 24 h on an event
the hub keeps refusing and on an unfinished entry whose request is closed. A host that cannot write that journal
refuses the request.

`agent-fleet task rm --orphaned` is the coded backlog sweep for logs written before that rule:
for every open task whose owner is gone, and every ownerless open task past `submitted`, it
writes the existing events — `task.unassigned` with reason `retired`, `task.state` (`canceled`),
and a `blocker.resolved` for each blocker open on the task. The task writes carry the current
assignment id in `re`. A `submitted` task with no owner is queued work that no agent has
started, not a corpse, and survives the sweep. Tasks of live domain leads and the live root
are outside the sweep by definition; tasks of leads retired long ago are not exempt. The
ownership table still decides what the sweep's actor may write: one still owned by a down lead
takes its owner, its chain or the root coordinator, and an orphaned one its last owner, that
chain or the root. One refused task does not stop the rest; the sweep reports every task it
could not write. The sweep reads the hub itself and refuses rather than choose a bulk cancel
from a stale replica or spool it for later. Running it again is a no-op.

`agent.role` declares an agent's level of responsibility — `root-coordinator`, then `domain-lead`,
`implementation-lead`, `implementer` — and the lead it reports to, with `domain` naming what a
domain lead owns. Whoever spawns the agent, or the agent itself, writes it
(`agent-fleet role <agent> <level> --lead <lead> --domain <domain>`); it is never guessed from a
name or a pane. A role can be declared before the agent's first `agent.up`, survives the agent
going down and coming back, and only an `agent.role` without `level` removes it. An agent's
reports (`agent-fleet role`, and what keeps a lead from being idle) are only those that are up.

`agent.quota` is the usage quota of one agent program account on one host — each machine is
logged in to its own accounts, so `kind` (`claude`, `codex`, `devin`, `agy`, `omp`, or anything new) is
scoped per host. A claude profile that exports `CLAUDE_CONFIG_DIR` is a separate account: its
quota kind is `claude@<the configured value, with non-path characters percent-encoded>` rather than plain `claude`, so routing and `ps`
never confuse it with the stock account. The raw configured value is the account key, so different
spellings of one directory are different keys, except an empty value or the stock directory
spelled `~/.claude`), which stays plain `claude`. The same directory as an absolute path keeps its
own key and reads the stock file. Only a value declared in the profile's `env` splits
an account: a `CLAUDE_CONFIG_DIR` the pane merely inherits counts toward plain `claude`, so a claude
profile should set the variable or unset it. A pane herdr restores after a restart is a fresh shell
without the profile's exports, so an agent resumed there runs on the account that shell names. The host samples three file/cache sources every minute:
the newest session log under `~/.codex/sessions` for codex, the
`claude-rate-limits*.json` files in the fleet data directory root for claude (written by
`agent-fleet hook statusline`, the status-line wrapper that stores the `rate_limits` it is fed
and passes the input on to the command it wraps; the hook picks the file by the
`CLAUDE_CONFIG_DIR` it inherits, `claude-rate-limits.json` for the stock directory and a digested
name for any other; a configured account reads its own file, and plain `claude` reads the newest
file no profile's account claims, or only the stock file while some profiles cannot be loaded), and the newest cached `devin auth status` under `~/.cache/devin/cli` for devin. For agy (Google
Antigravity CLI) it runs a 20-second `agy -p "/usage" --output-format json` probe every five
minutes, with stdin closed so a logged-out CLI cannot wait for an authentication code and with
`--log-file` pointed at the null device so the probe itself does not fill agy's log directory.
agy's rows are normalized to
`gemini 5h`, `gemini week`, `claude/gpt 5h` and `claude/gpt week`; epoch reset times mean the
bucket has not started and are omitted. An authentication failure is a report with no windows and
`exhausted: true`. Unlike the file/cache reads, a successful agy probe is published even when its
numbers are unchanged: its `read_at` is the probe time and is the freshness fact spawn routing
uses. `read_at` stamps the data itself, not the scan, so the views can say how stale the numbers
are; a quota event whose `read_at` is older than the folded row does not overwrite it, however
late the event arrives.

A folded row is in one state at a time, read against the clock: **out by window** (a 100% window
whose reset is still ahead), **out by flag** (else, an `exhausted` read at most 30 min old),
**stale** (an older `exhausted` read, not believed) or **ok**. `exhausted_since` is the start of
the current outage: a report that finds the account out keeps it only if the previous row was
still out when that report was read, so a reset no report saw starts a new outage.

agy checkpoints its own context, so there is no context-full footer to
read, and `agy` is a native binary, so `ps` shows `agy`.

## Rules the hub enforces

- **Strict on write.** `POST /events` accepts only known types at `v: 1`, with no unknown fields
  in the envelope or in `data`, with the envelope fields the type needs, at most 64 KiB, and from
  an allowed actor kind, and with every recipient (`msg.sent.to`, `handoff.to`,
  `task.assigned.agent`, `agent.role.agent`, `agent.role.lead`) a full agent id — or, for
  `msg.sent.to` only, the role name `coordinator`. A malformed or oversized event is `400`; a forbidden actor (any `human`,
  any `hub`, or a kind not in the table) is `403`. The board's `POST /board/answer`
  (`{ask, answer, approve?}`) is `400` for an unknown ask or an empty answer, `403` for an ask
  outside the Inbox, and `409` for one already answered. Clients apply the same rules before sending,
  so an invalid event is refused locally and never spooled.
- **Exclusive assignment and ownership writes.** `task.assigned` for a task that already has
  an owner is `409`. The check and the append happen under one lock. Release with
  `task.unassigned` or finish the task to free it. Claiming a finished task is an explicit
  reclaim naming the terminal `task.state` it reopens in `re`: it reopens the task (`working`),
  so it is exclusive again. A bare `task.state` never reopens one. A handoff is the one takeover
  (#474): the host of a `spawn.requested` with `replaces` may assign the replaced agent's task to
  that spawn's agent; nobody else may, and not to another agent, and never a finished task (#477):
  only the lead or a plain claim reopens one. The takeover names the assignment it acts on in
  `re`. `task.state` and `task.unassigned` go through the same table: they must name the current
  assignment in `re` and come from the owner, its lead chain or the root coordinator, or the
  write is `409`. The fold applies the same table to what is already in the log, except that
  pre-attempt writes are kept in their historical order, and leaves a refused move unchanged.
- **A handoff moves the work (#474).** Once a spawn with `replaces` succeeds, its host assigns
  the replaced agent's open tasks as they stand once the spawn is done (one it finished or
  released before that read stays so), and the spawn's own task when it is open and unowned then
  (even one released meanwhile: it is the spawn's), to the new agent, so they stay owned after
  the old one's `agent.down`. Each takeover names the attempt it acts on. When the hub refuses
  that attempt as stale, the host re-reads the hub and retries once against the authoritative
  attempt if the task is still the replaced agent's open work (or an orphan whose last owner is
  the replaced agent). A task that still cannot move is named in the lead's `HANDOFF` tell
  (`ref` the new name): `<old> → <new>, profile <profile> (<why>)`. If the host cannot read the
  task list, no task moves and the tell says so. The replaced agent's pane and workspace are
  closed only when its start is verified and every task moved, so review tells and FIX requests
  go to the right agent.
- **One handoff state per incarnation (#640).** The state is on the replaced agent's own spawn:
  `none`, `requested`, `replaced` (`old_closed`), `failed`, `suggested`; the table is
  `handoff::next`. `replaces` is read as that spawn's request id or the agent id, and `handoff`
  as who asked (`quota`, `worn`, `manual`; absent reads as `manual`). Writers still send the
  agent id and no `handoff`, so an older peer takes the event; the new shape ships later.
  A request is never spooled: the hub
  answers `409` to a second one while one is open or done. A host asks nothing on its own after
  `HANDOFF?`. A failed or expired spawn allows a retry.
  The PR lifecycle's implementer binding moves at that successful spawn too — never at a mere `agent.up` a failed
  handoff may have reached first — so even the replaced worker's late `READY` binds the
  replacement; the predecessor remains an implementer of the same work for verdict independence.
  If the replacement is still that work's active reviewer, the move is refused for independence
  and the same successful-spawn evidence is re-offered when the review finishes or its reviewer is
  replaced. A replacement's `READY` that folded before the successful handoff is kept as durable
  evidence and replayed through the same transition when the handoff lands, with the handoff's
  profile, repository and lead filling what the early fold could not yet know.
- **One implementer, one PR (#457), the lead's call.** `task.assigned` to an `implementer` that
  already sent a `READY` in its current incarnation (`State.delivered`, cleared on its
  `agent.down`; a handoff's replacement inherits its predecessor's when it comes up, as it
  continues that PR, #477, and the handoff's host may still move the predecessor's work to it)
  is `409`, unless it owns the task or was its last owner, or the assigner is on its lead chain
  or the root coordinator: whether one PR or several is faster is the lead's call. So the implementer
  claims no new work itself and no other agent gives it any. A task done or a tell sent without a
  `READY` binds nothing, and only `implementer` is bound. The sequencer and the fold use the
  same rule.
- **Idempotent append.** An event whose `id` is already in the log is acknowledged as
  `{"duplicate": true}` and not appended again, before any other check, so replaying an
  accepted event never fails, even after the rules tighten.
- **A readable log.** The hub refuses to start on a log holding events it cannot parse or fold:
  that means the binary and the log drifted apart. A task event the ownership table refuses is
  not a parse failure; it folds as no change, exactly as the sequencer would have refused it.
- **Bearer token.** Every endpoint needs `Authorization: Bearer <token>`; a missing or unknown
  token is `401`. The hub creates a random shared token file (mode 0600) on first start;
  clients read the same file.
- **The token binds the actor.** `agent-fleet mint-token <scope> --out <file>`, run where the
  hub runs, writes a new token to `<file>` (mode 0600) and appends `<scope> <token>` to the
  hub's token table, `hub-tokens`. The hub reads the table when it starts. A `host:<name>`
  token may post as `host:<name>` and as agents `agent:<name>/…`; an `agent:<name>` token only
  as agents `agent:<name>/…`. The shared token may post as any actor, except a host that has a
  `host:` token of its own. Any other actor is `403`, checked after the duplicate check, so a
  replay is still acknowledged. Every valid token reads; only the shared token answers the board.
  Upgrading changes nothing until the operator mints tokens: no table, the shared token keeps
  every right it had. Migrate one host at a time: mint `host:<name>`, copy the file to that
  host, run its `agent-fleet host --token-file <file>` (the flag, not `AGENT_FLEET_TOKEN_FILE`,
  which its agents would inherit), restart the hub. From then on only that file posts as that
  host. To take the shared token away from a host's agents, mint `agent:<name>` and make it
  that host's `token` file. A token file guards against other hosts, not against a process of the
  same Unix user on the same machine, which can read it (see Who can post as a host).

## Who can post as a host

A `host:<name>` token stops other machines from posting as `host:<name>`. It does not stop that
host's own agents. The host agent runs as the Unix user its agents run as, and that user can read
every token file the host reads. So an agent can post as its own host, for example a `proc.hung`.
That report alone kills nothing: `agent-fleet kill` checks every hung report against the live
process itself (see Killing processes), so a forged report cannot kill a process that is not
idle by the watch's rules.

The host cannot yet run as a separate user. Each of these host features needs the agents' uid,
and each runs in the host agent, not in the agents' CLI:

- **herdr.** herdr creates its socket with mode 0600, owned by the agents' user. Another
  non-root user cannot connect, so presence, doorbells, spawns, stuck causes and handoffs stop.
- **The process scan and the watch tick.** On Linux, `/proc/<pid>/cwd` and `/proc/<pid>/fd` of
  another user's process are unreadable without ptrace access, so `agent.usage` loses its cwd and
  `worktree.procs` and the orphan proofs miss processes. `lsof` run as another user exits 0 and
  leaves out the agents' sockets and output files. The watch tick then sees a server or a writer
  as idle and reports it `proc.hung`: a false proof that `kill` accepts. On macOS, `lsof` needs root
  for another user's processes.
- **Spawns.** The host runs `git fetch`, `git worktree remove`/`prune` and `git branch -D` in the
  agents' checkout, and the `ready` script in the new worktree. As another user these fail on
  permissions or leave files the agents cannot change, and git refuses a repository another user
  owns unless `safe.directory` names it.
- **Quotas.** The host reads `~/.codex/sessions`, `~/.cache/devin/cli` and
  the claude rate-limit files in its own data directory, and runs `devin auth status`, all as its own
  user. As another user it reads another account, or nothing.
- **Device orphans (macOS).** `simctl list devices booted` lists the caller's simulators. As
  another user the list is empty, so a tool on a booted simulator looks orphaned when it is not.

Root reaches herdr and every process, but then `git` and `ready` write root-owned files into the
agents' repositories, and quotas and simulators are read for root. So root is no answer either.

The host never signals an agent's process: `agent-fleet kill` runs in the agent's own CLI as the
agent, the TUI's kill runs as the operator, and the host signals only its own update build.
Self-update needs only the host's clone, `git` and `cargo`.

What the operator can do today:

1. Mint `host:<name>` on the hub machine and run that host with `--token-file <file>` (see The
   token binds the actor). Other machines can no longer post as that host.
2. Mint `agent:<name>` and make it the host's `token` file in its data directory, the file every
   agent CLI on the machine reads by default. Its agents lose the shared token, but they can
   still read the host's own file.
3. Keep the hub out of the agents' reach: run it on a machine, or as a user, no agent runs as,
   from a binary and a data directory agents cannot write. Its data directory holds the shared
   `token` and `hub-tokens`, every scoped token. The hub follows its binary, so a binary an agent
   can replace runs the agent's code as the hub. Agents that cannot read the hub's URL file need
   `AGENT_FLEET_HUB`.

## Tolerant on read

A reader keeps an event of a type it does not know, or of a known type at a newer `v`, verbatim,
skips it in the fold, and counts it in `state.unknown`. It never crashes on it and never drops it
from the log, so host agents and CLIs upgrade independently of the hub.

## HTTP API

| Method | Path | |
|---|---|---|
| `POST` | `/events` | append one event; `200 {"id", "duplicate"}`, or `400/401/403/409/500` with `{"error"}` |
| `GET` | `/events?after=<id>&limit=<n>` | the log in arrival order after the given event, at most `limit` (default 1000); `410` if the cursor is not in the log |
| `GET` | `/events/stream?after=<id>` | SSE: the backlog after the cursor, then live events; `410` for an unknown cursor |
| `GET` | `/state` | the folded state |
| `GET` | `/schema` | the same document as `agent-fleet api schema` |
| `GET` | `/board` | the state, `doctor`'s findings and the worktree each agent is in: what the board page reads |
| `GET` | `/` | the board page itself, without a token: it holds no data and reads `/board` with the token it is given |
| `GET` | `/stats?since=<s>` | the hub's vitals and numbers read off the last `s` seconds of the log (see Metrics) |

The cursor is an event id, but order is **arrival** order at the hub. A spooled event with an old
ULID that arrives late is still returned after the cursor, so a follower never misses it.

## State

`GET /state` returns `hosts`, `agents` (state + since), `roles` (level, lead, domain, by, since)
keyed by agent id, `spawns` (the request, who asked, the result and answer time) keyed by
`spawn.requested` id, `spawn_started` (the run and time of each started one)
— kept for 24 h after its answer (or its request, when unanswered), and never while the agent
is still up — `early_spawn_results` (answers whose request has not folded yet, kept the same 24 h)
— `spawned` (every agent a spawn answered `ok`, the compact indefinite proof cache
attribution uses after the full spawn record prunes), `updates` (who asked, each host's
`update.result` as one explicit state per host — `asked` (no answer yet), `updated`
or `failed` with the commit each names, and the error on a failure; a terminal state refuses a
second answer; `/state` carries each as `{host, ok, commit?, error?}`) keyed by
`update.requested` id,
kept for 24 h — unless a host still runs the commit its failed answer reports — `disk_sweeps` (who asked, the one host it asks, each host's `sweep.result`) keyed
by `sweep.requested` id, kept for 24 h — `quotas` (windows, plan, exhausted, read_at, exhausted_since — when the reports
first showed the account out) keyed by `<host>:<kind>` (for a separate claude account, the `claude@<configured value, with non-path characters percent-encoded>` kind), `hogs` (the hot process-group report and
when it was last refreshed) keyed by `<host>:<pgid>` and kept for 24 h, `proofs` (one
process-attempt state — killable or report-only scan proof, keep or service claim, or the
unproved tombstone; every scan or claim state carries the attempt's mandatory `started`, and
a tombstone prunes 24 h after its last accepted write so cleared pids do not accumulate forever)
keyed by `<host>:<pid>`,
`tasks` (`phase` — queued; owned with owner/assignment/assigned_at/sub-state; orphaned with
last owner/assignment/sub-state; or finished with outcome/by/terminal plus the assignment and
last owner it had, when it had them — plus since, lead, expect?, blocked_by, handoffs; each task
also carries the flat `state`, `owner` and `assigned_at` compatibility view readers before
`phase` needed), open `blockers` and `asks` (with their context link) keyed by their raising
event id, every tell (`mail`, keyed by its `msg.sent` id, with one state: below), `escalated`
(tells handed back to their sender as `UNREAD`, while queued), `gone` (when each agent not up
went down, 24 h), the id of the `last` event folded, and the `unknown` count.

A spawn is one stored phase — `requested`, `running`, `up`, `failed` or `expired` — not a set
of independently nullable fields. Its fold moves `requested` to `running` on the one legal
`spawn.started`; `running` to `up`, `failed` or `expired` on the one legal answer; and a
`failed` or `expired` answer to `up` when the same host later corrects it with an ok result.
The wire keeps the older shape (`result`, `answered`, `spawn_started`) so mixed-version peers
can read one another, but the reducer carries each phase's data only on that phase.

A tell's state, with the only moves the fold makes (any other event leaves it as it is):

| From | Event | To |
|---|---|---|
| `sent` | `msg.delivered` with `ack`, `attempts` not 0 | `delivered` (`at`, `rings` 1) |
| `sent` | any other `msg.delivered` | `dropped` |
| `delivered` | `msg.delivered` with `ack`, `attempts` not 0 | `delivered` (`rings` + 1; 1 if rung to another agent) |
| `delivered` | the `agent.down` of the agent rung (not `gone from herdr`), or its `agent.cleared` | `delivered` (`rings` 0: no recipient has had one) |
| `sent`, `delivered` | a `TELL-DIGEST` naming it | `digested` (`digest`) |
| `sent`, `delivered`, `digested` | the recipient's `msg.read`, of it or of its digest | `read` (`by`, `at`) |
| `sent`, `delivered`, `digested` | a `DEADLETTER` naming it or its digest | `dead-lettered` (`letter`, `at`) |

A `msg.delivered` counts only from the recipient's host and for the current recipient (none while
its role is vacant). One whose `session` is not the recipient's current `agent.up` (an older one, or the recipient is
down) is refused; a session changed in place (`/clear`) opens a new `agent.up`. A digest closing
a digest does not take it. `read`, `dead-lettered` and `dropped`
are final and kept 24 h.

## Doorbells

`agent-fleet tell <agent> <TYPE> <ref> <text>` writes `msg.sent`. `<agent>` is an agent that is
up — a full id or its short name — or `coordinator`; anything else (an agent or pane that is
gone, `coordinator` while no agent that is up holds the role) is refused with a non-zero exit
and nothing is written. `coordinator` stays in the event: the host resolves it at each delivery
attempt to the up agent holding the `root-coordinator` role (of several, the latest declared),
so a message already queued follows a coordinator that restarts in another pane or hands over.
The host agent of the recipient's machine types it into the agent as

```
[agent-fleet <from>→<to>] <TYPE> <ref>: <text> (event <id>; ack: agent-fleet read)
```

The `[fleet` prefix marks the turn as machine-sent, so it is never mistaken for a human
instruction. The host agent rings an `idle` or `done` agent, never a blocked one, and writes `msg.delivered`
only after it has itself observed and logged the agent turning `working` after the prompt: a prompt
that was merely submitted proves nothing. A `working` blip can be only the typing's redraw: a wedged
codex pane flips `working` for a second and back to `done` with no turn. So for an agent whose
program (the agent's current kind) has reported a `prompt` signal before, the host also waits up to
20 s for a `prompt` from it after the ring, once per recipient per pass. Without one,
`msg.delivered` records `observed: done` (and the host counts a ring failure); the fold treats it
like any acked delivery: the tell stays unread and is retransmitted on its usual backoff, and the
deaf-agent `STALLED` is what tells the lead. A busy `claude` agent is the one exception. It queues input
typed mid-turn, so it is rung at once (its pane re-read as `working`) and `msg.delivered` is
written once the doorbell's event id shows on its screen 2 s later. It is never rung while its
screen shows a selection dialog (`Do you want to…`, a `❯ 1.` option list, `Esc to cancel`): the tell
stays pending, since an Enter there would answer the dialog. A ring whose text is not on the screen
after 2 s (or whose screen cannot be read) is logged as an alert and left pending; it is never typed a
second time, and is acknowledged if the text later shows. An unreadable screen blocks a queued ring like a dialog. Any other `working` agent (Devin CLI,
Codex: they take no typed input mid-turn) gets the doorbell in its **mailbox** instead, a
file in the host's data dir (`mail/<pane>/<agent name>/<event id>`, cleared when the host starts), and `agent-fleet hook mail`, its harness's
`PostToolUse` hook, hands it to the agent at its next tool call as `additionalContext`; a turn
made of tool calls never goes idle, so this is its turn boundary. A doorbell gone from the mailbox
was taken, and the host then writes `msg.delivered` (`ack: true`). One still there when the agent
stops working or leaves the pane is taken back (the hook renames a file before reading it, so only
one of the two gets it) and the agent is rung as usual. A blocked agent waits. A failed ring is retried at most once a
minute; if `msg.delivered` itself cannot be written, the message stays pending and the event is
written again, without typing again. An attempt belongs to one recipient and one of its program's
sessions (herdr's `agent_session`): when the role moves, the session changes or the agent leaves
its pane, the tell is rung afresh, and a mailbox file taken for the earlier attempt delivers
nothing. A ring typed and not seen is kept across a host restart (`unseen-rings.json` in the data
dir), so it is not typed twice. So is every queued ring before it is typed, and a `msg.delivered` still
to be written. `agent-fleet doctor`
raises `undelivered` for an up recipient whose tell has waited 10 minutes.

`agent-fleet broadcast <TYPE> <ref> <text>` tells an audience, with exactly one of `--all`,
`--repo <owner/repo>`, `--holders <resource> [--host h]` (holders and waiters of a resource; a
hold's cwd maps to the agent whose tree, spawned or first cwd, contains it), `--host <h>` or
`--leads` (the up root coordinator and the domain and implementation leads). It writes one
`msg.sent` per up recipient, all with the same `group`; the sender is never a recipient. The text
starts with `[1 of 4 via --repo o/r, by sender]`, so the doorbell and the digest show the
audience. An agent's repo is its spawn's, else the connected repo whose checkout holds its tree,
else `none`; an agent with no repo is only in `--all` or `--leads`, never in `--repo`, `--holders` or `--host`. `ps` shows the column. Every audience is the **fleet
tree** only: the root coordinator plus each agent whose lead chain — its role's lead, else its
spawn record's — reaches the root. A pane outside it (an `agent.up` with no spawn record and no
role, or a chain that dead-ends short of the root) is never named: each is skipped and the
summary line counts them (`broadcast <id>: 3 agents (--all): boss, a, b; skipped 1 outside the
tree`). Only the root coordinator and
domain leads broadcast. From any other agent the command writes one `ASK` to its lead (else the
coordinator) with the audience, type and text, and the lead re-sends it if it agrees. The gate is the CLI's: `--as` or `AGENT_FLEET_AGENT` bypass it, which is enough against honest-but-sloppy agents, not against a deliberate one. A plain
`tell` from such an agent is unchanged for its lead, the coordinator and an agent on its task (its
lead or reports, an agent with the same lead, or the same repo and issue); to any other agent it is forwarded the same way once
the same sender, type, ref and text went to 3 other agents in the last 10 minutes.

A machine `fleet.toml` may set `[[locks]] name = "mac-sim"` with `notify = ["build-slot",
"repo:o/r"]`. When the host sees that lock granted, it writes an `INFO` (holder, scope, since) to
the holders and waiters of the listed resources and the agents of the listed repos, except the old and new
holders' own agents, as one group. No `notify`, no broadcast.

### Read and retransmit

A ring is not proof the agent saw it: Claude Code can drop queued input. So every tell goes
**sent → delivered → read**. The doorbell ends `(event <id>; ack: agent-fleet read)`, and the
recipient pulls its own mail with `agent-fleet read` at every turn start: it prints each tell sent
to it (or to a role it holds) that it has not read and that has not expired, delivered or not, oldest first with the
**original** sender and send time, then writes one `msg.read` per tell (`re` = the send). Only the
recipient's own `msg.read` counts; one from any other actor is ignored. A tell read before its
ring is never rung.

A ring that asks for the ack writes `msg.delivered` with `ack: true`; only such a delivery leaves
the tell unread (a `msg.delivered` without it, from a host older than the ack, delivers for good,
so an upgrade never re-rings the day's tells). A delivered tell with no `msg.read` is rung again (a
retransmit, written as another `msg.delivered`) 5 min after its delivery, then 10, 20, 40 and
60 min after each further one, at most 6 deliveries in all; then it stays unread on the board. A
retransmit follows the rules of a first ring, except that its old ring on the screen proves
nothing: once typed it counts as rung, and it is typed at most once per backoff step, even when
its `msg.delivered` has to be written again. A tell to a pane outside the fleet tree is rung
once, never retransmitted.
A tell still unread 10 min after it was sent and 10 min after it was delivered (one never
delivered is rung first, not bounced, unless the recipient is blocked: then 10 min after the later of the send and the block, `blocked (ring not delivered)`), while its recipient is idle, blocked or done (the letter
says `idle` for done), or has been `working` for over 60 min without a turn boundary (likely hung), goes
back to its sender, if the sender is up and in the fleet tree (a pane outside it is never rung,
even back). A recipient that is working for less than that is mid-turn and cannot read: no bounce,
the tell is retransmitted as usual. The recipient's host writes, once, a `msg.sent` to the sender
with kind `UNREAD`, `re` = the tell, the tell's ref, and the text `[unread <age>: <recipient> is
<idle|blocked|working with no turn boundary for <age>> and has not read it] <TYPE> <ref>: <text>`.
Several such tells from one sender to one recipient go back as ONE letter, `re` = the oldest and
`closes` = the others, with one line per tell in the text. The tell stays queued; that one event
only marks every tell it names (state `escalated`, dropped with the tell), and its id is derived
from the tells' ids and `UNREAD`, so a retry of the same set is the same event, and a letter for tells already handed back is dropped. Status reports, informational tells (`ACK`, `INFO`, `FYI`) and the
fleet's own `DEADLETTER` and `UNREAD` never go back. A `DONE`, `MERGED`, `READY` or `REPORT`
sent while its sender still has unread tells is refused:
`tell` prints those tells to stderr and exits 1, nothing is written, so the agent reads and acts
first. `tell --force` sends it anyway, with `[forced past <n> unread tell(s): <TYPE> <ref> from
<sender>, ...]` appended to its text, which is how the override is logged. The gate counts the
tells `agent-fleet read` shows (expired and stale ones do not count) and is skipped (with a
note) when the hub is unreachable. `--force` goes before the text.

Relayed tells to the root coordinator are coalesced, so it wakes once per window rather than
once per tell. Its host holds each relayed calm tell — `ACK`, `INFO`, `FYI`, `REPORT`, `OPEN`,
`DONE`, `IDLE`, `HELD`, `UNMANAGED`, `MERGED`, `RETIRE`, `FIX`, `DIGEST` and `orphan-pr` —
whether still pending or already delivered and unread, and even a lone one to an idle
coordinator, rather than ringing it by itself. Once the oldest is `[tells] digest_sec` old (the
machine's fleet.toml; default 120 seconds) the host writes one `msg.sent` to `coordinator` with
kind `TELL-DIGEST`, ref `digest`, text `<n> relayed tells:` and one line each, `- <sender>
<TYPE> <ref>: <text> (event <id>)`, oldest first. An urgent kind — `BLOCKED`, `READY`,
`DEADLETTER` or anything not in the calm list — joins the same digest and flushes it at the next
delivery pass inside the window. A lone urgent tell to an idle coordinator goes direct. A
human's message, a forced tell (the `[forced past …]` text above), a standing lead's
`ASK` or `BUG` and the scheduler's `TICK` wake are never held, and a digest never nests.
The digest's `closes` lists every tell it represents; the fold moves those tells to `digested`,
only the digest is rung, and the coordinator's one `msg.read` of it acks every tell in the batch. Its id is derived from the whole
set like a hand-over's, so a retry or second writer is the same event.

A scheduler-run `agent-fleet coordinator tick` wakes the coordinator through an ordinary tell:
the host actor writes `msg.sent` to `coordinator` with kind `TICK` and ref `coordinator.tick`
when its machine-local snapshot differs from the previous run. The snapshot file is an execution
detail, not protocol state; the tell is the whole wake. The file is replaced only when that tell
is sent. While a tell carrying the `coordinator.tick` ref is still pending, or while nobody holds
the coordinator role, a changed run sends nothing and leaves the snapshot alone, so the unreported
diff cannot become the baseline silently. `TICK` is never folded into a coordinator digest: the
pending wake must stay visible under its own kind.

`agent-fleet sent` shows the sender each of its tells as `sent`, `unread <age since the last
delivery>`, `read`, `dead-lettered` or `dropped`; the board lists unread ones the same way. The
last three stay in the state for 24 h.

No unread tell is silently discarded. A tell still unread (delivered or not) 24 h after it was sent, or to an agent
down (`agent.down`) for 10 min (a listing flap that comes back up is not), is a **dead letter**:
the recipient's host (for an expired one, also the coordinator's host, so a tell to an agent whose
host is gone still arrives) writes one
`msg.sent` to `coordinator` with kind `DEADLETTER`, `re` = the tell, the tell's ref, and the text
`[expired|recipient gone, queued <age> ago from <sender> to <recipient>, sent <time>] <text>`. That
one event takes the tell off its recipient's queue (only a host's `DEADLETTER` does; one for a tell
already read or handed over is ignored), and its id is
derived from the tell's id, so a retry or a second writer is the same event and the hub keeps it
once. The coordinator redistributes it. A dead letter never expires itself and waits while no
agent holds the role; the board counts them.

Nothing is closed unrung either. Status reports (`MERGED`, `DONE`, `RETIRE`, `OPEN`, `FIX`) still
undelivered 6 h after they were sent are not rung (they waited out a reconnect); each pass, the
host that would hand them over writes them to the coordinator as **one** `DEADLETTER` digest, ref
`digest`, text `<n> status reports unread over 6 h:` and one line each (`- <age> ago <from> → <to>
<TYPE> <ref>: <text>`), oldest first. The digest's `closes` lists every report it hands over, and
that one event takes them all off their queues. Every hand-over's id is a ULID derived from the
whole set it closes (the earliest id's time, an FNV-1a hash of the sorted ids): the same set is the
same event, and a larger one is a new event. A long absence
costs the coordinator one message per pass, never one per report. A spooled tell replays with its own actor and `ts`, whichever call drains the
spool, so a tell spooled for days arrives expired and goes to the coordinator, never rung.

## Presence (herdr)

The host agent talks to herdr over its socket API (newline-delimited JSON, herdr protocol 22).
It checks the protocol at connect. On a mismatch, or when herdr is down or restarts, presence
retries with backoff instead of misreading events; replica sync and delivery keep running.
For a local Herdr App without the TUI, see the [optional adapter](../contrib/herdr-app/README.md).

- `agent.list` gives `agent.up` for every agent, or `agent.seen` for one this host process
  still holds in that pane and the hub's own state has up there with the same program (its
  session). Without the hub's word it is `agent.up`, so an agent the hub lost comes back. A host
  restart opens new sessions on purpose: the new process holds no pane yet. A host whose clock is behind the agent's last session numbers its `agent.up` just after that session, so the fold takes it. Agents the hub believes are up in this session but herdr
  no longer has are marked `agent.down`.
- `events.subscribe` to `pane.agent_detected` drives `agent.up`, always a birth; `pane.closed`, `pane.exited`
  and `workspace.closed` drive `agent.down`.
- The host keeps one state per pane — an agent running, left (the program exited, the shell is
  alive), at its shell after a herdr restart, or nothing. One ordered writer applies every herdr
  report whole before the next begins; every report carries a sequence, so an older inventory,
  adoption or watcher answer cannot move a newer state.
- One `pane.agent_status_changed` subscription per agent drives `agent.state`, on change only.
  Right after subscribing it reads the agent's current state, so a change made before the
  subscription existed is not missed. A dropped subscription is re-armed with backoff.
  Presence is push, not polling.
- A Devin pane's screen overrides herdr's status, which stays `working` (or turns `done`) after a
  rate-limit notice while the pane waits at its input box. Each pass of the host's 5 s loop reads
  every Devin pane: the notice (`▲` … `rate limit` … `reset in N minutes (at HH:MM UTC)`) as the
  last block above an idle box (past the working-directory line `● <path>` newer Devins draw
  there) is `blocked` until the reset, with one `agent.signal` `rate_limit` per episode whose
  `detail` names it. While that reset is ahead no devin spawn goes to that host (the limit is
  its login's): a multi-profile rule takes its next profile, a fallback walk moves on, and an
  explicit `--profile` is refused, as for an exhausted quota. Only Devin's signal does this. An idle box (`Ask Devin
  to build features` or empty, no spinner), the reset past, is `idle`, so its pending tells are typed in; a spinner or `Guide Devin
  while it works` is `working`. Text typed in the box, or a dialog, leaves herdr's status alone; a block
  this loop set ends at its recorded reset even then. A countdown with no clock time counts from
  the first sighting (the signal's time), never from each read. A doorbell typed into such a pane
  that shows in its transcript is delivered even when no `working` is seen.
- A Codex pane's screen overrides herdr's status the same way: herdr calls it `done` at its
  usage-limit notice (#335). The notice (`■` … `usage limit` … `try again at 9:26 PM`, or `try
  again at Dec 4th, 2026 1:15 AM` for another day, in local wall-clock time) as the last block
  above an empty box (`Ask Codex to do anything`) is `blocked` until that time, with one
  `agent.signal` `quota` per episode whose `detail` names the reset in UTC (a notice with no time
  lifts 30 min after it was first seen, and is read again). That reset stays the episode's until
  the agent works: the same clock time left on screen and read as the next day's is not a new
  limit; `esc to interrupt` above the box is `working`; anything else at an empty box is `idle`. A
  `blocked` agent with a quota (or rate-limit) cause is not read as a permission prompt, and a
  Codex quota signal acts without the stall grace, as agy's does: `ps` shows QUOTA and the
  profile's `on_quota` handoff runs as for any quota. The stuck check reads a `done` agent's
  screen too, worked or not (#381): that notice on it is the quota cause, with its reset, even
  before the signal lands; a `done` agent without it is not stuck. Each program's reader is one entry of the
  host's per-kind screen classifier.

If any of the host agent's loops stops (a panic, a poisoned lock), the process exits, so a
supervisor restarts it rather than leaving a host that looks healthy and no longer delivers.

Machine load and memory are read with every minute's `host.health` (`/proc` on Linux, `sysctl` and
`vm_stat` on macOS). Free disk is a statvfs read of the worktree volume, never a traversal. The
separate answer to what uses the disk is a cached breakdown refreshed at most every 30 minutes. It never walks home: `dust` (niced, `-x`)
measures only each herdr worktree, each served checkout's `.claude/worktrees`, and a fixed list of
build caches (`~/.cache`, `~/.npm`, bun's and cargo's caches, `~/.maestro`, Playwright, Xcode
DerivedData, CoreSimulator devices, the headless Chrome profiles), so no TCC folder or network
volume is ever opened and macOS never asks for access. A cache root is measured one direct
child deep. Under `~/.cache`, a direct child named exactly an agent's short name, or that name
plus `-` or `.` and a suffix, becomes its own breakdown entry with `agent` when successful spawn
proofs attribute the short name to exactly one agent on this host; those bytes leave the root's
unowned remainder exactly once. A name another agent also claims (another session's same short
name, an overlapping name, a live agent no spawn proves, a spawn in flight) is ambiguous and
stays unowned, and so does a name without a `-` (`go`, `uv`: a shared tool cache), a
well-known tool cache whatever an agent is called (`ms-playwright`, `go-build`, `node-gyp`,
`pre-commit`, `google-chrome*`, `cargo`, `pip`, `uv`, `agent-fleet`, ...) and the fleet's own
scratch base. `AGENT_FLEET_CACHE_ROOT`, when set, replaces `~/.cache` as the root read here,
by `doctor` and by `retire`. One breakdown spends at most 10 s,
measuring roots one at a time, never-measured first; a root it does not reach keeps its last
size, and one that cannot finish even with the whole 10 s is tried last. Swap is
the size `sysctl vm.swapusage` or `/proc/meminfo` reports, and `other` is the volume's used bytes
minus everything measured;
it is absent when `dust` is not installed or a scan fails, and never decides whether free space is
low.

## Spool and replica

- **Spool.** When the hub is unreachable, or answers with anything that is not a verdict on the
  event (401, 404, 429, 5xx…), an ordinary write is appended to `spool.jsonl` in the data
  directory. The next write from any `agent-fleet` process on that machine, and the host agent's sync
  loop, replay it in order before anything new. One process replays at a time; the spool is
  rewritten by write-then-rename, and replay is idempotent, so a crash mid-replay is harmless.
  Only a verdict (400, 403, 409, 413, 415, 422 with the hub's error body) or an unreadable line
  moves an event to `spool.rejected.jsonl`. While events wait, every later write says why.
  A refusal also goes to `spool.verdicts.jsonl` (id, status, reason), for the host's replica.
- **Exclusive writes never spool.** `agent-fleet task add` with the hub unreachable fails: two
  partitioned copies cannot both grant the same task. It also waits for the spool to drain, so
  it never overtakes a spooled release.
- **Replica.** The host agent pulls `GET /events?after=<cursor>` and then follows the SSE feed
  into its own SQLite copy. Each row of the host's own writes has a standing: `local` (spooled,
  folded), accepted (the hub echoed it) or refused (a verdict on its replay: no longer folded).
  A local row moves to accepted or refused; both are final. Its own writes go into the replica at once, unless they could not
  be written. Copies merge by event id, with no conflicts. If the hub answers `410` (its log was
  replaced), the host re-reads the whole log. Read commands (`ps`, `task ls/show`, `state`,
  `ui`) ask the hub and fall back to the replica only when the hub is unreachable, saying how
  old the replica's last event is.

## Metrics

The log is the record, so most numbers are read off it; the hub stamps each event's arrival
time, and the host agent reports its own vitals in `host.health.stats`. `agent-fleet stats --log`
shows them, `GET /stats` returns them as JSON.

`agent-fleet stats [--since 14d] [--by profile|kind] [--json]` is the scorecard: one row per
routing profile (or agent program, from `agent.up`), read off the log by `src/scorecard.rs`. Spawns
start at `spawn.requested`; `spawn.result` `ok: false` is a spawn failure and is left out of the
rest. An agent's own `OPEN`, `MERGED`/`DONE`, `FIX` and `BLOCKED` tells give time to PR, time to
done, review rounds and blocks. A failed `merge.result` answering a `merge.requested` for a PR the agent's own tells name (`#12`,
`PR 12`, `pull/12`; the requester when none does) is a gate red. Review rounds and blocks are proxies: the
agent's `FIX` and `BLOCKED` tells (a verdict the log keeps, `review.verdict`, says the PR's
verdict itself, not which round it was). A later spawn on the same repo and issue within 7 days of a finish is a fix-up. A
`handoff` by the agent, or a spawn that `replaces` it, is a handoff. IDLE and STALLED tells, UNREAD
hand-backs, `proc.hung` and `agent.stuck` with a cause other than `waiting`, `held` or `resource` are interventions, divided by the hours from
`agent.up` to `agent.down`; those records with cause `quota` are also counted apart as quota
stops. The quota proxy is the rise of the program's busiest `agent.quota`
window over the agent's life; concurrent agents share it. A figure with no data prints `?` and is `null` in `--json`. A spawn with no
`spawn.result` and no `agent.up` is `unconfirmed` and left out of every other figure.

- **Doorbells.** Sent, delivered, read unrung (read before their ring, so never delivered),
  pending, and lost (neither delivered nor read for over 10 minutes). Time to
  delivery splits into `wait` (sent until the ring that worked: the agent was busy) and
  `react` (that ring until the agent turned `working`), from `msg.delivered.rung`. A delivery
  that took more than one ring (`attempts`) counts as retried.
- **Presence.** Agents seen, ups and downs, state changes, flaps (a state that lasted under
  5 s), and changes into `unknown`.
- **Lag.** Hub arrival minus the writer's `ts`; spooled events are the long tail.
- **Hosts.** Reports received against those expected, the longest silence, restarts (a drop
  in `uptime_s`), and the last vitals: memory, CPU, rings and failed rings, herdr errors,
  events spooled or not written at all. Machine load, memory, disk free space and the cached
  breakdown are in `host.health` itself; `agent-fleet ps` prints a HOSTS section with them and
  their pressure reasons, the board and TUI mark a host over a default limit red, and
  `agent-fleet doctor` reports a live host currently over one.
- **Hub.** Uptime, memory, CPU, log size, followers, the time each recent `POST /events`
  spent in the hub (lock wait included), and posts by outcome (accepted, duplicate, 400, 409…).

`agent-fleet bench` runs a throwaway hub in-process and measures it with the same client the CLI
uses: post latency alone and under contention, throughput, how far a follower lags a writer,
and whether racing claims stay exclusive. It measures the hub and the client, not herdr or
the agents.

## Watching the machine

Every 5 minutes the host agent scans its machine. It writes facts, never verdicts:

- **Agents' cost.** For each agent, the pane's whole process tree: memory, CPU since the last
  scan, process count and working directory (`agent.usage`), from `/proc` on Linux and one `ps`
  call on macOS.
- **Worktrees.** Every git worktree of every repository an agent works in, plus `--repo`
  extras: branch, HEAD, commits no remote has, dirty files, files changed against the default
  branch, last commit (`worktree.state`, sent when it changes; `worktree.gone` when removed:
  its repo no longer lists it, or, when the repo does not answer, its directory surely holds no
  `.git` any more; a stat error proves nothing).
- **What repositories run.** A repository runs its own processes: dev servers, bundlers,
  databases, test suites. Processes whose working directory is in a worktree, outside every
  agent's tree, are grouped per worktree (`worktree.procs`). A process still running in a
  *deleted* directory beside the worktrees is an orphan: nothing that could stop it knows it is
  there. A deleted-directory group also drops any pid a live keep covers (the live parentage
  walk proves the cover), or may cover while the pid's own cwd is unreadable, so the record's
  kill line never contradicts the keep. An empty process table, or one with no working
  directories at all, is no evidence: the scan stops rather than clearing proofs, keeps,
  detached-job records or sessions from it. An ssh
  ControlMaster (argv retitled `ssh: <ControlPath> [mux]`, under init because
  ControlPersist backgrounds it; or an `ssh -M`) and what runs under it are never orphans:
  every later ssh/git call rides its socket. Nor is a crashpad handler (Chrome's or an Electron
  app's `chrome_crashpad_handler`), which detaches to init on purpose, while the browser it was
  started for lives: a main process (no `--type=`) of the same install (the `.app` bundle on
  macOS, else the handler's directory) that started at most 30 s before it. Its `--database=`
  is no tie: Chrome keeps the default one whatever `--user-data-dir` says. Once that browser is
  gone it is an ordinary orphan again, even while another browser of the same install runs. One table holds
  what detaches to init by design and through what it is owned.
  Git calls run with `GIT_OPTIONAL_LOCKS=0`, so a scan never takes an agent's index lock.

- **Resources.** Every 5 seconds, each lock given as `--lock <name>=<dir>`. A lock is a
  directory, held while it exists. The holder's pid is in its `owner` file, else in `pid`; it
  counts while either process is alive. Optional `cwd` and `scope` files say where and what.
  Waiters are files in `<dir>.waiting/`, named `<unix seconds>.<pid>`, with pid, scope and cwd on
  their first three lines. Changes go out as `resource.taken`, `resource.waiting` and
  `resource.released`; a host starting to watch a lock first releases it in full, so nothing it
  missed while down survives. The host only reads: the scripts keep doing the locking.

A capacity rule (`agent-fleet resource limit <name> <resources>… --max N --until HH:MM`) says
how many worktrees may hold any of a set of resources at once.

`agent-fleet doctor` (and the board) reads verdicts off that state:

| Finding | When |
|---|---|
| `stale` | an agent idle, done or blocked for 2 h |
| `hung` | working for 30 min at under 2% CPU, its worktree unchanged as long; or (subject `<host>:<pid>`) a process the watch tick reported in `proc.hung` |
| `heavy` | an agent's tree, or a worktree's processes, over 4 GB or 200% CPU |
| `duplicate` | two agents in one worktree, or two agents' worktrees changing the same files (lockfiles aside) |
| `forgotten` | a worktree herdr made (`herdr`; spawn makes its worktrees through herdr) that no agent works in, with unsaved work for an hour, or clean and 3 days untouched, or clean with processes still running 10 min after it last changed; running processes are named, dirty files that are only moved submodule pointers say so, and `agent-fleet kill` accepts them unless the worktree is a main checkout |
| `unpushed` | an agent's worktree holding commits no remote has for an hour |
| `orphan` | processes running in a deleted, retired or unheld worktree, with their pids; a `stray in a live worktree` is reported the same way but carries no kill hint (the fleet never proves it, the tree's agent can kill it itself). A keep or service claim is a different state of the same proof record, never a second record beside it; a covered descendant's scan record stands until the host's scan clears it |
| `kept` | a `proc.kept` still holding (an `until` keep to its deadline, an `until`-less one while its owner is up or only briefly down), with the pid, its `why`, the owner — and the writer when it was the owner's lead or the lead naming an owner for an unowned pid — and `until` when set; or a `proc.service` ownership, shown `service <unit>`; either carries no kill hint |
| `hog` | a process group no agent pane or held lock owned stayed at or over 50% CPU for three scans and at least 15 minutes, with its parent chain; while every member is a proved orphan and no member is named by a `proc.kept` record — one lapsed only by its owner being down never licences a stop — it carries the kill command, and once the host stopped one it stays visible for an hour |
| `breach` | more worktrees hold a rule's resources than its `max`, while the rule lasts |
| `undelivered` | tells to an up recipient pending 10 min (a `coordinator` tell counts for its holder); one per recipient, with the count, the oldest, and what the recipient is doing |
| `queued` | a process waiting 10 min for a resource, with who holds it |
| `refused` | `agent-fleet kill` refused a pid in the last hour, with the reason; a pid already gone (`no such process`) is no finding. Also a herdr write into another agent's pane `hook bash` refused in the last hour (`pane.refused`), with the command |
| `role` | an agent's declared lead is down, the lead's level is not above its own, or a second root coordinator is up |
| `quota` | a program's quota is exhausted, or a window ≥ 90% used resets in the future |
| `stalled` | an agent idle or blocked for 15 min after it last worked |
| `update` | a host's latest self-update that it answered `ok:false` (for 2 hours, and for as long as the host's `host.health` still names the commit the failure reports: nothing asks it again until `origin/main` moves; the hub keeps, past its usual day, the update a host answered last if that answer failed on its current commit; a host that has not sent `host.health` for a day is gone, not failing), or that a live host (`host.health` in the last 3 min) has not answered 75 min after it was asked (the wait for another update's lock, 35 min, plus a build, 30, plus git). A request already older than 15 min when the host process started was ignored by it, not left unanswered. A later success clears it. Subject `host:<host>`, with who asked and the error |
| `build` | hosts that sent `host.health` in the last 10 min report different commits (or one reports none); each such host, with the others' commits. When they all agree: each one whose `behind_since` is 15 min old or more (the fleet is on a commit binary-affecting `origin/main` commits have left; its self-update did not take), with how long |

`hung` and `stalled` are also pushed, not only read: the host writes one `msg.sent` per episode
— `HUNG` or `STALLED`, `ref` the agent's full id, `re` its `agent.up` session, the finding's own
detail for text — to the agent's declared lead, else to an up `root-coordinator` (from
`state.roles`), else nobody; it never messages an agent about itself. A hand-started agent has no
role and no lead, so its notices go to the root coordinator. The reducer folds each up agent's
notification ladder in `state.stalls` (`classified` from `agent.stuck`, `pushed` when `HUNG` or
`STALLED` folds, `escalated` when `ESCALATED` folds, with `delivered` set from the recipient host's
first `msg.delivered` matching the standing `msg.sent` id) keyed by full agent id and guarded by
session: a restart does not re-report (a re-up of the same pane and program keeps the ladder under
the new session), an unwritten push retries on the next pass, same-short-name agents on different
hosts never suppress each other, and a late push, escalation, classification, or delivery from an
older session or episode is refused. Working (except a deaf non-queuing pane's ring blip while its
unread tell stands), another state change, or `agent.stuck` clear resets the ladder to `none` with
a floor timestamp (so a late `agent.stuck` from before the reset cannot resurrect it); a new
incarnation or `agent.down` drops the row. Each finding's detail says who was told, or that nobody
was.

A deaf agent is `STALLED` too, whatever its state's age: not `working`, with a tell (not a status
report, an informational tell, a `DEADLETTER`/`UNREAD` or its own) rung at least twice and still
unread 15 min (`--stall-min`) after its send. Its episode starts at that send, so the `working`
blip a ring draws from a `done` pane (codex) neither restarts the stall nor reads as a parked
agent; a pane that queues input (claude) is rung mid-turn, so its episode starts no earlier than
its current state. The text names the tell (`ASK 4045 from lead unread for 20m`).

## Stuck causes

Every 5 seconds the host looks at each of its `idle` or `blocked` agents — and at a
`working` one `doctor` calls `hung` — and names ONE cause. The cause is authoritative only
when it comes from a structured signal: the agent's own `agent.signal` (the latest one
stored for the agent — `prompt`, `turn_end` and turning `working` clear it, so what remains
belongs to this episode, and one older than the last working stretch is a replay), or herdr's
`blocked` and the fleet's own holds. For Devin, which
emits no hooks, an exhausted `agent.quota` for `<host>:devin` plus the agent sitting idle
*is* the structured quota signal — but only when the agent's current stop began after the
account ran out and its task is still open: an agent already idle or finished is just idle.
For agy the host watches the per-agent `--log-file` it launches with; an `Individual quota
reached` line becomes the same structured `quota` signal a hook would write. The screen is still read, but only as a hint: it may
ride along in the message to the lead ("screen hints …"), and it never decides a cause or
drives an action. The result lands in `agent.stuck` (`cause`, `detail`, `until`), written
when the cause appears or changes, and once with no `cause` when the agent works again.
State `stuck` is keyed by agent; `ps`, the TUI and the board show the cause next to the
state, `doctor` puts it in the `hung`/`stalled` detail, and the push names it too — for
`permission`, `waiting` and `unknown` it also carries the screen's last lines.

| Cause | Signal |
|---|---|
| `quota` | `agent.signal` `quota` (for agy, host-read from its log), or for Devin an exhausted `agent.quota` for `<host>:devin`. Also codex's "Approaching rate limits" model-switch picker on a codex agent, idle, blocked or `done`, worked or not, in place of `waiting`, `unknown`, `permission` or a signalled `quota`: `detail` is `codex asks to switch models before its rate limit`. `until` is the spent window's `resets_at` (from `agent.quota`) or the reset the signal names when known. |
| `rate_limit` | `agent.signal` `rate_limit`. `until` is the wait named in `detail` (5 min when unparseable). |
| `question` | `agent.signal` `question` — the program is asking the principal; `detail` is its text. |
| `context_full` | `agent.signal` `context_full` (the statusline wrapper at ≥ 90% context) or `compacting` (not Devin's). |
| `error` | `agent.signal` `error`. |
| `account` | `agent.signal` `account` — billing, hold or auth; no retry cures it. |
| `permission` | `agent.signal` `permission`, or herdr reports `blocked`: a permission or trust prompt waits. Also a known blocking startup screen (codex's hook review, Claude's folder trust) on an agent of that program that never worked, in place of `waiting`, `unknown` or a plain `permission`: the one screen read that decides a cause; `detail` names who must act. A never-worked codex agent herdr reports `done` (its fresh screen) is read for it too. |
| `resource` | its worktree holds or queues for a resource: "waiting for sim behind the e2e run, ~21m". A legitimate wait, never `hung` or `stalled`. |
| `held` | its open task is deliberately held: an open `blocker.raised` (with `what`/`owner`/`unblocks_when`) or an unfinished `task.dep`. |
| `waiting` | idle after it worked, no signal (finished, or asked something). |
| `unknown` | none of the above — including a spawned agent that never reached `working`. |

Each cause earns at most one action per episode, logged as events (`msg.sent`,
`spawn.requested`), and never on an agent that is `working` unless `hung`, nor on one whose
task is finished. Actions that touch an agent — a `continue` doorbell, a handoff — only
run under `host --stuck-act`; without it the host still classifies and records `agent.stuck`,
and every would-be action becomes one tell to the lead naming what it would have done. And
nothing acts or tells before the state has lasted `--stall-min` — except an agy `quota` signal,
whose log line is the program's final answer for the turn and is acted on on the next 5-second
pass:

- `quota` with `until` KNOWN and more than 30 min away: hand the work to the profile's
  `on_quota` (a fleet.toml key), but only when that profile's quota account still has quota on
  this host. `until` within 30 min or unknown: tell the lead it is out of quota until `until` —
  an unknown reset is not a reason to move the work. A target whose kind is the agent's own
  is never a quota handoff —
  a `haiku` profile's kind is `claude`, it shares the Claude account's limits, so a Claude
  agent out of quota is never handed to it on the same host. codex's model-switch picker is
  acted on at once, without the grace, and handed off whatever reset is known, since it holds
  the agent past any reset; without a fallback the lead is told once. The host never answers the picker.
- Worn out by its context (#457): an `implementer` whose context was compacted automatically 3
  times this incarnation (`State.compactions`, cleared on its `agent.down`; counted from
  `agent.signal` `compacting`, and for Devin CLI only from `compacted`: its `PreCompact` fires for
  every background attempt, rate-limited retries included, so the reducer ignores Devin's
  `compacting`) goes to a fresh session of its own profile once its turn is over
  (`idle` or `done`, no work in flight cut), never while a `rate_limit` signal or stuck cause
  stands and has not reset (the agent's own, or its account's), unless its tasks are all finished, a PR it sent a
  `READY` for has its `merge.done`, or a retire is under way. It is the same worktree and branch, the new agent takes the next free `<name>-N`
  (`cl-7-2`, then `cl-7-3`; an issue-less `cl-a-2` gives `cl-a-2-2`, cut to herdr's 32), and
  `replaces` closes the old pane: one implementer, one PR, one context. Without `--stuck-act`, or
  when the host's own handoff fails, its lead gets one `HANDOFF?` tell (`ref` the agent's id)
  after each later compaction instead. A handoff to an agent's own profile takes the next free
  `<name>-N` from the CLI as well.
- `rate_limit`: one `RATE_LIMIT` tell to the lead naming `until` while it is ahead; `continue`
  once after `until`. A `blocked` agent with a `rate_limit` cause is rate limited, not at a
  permission prompt; for Devin both act at once, without the `--stall-min` grace.
- `question`: tell the lead, and list it on the board under "Waiting for the principal" —
  the principal's only channel is the board; nothing pushes.
- `resource`: no action — the wait is legitimate — until it beats 2× the holder's stated
  ETA (a "~21m" in its scope) or 60 min; then one tell to the lead.
- `held`: nothing at all — no push, no escalation; `doctor` shows `held`, not `stalled`.
- `permission`, `waiting`, `unknown`: the `HUNG`/`STALLED` push tells the lead, with the
  cause and the screen's last lines.
- `permission` from a known blocking startup screen: one `PERMISSION` tell to the lead on the
  first pass, without the `--stall-min` grace; the host never types into that screen.
- `context_full`, `error`, `account`, `unsent` (screen hint only) and the never-started
  agent: one tell to the lead. No keystrokes, no handoffs — those two were the dangerous
  guesses: an Escape could wipe a long pasted brief, and an automatic handoff on anything
  but quota spawned agents the fleet could not pay for.
- An agent stopped on its account (its `account` signal stands and it has not worked since)
  waits on a human login, not on work (#460): after that one `ACCOUNT` tell it gets no
  `STALLED`/`HUNG` push or escalation, no `IDLE` "retire?" ring, and a tell it leaves unread does
  not go back `UNREAD`. Its cause stays `account` even when herdr shows it `blocked` or its
  worktree holds a resource, and with every task it owns closed. Claude's `idle` signal a
  minute after the failed turn does not replace the `account` one.
- Such an agent is resumed once the login works again (#460): when an agent of the same program
  on the same host (one login) ends a turn (`agent.signal` `turn_end`, folded per
  `<host>:<program>` in `turns`) after the stop, the host sends it one `CONTINUE` `account`, or
  without `--stuck-act` one `RESUME` tell (`ref` the agent's id) to its lead. So the human's
  `/login` and one message in any pane resume the rest. A turn from before the stop never
  counts, a later outage needs a later turn, and only this host process's agents in the fleet
  tree are resumed. One resume per agent until it ends a turn of its own: a login broken for
  that agent alone fails each resume anew, and is not resumed in a loop.
- While an agent is stopped on its account, its unread tells are not typed again; they ring
  once it works.

When a stalled agent's tell got no reaction — the lead stayed idle/done for `--stall-min`
after the standing `HUNG`/`STALLED` push or `ESCALATED` notice was delivered (`msg.delivered`
matched by that notice's event id) — the host sends ONE `ESCALATED` `msg.sent` (`ref` the agent's
full id, `re` its `agent.up` session) to the lead's own lead, and so on up the `agent.role` chain
to an up root-coordinator, never past it and never twice to the same lead in one episode. Each hop
waits its own `--stall-min`, driven by the folded `state.stalls` ladder.

A `BLOCKED` or `QUESTION` an agent sends is tracked (`State.waiting`) until its lead sends that agent
any tell written after it, or the agent works again. Past `--waiting-min` (default 10) with the agent not working, the
host re-rings the lead once with `STILL-WAITING <agent>: <original text>` (`re` = the ask), and
`doctor` lists the agent as `unanswered` once that ring is out, until the lead answers. A `msg.read` ack is not an answer.

## Idle agents

A project's fleet.toml `[idle]` sets `stale_min` (default 20) and `auto_retire` (default false).
An agent not `working` for `stale_min` gets its lead one
`msg.sent` from the host: `IDLE <agent> <for>: <last report or task> — retire?`, or
`HELD <agent>: <reason>` when its open task is held. The ring repeats every `2 x stale_min` while
the agent stays idle, except that a `HELD` with unchanged text backs off (2x, 4x, 8x, ... the base
gap, capped at 8 h, or at `2 x stale_min` when that is longer); new text, the agent working or changing state, or an `IDLE` ring starts over.
`ref` is the agent's full id and the host's ring is what the reducer
remembers (one ring per agent: quiet, idle, or held with its repeat count; on the wire still
`idle_rung`, `lead_idled`, `held_streak`), so a restart
rings once. The ring, and the rule's `retire.requested`, name in `re` the idle stretch they were
decided in (when the agent was last seen `working`): the reducer drops one about an agent that is not
up, works, or has worked since, and a second rule ask while one is open. A ring is skipped while an earlier one of the
same kind and `ref` to the same lead is still queued or unread (a `HELD` with new text still
goes), so a lead that cannot read gets one copy, not one per gap. "Its lead" is the agent's
`role` lead. When that lead is down, gone or retired, the lead's own lead is used, and so on up
the chain; then the newest up root coordinator. Notices from the watch use the same lookup. A lead
is down or gone when it is not up and its latest incarnation ended: its `agent.down`, a failed
spawn, or a spawn nobody answered or that never booted for an hour. A lead with a spawn
requested or booting, or one the log knows nothing of, is still addressed. With `auto_retire`, an agent that reported
`MERGED` after it last worked (or every task it owns ended) and has idled 10 min gets a host
`retire.requested` (`rule: idle.auto_retire`), asked once per idle stretch: the same locked retire, which stops on
uncommitted work and rings the lead. A `DONE` alone does not finish it: agents send `DONE` for one step
of a job, so its lead is rung `IDLE` and retires it by hand (#352). A tell from any agent or person (a broadcast: only from its lead) after that `MERGED` or the tasks ending (new work; the reducer's
`told`) cancels it: the agent is not finished until it reports again (any tell counts, even a thanks; the
lead is still rung `IDLE` and can retire it by hand). A domain-lead or root-coordinator is never auto-retired, nor is an agent while any agent that reports to it is up (#201, #288; a lead's own old task ending does not finish it). A standing lead is rung `IDLE` once since it came up (`lead_idled`), without the `retire?`. An agent in a pane with no spawn record and no role (started by hand)
is **outside the fleet tree** — the tree is the root coordinator plus every agent whose lead
chain (its role's lead, else its spawn record's) reaches the root: its lead gets one `UNMANAGED`
ring and `doctor` lists it
as `unmanaged` (an agent such a pane spawns joins the tree under the coordinator, not under it).
The fleet never rings an outside-the-tree pane on its own — no broadcast audience names
it, and no IDLE/SLOW/STALLED push, lock or process notice, STILL-WAITING or UNREAD letter,
digest or unread retransmit reaches it; a stuck `continue` or handoff becomes a tell to the
escalation instead, and a `SLOW` notice for its task starts at its lead. Only a `tell` that names
it is delivered, and that once — its unread tells are never re-rung. It is never auto-retired —
`agent-fleet retire --worktree <path>` removes its tree by hand, under the same locks, refusals
and leftover stops a recorded retire runs — a main checkout, a live agent's tree and one a
spawn in flight claims still refuse, and so does any tree the fleet cannot prove it made (no
spawn record names it and the spawn's marker is not in its git admin dir); a pane the hub has
no agent for must be closed by hand first.
`agent-fleet retire <name>` for an up agent on this host whose spawn record aged out (or no
longer proves the tree it was made: `no worktree to retire`) asks the host as every retire by name
does; the host falls back to the worktree its first cwd is in, when that is a linked worktree whose
spawn marker names this agent, or one that the agent's latest ok spawn received by handoff and no
later spawn took on: the tree is read
under the same locks and refusals (the agent's own claim on it aside), then the agent's pane
closes and the tree retires; a refusal leaves the pane up and, for a request a host runs, sends
the lead the BLOCKED. A short name that names two up agents here wants the full id. A standing
lead is never retired this way, `--replace-lead` or not. With no such tree the answer stays
as it was (#390).
An agent whose claude footer reads `N shell(s) still running` is waiting on its own background job: the host
neither rings it `IDLE`/`HELD` nor retires it while the footer shows, for at most 8 h of idling (a shell that never
ends does not mute it forever); an unreadable screen changes nothing.
`[idle] exempt = ["name"]` lists agents the host never rings or retires, by agent name or by the
basename of the worktree they work in. The name is fleet-wide: every connected project's list applies to every
agent, spawned or hand-started, while `stale_min` and `auto_retire` stay the spawn repo's.

## Slow tasks

A project's fleet.toml `[slow]` sets `k` (positive and increasing; default `[1, 1.5, 2]`) and
`default_expect` in minutes (default 60). While a task is open and its owner is up, but is neither
a domain-lead nor the root coordinator, the owner's host measures its age from the current `task.assigned`. Strictly past
`k[0] x expect` it sends the owner one `SLOW` tell whose `ref` is the task id; past `k[1] x` the
owner's lead hears, and past `k[2] x` the up root coordinator. Each recipient is rung at most once
per assignment: only a `SLOW` tell logged since the current `task.assigned` counts, so a reassigned
task climbs the ladder again, and a host restart does not ring twice. The
text carries the age, the expected time and its source (`flag`, `profile p90` or `default`), the
owner's state and its last report. In this section "lead" means `escalate` (a dead lead is
passed up its chain) and "root" is the newest up root coordinator. `SLOW` is not a status-report
kind: the unread-report digest does not swallow it.

The rest of the section is fleet-wide. Each check runs only on the host of the up root
coordinator, so a check is sent once, and it takes the most sensitive `chain_min`, `ask_min`, `escalate_min` and
`digest_at` that any connected repository sets.

- **`CHAIN`** (`ref`: the blocker id). An open `blocker.raised` on an open task that other open
  tasks wait behind, directly or through each other (`task.dep.added`), older than `chain_min`
  (default 60). The root gets one tell per blocker:
  `<task> blocked <age>: <what> (owner <owner>); waiting behind it: <tasks>`. A blocker nobody
  waits behind is not a chain.
- **`DECISION`** (`ref`: the ask id). An `ask.raised` still open after `ask_min` (default 120).
  The root gets one tell with the question, who asked, and the open tasks it holds: its own task,
  and those with a blocker whose `owner` is the ask. An ask whose asker is gone and whose task is
  not open is skipped.
- **Escalation** (#567). A stall only a person can clear: a spawn that failed on, or an up agent
  stopped at, a dialog the fleet never answers (Claude Code's folder trust, codex's hook review,
  codex's model-switch picker); an agent whose program is logged out (`agent.stuck` `account`);
  an agent out of quota (`quota`) with no `on_quota` fallback starting or running (raised only
  while its reset is unknown or further than `escalate_min` away). The root's host keeps one card per
  `<cause>@<host>` (`claude-trust`, `codex-hooks`, `codex-picker`, `login:<program>`,
  `quota:<program>`). Once a card has held for `escalate_min` (default 15) the host writes one
  `ask.raised` with `cause` set and no task: the question names the cause and its cost now (the
  agents blocked, their summed hours, the PRs waiting), `recommendation` the one action that
  clears it. It shows in the board's Inbox, and the root gets `DECISION` at once, not after
  `ask_min`. A second PR the same cause blocks raises nothing; an ask answered or withdrawn
  since the card began is not raised again while the hub keeps that record (24 h). Only a host
  sets `cause` (400 otherwise). When nothing waits on the cause any more (the agent works or is
  gone, a later spawn in the same repository on that host starts, the host reports the folder
  trusted, a fallback runs, a failed spawn ages out) the host writes `ask.withdrawn`.
- **`DIGEST`** (`ref`: `digest:<local date>`). Once a day at or after `digest_at` (default
  `08:00`, the host's local time), the root gets the text `agent-fleet digest` prints:
  - per lead, the five open tasks with the highest age / expected;
  - the blocked chains;
  - the open asks — an ask whose task is completed, failed or canceled, or whose question or
    context names a PR a `merge.done` ended, is not an open ask but listed under *likely
    moot*, with the `agent-fleet ask withdraw` line that closes it.

`agent-fleet task add <task> --queued` records a task with no owner, as planned work that has not
started; the orphan sweep leaves it alone. `--after <task>` (repeatable) writes `task.dep.added`,
so a queued task waits on the task before it, and `CHAIN` can name the whole line.

## Chores

A project's fleet.toml `[chores]` sets the host's housekeeping. Each table is off unless present;
the host re-reads it each minute.

- `[chores.nudge]` (`kinds`, default `devin`; `unsent_hints`): only under `host --stuck-act`, and
  only for agents spawned for that project. An unsent prompt is seen on one pass, then gets an
  Enter each 55 s, twice. If it still stands: one Escape and the same text again, only when the
  text was read off the input box and no turn is busy behind it (an Escape would interrupt the
  turn); otherwise one `BLOCKED` tell to the lead per 10 min and nothing typed. A rate limit gets
  `continue` once its announced wait is over. "Send a message to continue" or "Something went
  wrong" gets `continue` per 5 min, never while the agent is `working` (its own output may quote them). A spinner whose screen, timers aside, has not changed for 15
  min gets two Escapes and a `continue`. Nothing is typed while a selection dialog is open.
- `[chores.queue]` (`file`, `profile`, `aliases`: a short prefix for a repository, `"dv-" = "owner/repo"` makes `dv-12` mean `owner/repo#12`; the agent and branch are then named `dv-12`; `on`: only the host of that `--host-name` drains the queue (another host logs it once); `spawn_host`: where it spawns; `as`: the agent the spawns are written as and so the new agent's lead, `agent:<host>/<session>/<name>`: the host has no identity of its own, so without it `spawn` refuses): `owner/repo#N [scope]` per line, other lines left alone.
  While the profile has fewer live or pending agents for this repository than its `cap` (one spawn per minute at most), the host runs
  `agent-fleet spawn <ref> --no-wait --profile <profile>` in the project checkout. A line whose issue is closed (`gh issue view`) is dropped unspawned; one whose state cannot be read is held 10 min like a failed spawn and gives its seat to the next line. The line stays while
  the request is in flight and leaves when that request is answered ok or its agent is live, so a request nobody answers
  (a host down 15 min) loses nothing. Each line's state is kept in `<file>.state` by target: `requested` (the id of its `spawn.requested`; only that request's result moves it) or `cooling` (until when); no record is queued. An issue whose request failed, expired unanswered, or whose agent is gone is not tried again for 10
  min and gives its seat to the next line. The file is re-read before it is rewritten.
- `[chores.sweep]` (`run` as an argument list, no shell; `every_min`, default 5; `on`: only that host runs it): run in the
  checkout, in the background, with a 15 min limit.
- `[sweep]` (the machine's fleet.toml only; #428): standing cargo target caches under `~/.cache`.
  While the host's free disk is under `target_cache_free_gb` (default 15), the disk sweep
  removes each direct child directory of the cache root whose name matches `target_cache_globs`
  (default `["*-target"]`, `*` any run of characters; a glob of only `*` or with `/` is
  refused), whose newest mtime anywhere inside is older than `target_cache_max_age` (default
  `"2d"`, `<n>d` or `<n>h`, at least 1h), and that nothing has open or runs from (the orphan sweep's
  check). Free disk is checked again before each removal, which stops once there is room. Symlinks, dot-names and anything else under the cache root stay; one whose age cannot be read stays. A process running a binary from, or mapping a library of, a cache counts as using it (Linux). A kept cache is told once, not every sweep. The removals and GB freed go
  in the INFO tell to the coordinator and in `report` of `sweep-last.json` (rewritten at every sweep). Low disk by this
  knob also starts a sweep, at most every 30 min. Under the same pressure the sweep also takes the
  cargo targets agents built in their Claude scratchpads (#484: reviewers keep a private one so
  their gates do not queue on a shared target's lock; one target per worktree, never one for
  two: a shared one runs one tree's test binary in another, #590): a directory four to six levels under
  Claude's per-uid scratch root (`/tmp/claude-<uid>`), so inside a scratchpad and never a
  scratchpad itself, holding cargo's `CACHEDIR.TAG` line and the `.rustc_info.json` only a
  target root has (never cargo's registry or git cache), untouched for 1 h and that nothing has
  open, free disk again checked before each; one whose age cannot be read stays and is told.
  The walk enters only real directories of this user that no one else may write in, the root
  included, so no other user can swap a part of a path between the walk and the removal. cargo
  tags a target only when it creates the directory: a `CARGO_TARGET_DIR` made beforehand has
  no tag and is never taken.
- `[sweep] dead_tree_after` (default `"6h"`, `<n>d` or `<n>h`, at least 1h; #438): a due sweep
  also retires a dead agent's own worktree — one a spawn record or the marker names, never a
  tree the fleet did not make — once every agent the record or marker names has been down that
  long (`agent.down`, or the last spawn activity of an agent never up — request,
  `spawn.started` or result; a newer spawn means it may come back, and an up agent's or an
  unnamed tree is never touched), its HEAD has no
  commit on no remote ref or is the tip of one of the repo's merged or closed PRs for its
  branch (an open PR keeps it), and every process rooted in it is the login shell of a pane
  no agent runs in, childless — any other process keeps it. Such a tree's pane is closed,
  its uncommitted changes stashed as a patch under `retired-patches` in the data dir (the
  `retire_patches` override applies), and the tree retired the way `retire --worktree`
  does it — hook and all; a spawn record of a gone agent still claiming the path is resolved
  failed first, so it stops refusing `retire --worktree`. Each removal and each kept tree —
  with why — is a line in the same INFO tell and `sweep-last.json`.
- An agent's own `git worktree add` trees are the fleet's too (#442): a pane process's cwd
  sights linked worktrees into the `agent-trees.json` record, and a linked worktree of a
  connected repo whose directory or branch names exactly one non-lead agent of this host
  (`<name>`, `<name>-…`, `<name>.…`; two claimants make it nobody's) claims it too — but
  attribution writes the marker only under proof the tree was made while that agent was up
  (its git admin dir's birth time, else the write-once `commondir`). A tree an agent merely
  `cd`'d into or one made before it came up keeps its record but no marker; an unprovable
  one is nobody's, and a lead is never marked — so `retire --worktree` and every later path
  refuse all of them as not the fleet's. Once an agent's retire answers, its attributed
  extra trees retire on the next scan under the same guards as its own tree (a live agent
  attributed to the same tree keeps it, another agent's marker or a spawn's own tree is
  never taken; an unmarked record is only believed under the scratch roots an agent's own
  `git worktree add` lands in, and only when the tree was made while the agent was up). A
  kept extra tree is never the only copy of its work: unpushed commits and uncommitted
  changes leave first as two fixed-name patches under `retired-patches`, and the kept line
  names them.
- Orphan trees (#424, #226): a due sweep removes a linked worktree of a connected repo that
  sits under the Claude scratch root, or, outside it, one with a **detached** HEAD and fleet
  evidence: it sits under a temp root (`/tmp`, `/var/tmp`, the temp dir, the cache root), or
  its directory name matches the machine's `[sweep] detached_tree_globs` (default none; `*`
  any run of characters; only `*`, or a `/`, is refused), e.g. `["merge-gate.*", "*-check.*"]`.
  A tree on a branch outside the scratch root, a detached checkout with no such evidence (a
  person's `git worktree add ../w origin/main`), a tree under herdr's worktree dir, a spawn's
  tree, and one attributed to or marked for a live agent are never candidates. A candidate goes
  only when its root, `.git`, HEAD, index and reflog are untouched for 6 h, nothing has it
  open, no rebase or bisect is stopped in it, `git status --porcelain` is empty (an untracked
  file keeps it), its submodules are pushed, and HEAD is on a remote ref or is the head of a
  merged or closed PR (`gh api repos/<slug>/commits/<sha>/pulls`, 20 s at most; a
  squash-merged PR's head is on no branch once the branch is deleted; a lookup that fails
  keeps the tree as `unpushed; PR lookup failed: <why>`). Right before the removal the proof
  is read again: HEAD unchanged, `status --porcelain --ignore-submodules=none
  --untracked-files=normal` empty, and every repository `--force` would delete with the tree:
  the git dirs under its own `modules/` (nested and deinited submodules too) and every `.git`
  at any depth below its root (an embedded `.git/` directory, or a gitfile and the git dir it
  names). Each holds no commit that is not on a remote (stash and reflogs included), each
  checked-out one has a clean status with untracked files shown; anything unreadable keeps it. Then `git worktree remove` removes
  it, with one `--force` only when it has submodules (git refuses any such tree otherwise;
  never two, which would also take a locked tree); a kept tree is a `kept` line with why. A sweep is due every
  `[sweep] every` (machine file, `<n>d` or `<n>h`, at least 1h, default 3h; a broken `[sweep]`
  keeps a day), under disk pressure at most every 30 min, and 6 h after a successful retire on
  this host (when the retired agent's trees can be idle) unless a sweep ran since, also at most
  every 30 min. A `sweep.requested` for this host or every host (`agent-fleet sweep`), unanswered
  and at most an hour old, runs one at once, past every timer and pressure trigger, once the
  running sweep is done; its stale target caches go however much room the disk has (their age
  and in-use proofs stand), while Docker prune and the repos' `[sweep] clean` keep their own
  free-space gates; its `sweep.result` is the report with one `free on <root>: <before> GB →
  <after> GB (+<gain>)` line per filesystem the fleet writes to. Every removal is proved either
  way; the interval's cost is the walks and one GitHub lookup per proved detached tree no remote
  branch holds. The coordinator's INFO tell says each `kept` line once per path and reason (the
  report in `sweep-last.json` and an ask's answer keep them all).
- Every filesystem the fleet writes to (#515): beside the host's own disk figure, each scan
  reads the free space of home, the cache root, the temp dir, `/tmp`, `/var/tmp`, the data
  dir, the connected checkouts and herdr's worktree dir, once per device. One under the
  default spawn floor (`min_disk_free_gb`'s default, as the host's own disk check) and at
  least twice that size is disk pressure (a smaller one, like a RAM `/tmp`, could never clear
  it): a sweep is due as above, and its report has a `short: <root>: <n> GB free` line per such
  filesystem. That pressure does not run the repos' `[sweep] clean`, which frees the
  checkouts' own disk.
- `[sweep] docker_prune = true` (the machine's fleet.toml; default off, #515): a due sweep
  prunes a local Docker daemon (the current context's endpoint and any `DOCKER_HOST` are
  `unix://`) whose data root (`docker info`'s `DockerRootDir`) sits on a filesystem short as
  above; on macOS that root is inside Docker's VM and never short:
  `docker container prune -f --filter until=24h` (stopped containers made over a day ago),
  then `docker image prune -af --filter until=24h` (images no container uses, made over a
  day ago — by their build time, so an old image pulled just now goes too, and a locally built
  one is gone for good: hence opt-in), 5 min each. What it reclaimed is a `removed` line when
  more than nothing. It never prunes volumes, networks or the build cache. No `docker`, its
  daemon down, a remote one or a disk with room says nothing; a failing prune is a `kept` line
  told once.
- `[sweep] clean` (a connected repo's `.agent-fleet/fleet.toml` as committed on its default
  branch, `origin/HEAD`; #430): the repo's own cleanup argv, e.g. `["./dev", "clean",
  "--yes"]`. On a disk-pressure sweep, at most once per 30-minute interval, the host runs it in
  the repo's main checkout on its own task (never inside the reaping job) — argv as committed,
  never a shell, 15-minute process-group limit, capped output. argv[0] must be a path inside
  the checkout that is tracked, unmodified, not ignored and identical to the default branch's
  (`git diff --quiet origin/HEAD`), as must the fleet.toml itself — a working-tree difference
  is `skipped`, never run — and each repo's exit status and
  the signed GB delta on its volume join the same INFO tell and `clean_report` of
  `sweep-last.json` as `clean owner/repo: …` lines. A failing or hanging command is reported,
  never retried inside a sweep. In the machine's fleet.toml the key parses but is never run.
- `[retire] transcripts` (the machine's fleet.toml; `script` shares the table): with `"delete"`
  a due disk sweep also takes dead claude transcript folders — every `projects` dir of the
  default config dir and each claude profile's, and the per-uid scratch root itself; the
  folders named an encoded path under the
  host's agent-tree roots or the scratch root whose decoded paths are all gone and whose
  name no live agent's tree claims. The count and bytes join the sweep notice. The folder a
  live agent's retire takes is under the same switch, read from the fleet.toml that routed the
  agent (a checkout's own file replaces the machine's wholesale, as for every key).


## Signals

`agent.stuck` and `agent.signal` write one record per stopped agent (`state.episodes`: `cause`,
`detail`, `until` on `quota` and `rate_limit` only, `program`, `since`, `session`), and no row
means running. A `working` state, an `agent.down`, or an `agent.up` in another pane or of another
program ends it; a host restart's re-up of the same program keeps it. A record or signal older
than the standing one is refused. The served `State` also
keeps `stuck` and `signals` in their old shapes for an older `ps`, `tui` or board. A newer
`ps` or `tui` on an older hub shows no stop cause; the log is the same for both. The host acts once per cause per (session, state start): a
failed act is retried once, then the lead is told.

`agent.signal` is the structured channel a program speaks through. `agent-fleet hook signal`
reads a harness's hook JSON on stdin and writes the event — identified from the herdr
environment exactly as `agent-fleet`'s own `me` does (`HERDR_ENV`, `HERDR_PANE_ID`,
`HERDR_SESSION`, `HERDR_SOCKET_PATH`, and `agent.get` for the pane's name and program).
Outside herdr, on unmapped events, on any error — argument errors included — it exits 0
silently. The event lands in the spool first and the client then flushes what the budget
allows: a hub that never answers still cannot lose the signal, and the whole pass is capped
at one second so the hooked program is never slowed. Claude Code is the complete map;
Devin CLI and Codex match where their hook payloads share the shape.

| Hook | Maps to `signal` |
|---|---|
| `StopFailure` `error: rate_limit` | `rate_limit` |
| `StopFailure` `error: overloaded`, `server_error`, anything else | `error` |
| `StopFailure` `error: billing_error`, `account_on_hold`, `authentication_failed`, `oauth_org_not_allowed` | `account` |
| `Notification` `permission_prompt` | `permission` |
| `Notification` `idle_prompt` | `idle` |
| `Notification` `agent_needs_input`, `elicitation_dialog`, `elicitation_url_dialog` | `question` (`detail` = `message`) |
| `Notification` `quota_auto_resume_stale`, `quota_auto_resume_disabled` | `quota` |
| `Notification` `quota_auto_resume_fired` | `resumed` |
| `PreCompact` `trigger: auto` | `compacting` |
| `PostCompaction` (Devin CLI), `PostCompact` (Claude Code), not `trigger: manual` | `compacted` |
| `Stop` | `turn_end` |
| `UserPromptSubmit` | `prompt` |
| statusline `context_window.used_percentage` ≥ 90 | `context_full`, once per session (deduped in `claude-context-full.json` next to `claude-rate-limits.json`, keyed by `session_id`) |

`StopFailure`'s `detail` is `error_details` plus the first line of `last_assistant_message`.
`prompt` and `turn_end` mark a new episode: they clear the stored signal instead of storing
one. `compacted` stores nothing and clears only a stored `compacting`. An unknown hook event writes nothing.

Install all of them in the project's `.claude/settings.json` (Devin CLI reads the same file).
Every command ends in `|| true`: a Stop or UserPromptSubmit hook exiting 2 blocks Claude
Code, and an older `agent-fleet` without `hook signal` exits 2 on the unknown subcommand —
the `|| true` keeps an old binary from blocking the program it hooks.

```json
{ "hooks": {
  "Stop":             [ { "hooks": [ { "type": "command", "command": "agent-fleet hook signal || true" } ] } ],
  "StopFailure":      [ { "hooks": [ { "type": "command", "command": "agent-fleet hook signal || true" } ] } ],
  "Notification":     [ { "hooks": [ { "type": "command", "command": "agent-fleet hook signal || true" } ] } ],
  "PreCompact":       [ { "hooks": [ { "type": "command", "command": "agent-fleet hook signal || true" } ] } ],
  "UserPromptSubmit": [ { "hooks": [ { "type": "command", "command": "agent-fleet hook signal || true" } ] } ] } }
```

`agent-fleet hook mail` is a `PostToolUse` hook (every tool) for Claude Code and Devin CLI: it
takes the doorbells in its own mailbox and prints them as
`hookSpecificOutput.additionalContext`, which both harnesses add to the agent's context. Only when
its pane (`HERDR_PANE_ID`) has mail does it ask herdr for the pane's agent (within 1 s), so a
pane's next agent never gets the last one's. Under Claude Code (`CLAUDECODE` set), which needs no
mailbox, it takes nothing: a `claude -p` a busy Devin runs would otherwise take the Devin's mail. With
none, outside herdr or on any error it prints nothing and exits 0.

```json
{ "hooks": { "PostToolUse": [ { "hooks": [ { "type": "command",
  "command": "agent-fleet hook mail || true" } ] } ] } }
```

`agent-fleet hook unread` is a second `PostToolUse` hook (every tool), for Claude Code only. A
queued tell reaches a busy `claude` only at its turn boundary, and a turn can last minutes: at
each tool call the hook reads the hub's `/state` once (1 s cap), and if the pane's agent (found as
`hook signal` finds it) is a `claude` with unread tells, it writes one `msg.read` per tell, as
`agent-fleet read` does, then prints them as `hookSpecificOutput.additionalContext`
(`hookEventName: PostToolUse`). The acks are queued in the spool before the tells are printed, so
a failed ack shows a tell twice, never zero times. With none, a hub that does not answer, outside
herdr, for a Claude Code subagent (its hook input has `agent_id`), for a pane whose agent is not
`claude` (Devin keeps `hook mail`: both would show a tell twice) or on any error it prints nothing
and exits 0, never 2: it never blocks a tool. A check that found nothing is not repeated for that
pane for 2 s (`unread.checked.<pane>` in the data dir). Outside Claude Code (`CLAUDECODE` unset:
a Devin that reads the same settings) it returns before it asks herdr or the hub, so a Devin's tool
call costs only the process start. The host still types its doorbell into the
busy `claude`, which reads it at the turn boundary: it points at tells already read, and
`agent-fleet read` finds nothing. A `claude -p` the agent itself starts in its own pane is
indistinguishable from it and would take the tells. Codex and Antigravity (`agy`) expose no
tool-call hook that adds context for the agent, so their tells keep arriving by the mailbox and
`agent-fleet read`.

```json
{ "hooks": { "PostToolUse": [ { "hooks": [ { "type": "command",
  "command": "agent-fleet hook unread || true" } ] } ] } }
```

`agent-fleet hook statusline` stays the status-line wrapper: it stores the `rate_limits`
it is fed for the host's `agent.quota` read, emits `context_full` as above when the process
sits in a herdr pane, and passes the input on to the command it wraps. For a pane in herdr it
also drops the session's live context size (the last request's input,
`context_window.current_usage`: `input_tokens` + `cache_creation_input_tokens` +
`cache_read_input_tokens`; `used_percentage` is not a share of `context_window_size`, and
`total_input_tokens` is the session's cumulative input, so neither is read, #458) into `claude-context/<agent>.json` in the instance's data
dir, keyed by the pane's agent id so a rotation under the same name replaces its own snapshot.

`agent-fleet coordinator` prints the machine's coordinator prompt with its connected repositories
and the paths of their project rules. With `claude` or `omp` it starts that program in the current
terminal. Both receive the same first message: take the root-coordinator role, list repositories,
then start the first tick. Claude reads the prompt from `coordinator-prompt.md` and takes the
machine's `[coordinator] model` when set. Oh My Pi receives the full text as one
`--append-system-prompt` argument, then the first message as a positional argument, with no
Claude settings. `--pane` is refused for `omp`. `coordinator rotate` requires the up role
holder's reported kind to be `claude`: it never replaces a different program with Claude.

Once a minute the host checks whether the up root coordinator on its own host, a `claude`, is due
to rotate. It is due when the machine's fleet.toml sets `[coordinator] rotate_at_tokens` (off
unless set) and its snapshot is fresh (written in the last 10 minutes) and at or over the
threshold, or (#458) when it was compacted automatically 3 times this incarnation (the #457 count,
`State.compactions`) and its turn is over (`idle` or `done`). A due coordinator gets one
`msg.sent` of kind `ROTATE` telling it to write the handover and run `agent-fleet coordinator
rotate`; the host writes the session-scoped `rotate.nudged` fact with it. `ROTATE` is never folded
into a coordinator digest: the tell rings even a busy coordinator at once, under its own id.

The fleet projection is `State.rotations`: `Fresh`, `Nudged`, `Rotating` or `Failed`, one value per
coordinator id. Every rotation event names its `agent.up` session. Starts and failures name their
attempt, and the fold's transition table refuses a move it does not list, an older or repeated
attempt, another session, or a fact of an agent that does not hold the root-coordinator role (unless the
attempt's accepted start already proves it was the coordinator's). Any newer attempt of the same
session folds, so a lost best-effort `rotate.started` or `rotate.failed` never blinds the
projection. When the local file has failed an attempt that the projection still holds as
`Rotating`, the host publishes that `rotate.failed` again and repeats its `BLOCKED` tell.
A coordinator that did not rotate, or whose rotation failed and left it in place,
is asked again after its next compaction or 6 h, whichever comes first. A rotation that failed
with the pane at its shell leaves no coordinator to ask: its standing leads are told now, and
the `BLOCKED` tell to `coordinator` carries the start command and waits for the role's next
holder. The fresh session a rotation starts counts anew. The projection is evidence for
`doctor` and the other machines; it is not the host's gate.

The machine's own authority is `coordinator-rotation.json` in its config dir, written whole and
renamed: `Idle`, `Nudged`, `Rotating` (with the rotating agent id, its finish process pid
pinned by start time, the handover text and the swap step), `Done` or `Failed`. Every local
writer — the host's nudge and
incarnation checks, `coordinator rotate`, and the detached finish process — applies one verb
through the same transition table under the file lock and a refusal writes nothing. The host moves
the file to `Nudged` before it publishes the nudge, so a crash can delay a nudge but cannot ring
its replacement session with it. While the recorded finish process lives, a second rotation is
refused; when its start time could not be pinned or the live pid's start cannot be read,
that ownership proof expires after the rotation's bounded waits instead of wedging forever. Once any reader proves that pid gone
without a proof the swap succeeded, it moves the attempt to `Failed` and puts the handover back;
the attempt's agent id, not whoever
holds the role when recovery runs, names the failure. The reader that makes this recovery owns
its report: no later reader can see the dead `Rotating` state it already consumed. If the fresh
coordinator is already up on the same host after the file reached `OldGone` or `Starting`, the
host instead records the new
incarnation as the rotation's success; an earlier re-up of the old session is not that proof.
`coordinator rotate` applies the same incarnation proof before it may recover a dead finish
process as a failure. Because `OldGone` is durable before the replacement may start, herdr
already seeing an agent in that pane is the same success even before the fresh session's
`agent.up` folds. `coordinator rotate` refuses, asking to run again, when it cannot read that pane
past `OldGone`, rather than recover the attempt as failed. When the pane
cannot be read and no new incarnation proves itself, the host waits at most 10 minutes from the
file's last step write before recovering the dead child anyway. The
finish process's other step writes are best effort while the irreversible swap runs, but the
replacement never starts before `OldGone` is durable in the file; its finish write replays any
other proved step chain the best-effort writes lost rather than skipping the table. If the finish process's own start fails after the host already recorded
the attempt `Done` from a new session in the pane, no failure is declared: the role's holder gets
a `BLOCKED` note to check the pane, never the standing leads. A failure before that
first `Start` write has no attempt to carry on `rotate.failed`; the finish child reports it as a
`BLOCKED` tell to `coordinator` instead of leaving it only in the rotation log. The swap steps are
`WaitingRest`, `ExitSent`, `Stalled`, `OldGone` and `Starting`, with no backward or skipped move.
The host's re-nudge gate is this file: no nudge while it is `Rotating`; a `Nudged` entry for the
current session holds for 6 h unless a later compaction arrives; a `Failed` entry for that
session holds the retry for the same 6 h unless a later compaction arrives.

`agent-fleet coordinator rotate` retires the rotating session: it writes a `msg.read` for each
`ROTATE` tell to that agent that is still unread, and adds the session (from its snapshot) to
`claude-rotate-nudged.json` in the data dir, whose sessions never count against the threshold
again unless the machine's rotation file is `Failed` for that session and the session is still
the coordinator. A nudge belongs to the session that rotates: it is never retransmitted
into the fresh session under the same name, and the old session's snapshot, which stays until the
fresh session's first statusline, never nudges the fresh one. Other unread tells carry over.

## Killing processes

`agent-fleet kill <pid>…` is how an agent stops a process. It reads the process table (`ps`) and
refuses, killing nothing, when any pid is:

- a terminal multiplexer (`herdr`), a pane's shell, an agent (`claude`, `devin`, `codex`, `agy`, or what
  a pane's shell runs), an `agent-fleet` daemon, or an ancestor of any of them. An `agent-fleet
  host` run from a cargo build (`…/target/debug/` or `…/target/release/`), or inside an agent's
  process tree, is no daemon but a stray (an agent's throwaway test host, e.g. under a `timeout`
  that outlived the agent's shell): this machine's host is the installed binary, started outside
  every agent. `kill` accepts a stray and says so in its `killed` line (#302). An `agent-fleet` whose argv `kill` cannot read stays
  protected;
- the caller's own ancestor (its shell, its script's parent, its agent);
- an ssh ControlMaster (`ssh: <ControlPath> [mux]`, or an `ssh` started with `-M` or a
  ControlMaster option other than `no`) or what runs under one (its ProxyCommand): they serve
  every session on its socket. An argv `kill` cannot read refuses too;
- inside another agent's process tree, unless a `proc.hung` report names it and `kill`'s own
  look at the process agrees (below).

It kills the caller's own processes (its agent's tree) and orphans `doctor` proved: processes in
a deleted, retired or unheld worktree or a `forgotten` linked worktree (never a repository's
main checkout), still in that directory where the proof is cwd-backed; a cwd that cannot
be re-read disproves nothing and refuses. The worktree group's pid list is legacy
cwd-backed proof bounded by its `read_at`, the scan's conservative process-table read time —
a process started after it may be a reuse, not the process the scan grouped; where the same `<host>:<pid>` has an explicit proof record,
that record's state wins: report-only, a keep that still holds, service or unproved refuses,
and an orphan proof must also match the live process start. A live keep covering the pid in the process
table `kill` just read refuses either proof, even in the scan-latency window before the host
clears it; while a cwd-declared keep stands, an unreadable process table or target cwd refuses
too, because the missing cwd cannot disprove the cover. The identity the checks read is bound
by pid and exact start time: a process that is gone, a zombie or whose pid was reused takes
neither TERM nor the later KILL. It kills an orphan (parent pid 1,
`systemd` or `launchd`) whose working directory is inside the caller's worktree, and every
descendant of that orphan with it, unless the orphan's path is also inside a worktree
recorded for another agent. The caller's worktree is the one from its most recent `spawn.result`
answered ok on this host, never one it requested for itself and never its pane's live cwd. An
agent no one else spawned (started by hand in a pane) has instead the worktree holding the first
`agent.usage` cwd its own host reported for it, fixed until `agent.down`. A repository's main
checkout (a worktree whose path is its repo) is never the caller's worktree from either source,
except when the assigning spawn was `--in-place` or inherited that home through a handoff
chain: that spawn's recorded checkout is the agent's home. Otherwise its processes may be the
human's. With no such record, a record that is a main checkout without `--in-place`, or a spawn
that failed or is unanswered, the orphan is refused. A domain-lead or the root-coordinator may
kill an orphan whose working directory is known and in no worktree recorded for another agent,
the same standing `keep` uses for a process no worktree owns. As in `keep`, another agent's
recorded path counts even when no fleet-known worktree holds it yet. A main checkout counts as
recorded for another agent only by that agent's `--in-place` home: an agent first seen there by
hand, or spawned there without `--in-place`, records nothing for itself in it. On any host it also
kills a process outside every agent's tree whose working directory
is in a linked worktree there that the caller holds, whatever its ancestry (a job the agent started
over ssh has `sshd` for an ancestor): a tree whose latest ok spawn record on that host, or else its
spawn marker, names the caller; or, with neither, a tree under herdr's worktree directory named
for the caller's short name (`<name>`, `<name>-…`, `<name>.…`) and for no other live agent on
any host; or, with neither, a tree whose directory name `retire` attributes to the caller, or to
an agent it leads (full or compact name, below), so a gate an agent ran here over ssh from another
host is its and its lead's to stop. It also kills a process marked for the caller by a
fleet-issued mark — `AGENT_FLEET_JOB` in its environment or an ancestor's, or a
`proc.detached` group the caller recorded, or the pane's `HERDR_SESSION`/`HERDR_PANE_ID`
where the reparented root's working directory sits in a tree the caller ran — wherever
it runs: a detached job or a reparented leftover may run in no recorded worktree at all. A
named pid whose own environment carries the caller's `AGENT_FLEET_JOB` is the caller's even
after it left the recorded group (a server that set its own process group and was reparented).
One whose environment is unreadable (Linux `PR_SET_DUMPABLE=0`) is the caller's by its session:
its `/proc/<pid>/stat` session is one a `run --detach` job of the caller started
(`State.job_sessions`; each job has its own, so the session is the job's subtree and never a
pane's or a person's terminal), it started no earlier than that job, the session is no login shell's,
and no live process holds the session's pid as a newer leader (#470).
A pane mark alone never signals a daemon or an app the pane's tenant merely started
elsewhere (#224, #143, #449). A worktree recorded for another agent at the same depth or deeper still wins (paths
compared resolved), and a person's session is never held ground: a process that is, or runs
under, a login shell (argv[0] `-bash`, `-zsh`: what sshd or a terminal starts for someone
logging in) or a `tmux`/`screen` server stays refused. Without the login-shell list, no tree is
held. The rule trusts the caller's declared identity (`--as`), as the orphan rule does. The kill's line says so
(`killed N (cargo): TERM; cwd in your worktree <tree>`). It also kills the pids of a `proc.hung` report on the caller's
host, also inside another agent's tree, when the live process started before the report's
`since` (a later one with that pid is not the one that hung) and the report was `checked` in
the last 6 minutes (one nobody re-checks proves nothing), and only when `kill`'s own look at the
live process agrees. A report is a claim: any process that can read the host's token file can
post one. So, for each named pid a report covers, `kill` reads the process table twice 5 s
apart, then runs the watch tick's `lsof` reads once, and refuses unless, by the watch's own
rules:

- the pid is still there and started before the report's `since`;
- it is a process the watch classifies at all: not an agent's direct child (its tool shell or
  an MCP server) and not an MCP server started through a shell;
- nothing in its tree used over 1% CPU in the 5 s, is a device tool, started a child, waits in
  a watched lock's queue (as the log has it), or has a listening TCP socket; an `xcodebuild`
  test whose own simulator device shows test progress in the sample is working by the watch's
  rule too;
- nothing in its tree started, and its output file did not change, in the last 4 minutes (the
  watch reports a hang only after 2 idle 2-minute ticks);
- nothing in its command (the shell its agent runs it in, so all of a pipeline) holds an
  established TCP connection;
- `lsof` answered.

Five seconds makes the 1% line 50 ms of CPU, several clock ticks on Linux and macOS, and is
short enough to wait for; the 4-minute look-back covers output and child processes that come and
go between samples. The refusal names the reason (`the hung report is not confirmed: pid N
(java) used 200 ms of CPU in 5000 ms`). The same check applies to every hung report, inside
another agent's tree or not. TERM, then KILL after `--grace` seconds. Each refusal is logged as
`kill.refused`.

`agent-fleet hook bash` is a PreToolUse hook for Claude Code (tool `Bash`) and Devin CLI (tool
`exec`, which also reads hooks from `.claude/settings.json`) that refuses (exit 2) a shell command
running a raw `kill`, `pkill` or `killall`, also behind `sudo`, `xargs`, `timeout`, `sh -c`,
`eval`, `find -exec` or `ssh <host>`. `kill -0` and `kill -l` pass. It also refuses a herdr
write (`herdr pane send-text|send-keys|run`, `herdr agent prompt|send-keys`) whose target pane
another agent holds, as herdr answers `agent.get` (every write in the line, all lookups within a
second; `--session <name>` asks that session's socket: `<root>/herdr.sock` for `default`,
`<root>/sessions/<name>/herdr.sock` otherwise; a caller without `HERDR_SESSION` is in
`default`), and points at `agent-fleet tell`. Each such refusal is logged, best effort, as
`pane.refused` as the caller (nothing is logged from herdr's default session, where the caller
has no agent id). The caller's own pane (any target herdr resolves to it, or `--current`)
passes, and so does a `send-keys` of named keys only (`enter`, `return`, `esc`, `escape`, `tab`,
`backspace`, `up`, `down`, `left`, `right`), which repairs an agent's input and types no text, a
pane no agent holds, a write to another machine (`--machine`, `--remote`,
`ssh <host> herdr …`) and any write the hook cannot check (no `HERDR_SOCKET_PATH`, no answer, a
target in a shell variable). A spawn's first prompt comes from the host, not from Bash. It
guards against a slip, not against an agent set on evading it.

```json
{ "hooks": { "PreToolUse": [ { "matcher": "Bash|exec",
  "hooks": [ { "type": "command",
    "command": "command -v agent-fleet >/dev/null 2>&1 || exit 0; agent-fleet hook bash" } ] } ] } }
```

The guard passes everything when the binary is absent, and an exit 2 refusal still
blocks the tool call when it is there.

## Every agent runs in herdr

Agents are pane processes: the fleet knows an agent only because herdr hosts it. Two guards
enforce it. `agent-fleet hook bash` (the Claude Code / Devin CLI `PreToolUse` hook) refuses a
shell command that starts `claude`, `devin`, `codex` or `agy` for a session — behind `sudo`, `nohup`,
`xargs`, `timeout`, `sh -c`, `eval`, `env` or `&` — and points at `agent-fleet spawn` and `herdr
agent start`; the read-only and admin forms (`--version`, `--help`, `auth status`, `doctor`,
`models`, `mcp list`/`mcp get`, `update --check`) pass, and so do one-shot runs that answer and
exit (`claude -p`, `codex exec`, `agy -p`) when the caller is itself in herdr (`HERDR_ENV=1`): they run in
the caller's pane tree, so the host counts them as managed. And the host's process scan reports every
agent-program process it finds outside all of herdr's pane trees as `agent.unmanaged` (a process
is managed when any ancestor is `herdr`, the host's own process tree is excluded, and so is
a program's own infrastructure — an `app-server` or `daemon` in the subcommand slot (the
first argument; a `daemon` inside a `-p` prompt is no daemon), as in `codex app-server
daemon` or `claude daemon`, and everything under such a process; the
process's directory is known on Linux only), re-sent without `program` once the process is gone;
`agent-fleet doctor` shows them as `unmanaged` findings.

`doctor` also reads the local disk for `tmp` findings: each agent scratch dir on this machine (see
spawn below), in a session this host's agents or spawns use, that holds files gets one finding, subject `agent:<this host>/<session>/<name>`, with
the directory's size in MB, and `no agent up` when that agent is not up; an empty one gets none.
A worktree on this host whose `target/` holds over 5 GB (apparent bytes) gets a `target` finding,
subject `<host>:<path>`, with `cargo clean -p <crate>` (the `[package]` name of its `Cargo.toml`)
as the hint: it drops the crate's own build products, the part that grows, and keeps its deps.

`doctor` reads `~/.cache` for `cache` findings: each direct directory whose name successful spawn
proofs attribute to exactly one agent on this machine (exactly the short name, or that name plus
`-` or `.` and a suffix), whose agent is down, is reported with its recursive file-byte size. A
live agent's cache is its own business, and an ambiguous name (as in the disk breakdown) is
attributed to nobody. An agent with a spawn under its id still in flight is not down: the respawn reuses
its caches. `doctor --apply` removes a down agent's attributed cache directory only when the
process probe proves no live process has its cwd or an open file under it, twice: once in place,
then again after the directory is moved aside under a dot-name, so nothing that opens it between
the two looks is lost; a busy or unproven one is moved back, left and reported.
A cache directory that is a linked git worktree (its `.git` is a file) is no cache finding and is
never deleted bare: the bare delete would leave it registered in its repository.

`retire` also takes the agent's own extra linked worktrees: each linked worktree of any clone of
the repository the host knows (the connected checkout, and every main checkout its worktree
reports name with the same `origin`), other than the agent's tree, that no spawn records or marks as
another agent's tree and whose directory name belongs to the agent. A directory name belongs to an
agent when the agent's name claims it (the name, the name plus `-` or `.` and a suffix, or one that
ends in `-<name>`: `<name>-check`, `<cache>/<name>-gates`, `<repo>-check-<name>`) or its compact
name does (dashes removed, `dv-1050` → `dv1050`, as a whole `-`-separated token at the start or
end: `/tmp/dv1050-check-<sha8>`; a compact name under 4 characters claims nothing), and no other
agent the log knows (up or down, on any host, full or compact) claims it too. Uncommitted changes in any of them
stop the retire before anything is removed and are shown with the tree's, in one refusal; `--decide`
covers them too (a stash writes one patch per tree and the retire line names it). One a process has its cwd or a file in, or with commits
on no remote (unless its HEAD is the head of one of your merged PRs), or a repository inside it
with uncommitted or unpushed work, stays: a submodule, nested or deinited (its git dir under the
tree's `modules/`), or any embedded `.git`, each needing a clean status and no commit off a
remote, reflogs and stash included. Each taken one goes by `git worktree remove --force` and
`git worktree prune`, run in its own clone. The retire line names what was taken, with the bytes
freed, and each one left with the reason (a tree in use names its pids; nothing is killed).

With `[retire] transcripts = "delete"` in the fleet.toml that routed the agent (default
`"keep"`), a claude agent's retire also takes its Claude Code transcript leftovers: the folder
under `projects` of the profile's config dir — `CLAUDE_CONFIG_DIR` as the spawn resolved it, the
default `~/.claude` when the profile unsets or never sets it — whose name is the retired
worktree path encoded the way claude writes it (every character that is not an ASCII letter or
digit a `-`), plus the same-named
dir under the per-uid scratch root. A folder goes by its exact name only, never a prefix, and
only when every path its name encodes is gone — one that also names a live checkout stays, as
does anything while `transcripts` keeps its default, and as does any name a decode cannot
prove (non-ASCII, or at claude's truncation length where a hash joins). What went adds
`transcripts freed <bytes>` to the retire line.

A retire that succeeds then writes one `trees.requested` for each other host up (a `host.health` in
the last 3 minutes): an agent runs gates on another host over ssh. That host takes the agent's
trees in its clones of the repository by the same rules, deciding no dirt (a dirty tree stays),
and answers `trees.result` with its line; a clone git cannot list is named as not looked at and
makes the answer `ok: false`. Two host agents on one machine serve a request once (a machine-wide
lock, and an answered request is left alone). `agent-fleet retire` run on the agent's host waits up to
30 s for the answers and prints each as `on <host>: …`. A host learns a second clone from an
agent-named linked worktree of it under `/tmp`, the temp dir or the cache root.
`doctor` lists such a worktree on its host (not a spawn's own tree), as `forgotten` with its size,
when its agent is down.

`doctor` also reads GitHub, not the log, for `orphan-pr` findings: for each repository in
`[orphan_pr] repos` of fleet.toml (absent: the machine's connected `[repos]`; `[]`: off), an open PR whose head branch is no live agent's worktree branch (an up agent's, or the last
tree a fleet-spawned agent landed in while it is down under an hour, respawning or booting) and that has had no
update for `days` (default 3) is named with its age, the issues it closes and their state. `doctor --apply` closes it, with a comment and the branch kept, only when every issue it closes is closed or closed by a newer
merged PR in the same repo; anything else is reported. A draft, or a PR touching a `guarded` path, is never
closed; `--apply` tells the root coordinator of each orphan it does not close, again on a later run once the earlier
tell is delivered; a tell still pending is not repeated. The default `guarded` is
`AGENTS.md`, `CLAUDE.md`, `README.md`, `docs/`, `schema/`; setting it replaces that list. A PR whose
file list hits `gh`'s cap of 100 counts as guarded. Nothing is closed while a live agent's
branch is unknown; a repo or row `gh` cannot read is an `orphan-pr` error line, and so is a
fleet.toml `doctor` cannot read (no fleet.toml, or no checkout, means the check is off). With `[orphan_pr] apply = true` (default off) the host's watch loop runs the same step every 30 minutes
from the fleet.toml of each spawn checkout the host knows (`[repos]` and `--repo`) (never its working directory: a service starts it in `/`), on its own task with a 5-minute limit: it closes the superseded PRs and tells the root
coordinator of each other orphan, again 7 days after the last tell and never while one is still pending (the log is the dedupe); with no root coordinator it tells nobody, and the closes still run.
When the TUI removes a worktree whose branch still has an open PR, its outcome line says so and
the root coordinator is told: the PR is a coordinator item from then on.

The same scan proves orphans and reports them as `proc.orphaned` (`why` says which proof
held; no `why` clears it). A process reparented to init that is a device or test tool —
`xcodebuild`, `maestro` (named `maestro`, or `java` whose args carry `maestro.cli.AppKt` or
`/.maestro/lib/`), `simctl`, `idb`, `xctest`, a `WebDriverAgentRunner`, or `log stream` —
whose process-group leader is dead (the group id names no live process) is an orphan once it
is two minutes old — the floor only spares a script mid-`exec`; its descendants are orphans
with it, except the fleet's own processes and everything under one. When the leader is alive
the older proof remains: two hours and a UDID that is neither connected (`devicectl list
devices`) nor booted (`simctl list devices booted`); a tool that names no device, or a list
the toolchain cannot produce, proves nothing that way. And a
lock's recorded holder still alive under init while its `owner` file names a dead process is
an orphan whatever program it runs — the tool list does not apply — and so is every member of
the lock's recorded `pgid` group whose ancestry reaches init or a proved pid: an owner that
exits normally releases the lock first, so a member of its group under a still-held lock is
an orphan by definition, with no age or device check. And a process reparented to init or a
service manager (`systemd`, `launchd`), or whose process-group leader is dead, rooted in a
worktree that is dead to the fleet — a linked worktree the fleet provably made (a spawn's
record names it, or the spawn's marker sits in the tree's git admin dir) whose recorded
agents are all down and that nothing claims — not assigned, not a spawn in flight (its
request or the marker's agent name), not a landing agent's — or a recorded worktree like it
gone from disk while its repo still answers `worktree list` — is an orphan once it
used no CPU between the scan's two samples or it is two minutes old. The same reparented,
idle-or-old proof inside a linked worktree under herdr's worktree directory, whether or not
its repo is served, is an orphan too when no live agent is assigned the tree and no spawn in
flight claims it (`stray in an unheld worktree`), but only once it is ten minutes old, idle
or not (a job someone made by hand may still run there and wait on the network; an unknown
start time proves nothing); the fleet need not
have made that tree, because the reparented process itself is the leak proof. A repository's
main checkout, a live agent's own worktree, a linked worktree outside herdr's directory (the
operator's own, or one a tool makes inside a checkout), a tree a spawn in flight claims, a
tree a live agent on this host made for itself (its directory named `<name>`, `<name>-…` or
`<name>.…`, such as `dv-12-check`; a name two live agents both match is nobody's, and a tree
a spawn made keeps the owner its record or marker names), a tree the fleet did not make whose
directory name gives it to one agent (full or compact name, as `retire` attributes trees)
that is up on any host or whose direct lead is up and is not the root coordinator, such as
`book-<lead>` a worker made over ssh, and the fleet's own processes
prove nothing this way, nor does a process still rooted in another live worktree. A process a
service manager runs — a member of a systemd `*.service` cgroup (a `*.scope` such as a login
session or a pane is not one, and the unit the scan itself runs in exempts nothing: a
ready-script leftover reparented into the host's own service stays provable), or a job
`launchctl list` names on its own pid (not `application.*` — every GUI app — and not the
fleet's `agent-fleet.*` jobs) — is spared every proof and reported as `proc.service` with the
process's start, so a reused pid is not covered; `proc`/`ps`/`doctor` show it kept as
`service <unit>`. The device
list is only read when a reparented tool exists to check. Doctor shows them as `orphan` findings and `agent-fleet kill` accepts them. The same proof inside
a live agent's assigned worktree is reported too (`stray in a live worktree`) but the fleet
never proves it killable — the tree's own agent can still `kill` the stray itself.
And a process attributed to a live agent — it or an ancestor carrying the agent's mark
(`AGENT_FLEET_JOB` in its environment, or the `HERDR_SESSION` and `HERDR_PANE_ID` of the
agent's pane record; `AGENT_FLEET_AGENT` is the human's CLI identity and attributes
nobody; an environment the scan cannot read is unknown, never proof of
non-ownership), or it or an ancestor rooted in the agent's own worktree (its spawn's record
or marker, or the scratch tree its directory name proves), or a member of a `proc.detached`
group that names it — is proved its work, wherever it runs: never an orphan, never a kill
suggestion — the host drops it from the `worktree.procs` it publishes for any tree no
live agent holds (an orphaned or a forgotten one alike), so every reader of the record
(doctor's findings and `killable`, the hub, the tui, `kill`'s own proof) agrees — and
the watch counts it toward the owner's hogs. A `run --detach` job's whole
group attributes through its `proc.detached` record even with no mark read — the record
is honored only while the leader's environment still reads `AGENT_FLEET_JOB` of that
agent. A process in a
repository's main checkout attributes to nobody: it is kept as unattributed, never an orphan.
Sparing is broad but signalling is narrow (#449): a retire, a kill, or an "agent gone"
proof fires only on fleet-issued evidence — the job mark on a recorded group member or
a still-parented process, an env-verified `proc.detached` record, or a job or pane marker
whose reparented root's cwd lies in a tree the agent ran — and never on a process under a
login shell or a `tmux`/`screen` server. Everything else attribution names is spared
only. The marks make `kill` work the same way: a process
marked for the caller — its own detached job, or a leftover of a tree it runs from — is
killable by it wherever the mark places no recorded worktree (#224, #143).
A process a `proc.kept` covers — the pid's start time still the one it declared — carries
no scan proof at all. Proof, report-only visibility, keep and service ownership are states of
one record keyed `<host>:<pid>`; `started` is the attempt id. A scan proof without it folds
nothing, a live claim wins over a scan proof of the same attempt, a proof of a newer attempt
is a new process rather than a write against the old one, and an older attempt's late event
is refused. A scan clear ends only a scan-proof state, a keep's end only the keep state, and
a service clear only the service state. A descendant of the kept process, inside its declared
`cwd` tree and started at or after it, is covered the same — only the scan, walking real
parentage, clears its record; where only the records are read — `doctor`'s findings,
`proc`'s verdict — a keep answers for the pid it names alone, so a reparented stray that
shares the tree but not the parentage keeps proving. Nor does a process with a live
`agent-fleet` process at or under it, or anything under such a process: a shell backgrounded
around `agent-fleet merge … | tail` waits on it; once that child exits, the other proofs apply
again (#377). `agent-fleet keep <pid> --why
<reason> [--until <time>]` writes one, only for the agent whose assigned worktree the
process runs in, or its lead (for a process no worktree owns: the caller itself, or with
`--for <agent>` a domain-lead or the root-coordinator). The keeper and the owner must be
agents the hub knows up, on any host: an agent whose pane is on another host keeps, on this
one, the job it started here over ssh. An id the hub does not know is refused. The write uses
this host's token: a host-scoped token (`agent:<host>`) posts only as this host's agents, so a
keep for an agent of another host needs a token that may post as it. The keep ends when `until` passes, when the owning agent retires, or when the host's scan
finds the process gone or a zombie (`proc.unkept`; a process started after the scan's table
read is not judged gone; another start on the pid is not an end, so a reused pid stays kept
until its process exits), and one without an `until` also lapses once the owning
agent has been down for `KEEP_DOWN_GRACE` — a little over two scans, so a restart or a
reboot gap is no proof — holding again if the agent comes back. That lapse is not an end:
the record still blocks scan proof and any automatic stop, because the owner may return.
`ps`, `doctor` (a `kept` finding) and `agent-fleet proc` show it while it holds.

`agent-fleet run --detach <cmd>…` is how an agent starts a job that must outlive its shell
(a build that runs for hours). The job is spawned in its own session, so its own process group, with
`AGENT_FLEET_JOB` set to the caller's id, its stdin closed and its output appended to
`<data dir>/run/<pid>.log`, and a `proc.detached` record names the caller its owner: `ps`
lists it, the watch classifies it as the owner's, `kill` accepts it from the owner (the
whole group, by pgid), and the owner's retire stops the group — TERM then KILL by pgid —
before the tree goes. For an in-place agent a retire stops only the marked processes,
never an unmarked one in the shared checkout.

The same scan watches process groups no agent pane or held lock owns. CPU is summed over each
group between the scan's two samples; a group at or over 50% of one core in three scans whose
first sample is at least 15 minutes old is reported as `proc.hog`, with its member count, the
first at most 1024 member pids, and the root-first parent chain of the member that used the
most CPU. A cool scan, an owner appearing,
or a reused group id resets the count. When every member carries a killable `proc.orphaned`
proof the host stops the group itself through the identity-checked TERM/KILL sweep and records
the outcome in the report; a `stray in a live worktree` is visibility, not that proof. A group
with one unproved member is report-only. The report clears once the group is no longer hot.

### The watch tick

Every 2 minutes the host classifies every process an agent started: everything under the
shells its agent program runs (an agent's own process, its pane shell and its other direct
children — MCP servers — are never classified), plus the members of every `proc.detached`
group, claimed by the record's owner, plus the proved orphans, each claimed by the
agent whose worktree it runs in. A process under 2 minutes old or with no start time is not
classified, nor is one with a listening TCP socket (a server it keeps) or `mcp` in a non-flag word of its argv (an
MCP server started through a shell), or anything under them. Nor is a command with an
established TCP connection anywhere under its shell (a network wait such as `gh pr checks
--watch | tail`: a poller and its pipe readers sit at 0% CPU between polls). Each gets one state:

- `working`: over 1% CPU over the interval, its stdout/stderr file changed, a child started
  since the last tick, a device tool other than `simctl bootstatus` (`xcodebuild`, `maestro`,
  `simctl`, `idb`, `xctest`, …), an `xcodebuild` test action whose own simulator shows test
  progress, or a descendant that is any of these, waits, or listens. The simulator proof is
  scoped to the destination UDID; a `name=`/`OS=` destination earns that id only when, after
  any trailing xcodebuild action word is stripped, its exact device name resolves to exactly
  one booted simulator. A parallel-testing clone instead belongs to a live `xcodebuild` test
  action that started before its `launchd_sim` under `XCTestDevices/` only when exactly one
  such driver exists; overlapping drivers, or no such driver, give the clone to nobody. Under
  the scoped `launchd_sim`, the runner and app under test (app extensions included through their
  container paths), plus `com.apple.WebKit.*` work started after that app, count when they
  started no earlier than the `xcodebuild`: one of them started since the last tick, or their
  CPU in sum is over 1% of the interval. No scoped device proof, or an ambiguous one, earns no
  credit;
- `waiting`: in a watched lock's queue (`<lock>.waiting/`), with the lock and since when;
  nothing under it is classified;
- `hung`: none of the above for 2 ticks in a row. Output on a pipe or terminal is not seen, so
  it does not count as work. When `lsof` gives no answer (an error, a timeout), nothing is hung and the tick does not count;
  a tick after a gap of more than two intervals (the machine slept) only re-reads the table;
- `orphan`: a `proc.orphaned` proof holds.

A zombie (STAT `Z`) has exited and only its parent can reap it: it is never classified, never
counts as a child, and is not evidence. A filter at the end of a pipe (`tail`, `grep`, `cat`, …)
is not `hung` while a sibling in its process group (same parent, at any depth under the tool
shell) has a subtree that is not hung (a writer that is too young to judge, or waiting): the
writer is judged instead. If the writer is hung too, the pipeline is one report. A `sleep N` or
`timeout N` inside its own duration plus one watch interval waits on its clock and is never
`hung`; past that slack it is overdue and judged as any other process. A fleet command that
waits by design (`agent-fleet merge` on pending checks, `spawn`, `self-update`) is timed the same
way, by its own deadline (merge: its 75 min hub wait plus a 60 min gate; spawn: 10 min;
self-update: 20 min plus its 35 min lock wait), and so are the filters reading its pipe and the
shell that only wraps them (#316). A file follower (`tail -f`, `less +F`, `journalctl -f`),
Xcode's simulator service daemons, and `git fsmonitor--daemon run` with the stopper subshell of
its `sh` wrapper (Claude Code's file watcher, #463) are idle by design, never `hung`, and a
`proc.hung` logged for one clears; a wrapper that only
launches one waits with it. Simulator start order is part of the attribution: work started
before this `xcodebuild` proves nothing, and booted-device daemons such as SpringBoard never
count as the test's progress because they predate the app under test. This proof has a known
bound: a test can legitimately wait while both the runner and the app sit below 1% CPU, and
that run is flagged after the usual two idle ticks. A clone that outlives a killed driver can
likewise be inherited by the one older live test driver; that case is accepted because it
requires CoreSimulator to leave the clone booted with its app still burning CPU, and it has
not been observed. When the `[checks] ios` preset is off, a
run whose own simulator work is gone or stays under the CPU bound is judged as any other
process; with the preset on, `xcodebuild` remains a device tool and is `working` while it runs.

The topmost hung process of a chain is reported as `proc.hung` with every hung pid under it
(tops of one agent in one process group, the members of a pipeline, are one report: the
lowest pid's),
its command, start, and evidence (CPU, the output file's last change, the deepest descendant's
command, the lock it holds), re-sent every tick that confirms it with `checked`. The report
clears when its pid is gone or is now another process, when a parent's report covers it, or
when its agent's tree was walked and found it working or waiting, or when no tick confirmed it
for 6 minutes and it is not idle now; until then a tree the tick could not read, or a process that left the tree,
leaves it standing. A `hung` or `orphan` process, and a
`waiting` one past 30 minutes, raises a `msg.sent` of kind `HUNG`, `ORPHAN` or `WAITING` with
`ref` `<host>:<pid>`. An orphan's agent is the one whose worktree holds its directory,
except when its argv or that of a process under it names `agent-fleet merge <repo>#<pr> <sha>`
(the merge, or the shell that ran it): then it is the actor of the latest `merge.requested` for
that repo, PR and sha. A merge run on its own host writes no request, and the directory rule
decides (#377). When the agent that started it is up, the first tell goes to that agent
alone; when the process is still there one watch sweep later, the notice escalates to the lead
that owns the agent, not to the coordinator too: host notices are the owning lead's, the
coordinator keeps decisions, blockers and READY PRs (#456). The root coordinator hears only when
there is no lead in the fleet tree (no agent, no lead, or a lead outside the tree). The disk
sweep's `INFO` about what it removed for a retired agent goes to that agent's lead as well, as
its `BLOCKED` about what it kept already did, and so do a dead agent's worktree lines
(`dead_tree_after`): one `INFO` per lead, the coordinator keeping only what has no lead. When the
agent is down or unknown, that escalation is immediate. Each recipient is told once per episode,
and a hung tell waits until its report is in the log. An episode is the process itself: it
dates from the process's start, not from its `process.hung` or `proc.orphaned` record, so a
report that drops out for one scan and comes back is not told again (#307, #456); for an
orphan, only a new `why` for the same process is. Its `kill:` line names only the
pids `agent-fleet kill` accepts, by the same rule; when it would refuse the top, the tell says why
instead of giving a line that fails (#302).
A worktree the fleet made (herdr or a spawn) that no agent holds, with unpushed commits that
main does not already hold (`in_main`), agentless for 24 h, raises one `ORPHAN` tell to the
root coordinator with `ref` `<host>:<path>` (#455). It carries the `agent-fleet ask` (task
`orphan-<host>-<path words>`; trees whose keys differ only in punctuation share it, each ask
naming its own `--context`) that puts the worktree to the operator (push, remove it, or keep
it); nothing pushes it. Agentless is `Worktree.orphaned`, set when the tree's last worker
goes down and kept across changes to its data, and moved to the time of each `agent.usage` that
puts a worker's cwd in the tree (#477): one that leaves without a down leaves it counting from
its last sight; a tree no worker was seen in counts from its
last `worktree.state` change. It is told once per stretch: a new tell needs a new stretch (a
worker that comes and goes again, or for a tree without the clock a new `worktree.state`
change), or the last tell aged out of the log the host keeps in memory.
An orphan proved by a
dead lock owner also lists the simulators booted on the host, which may keep its holder alive,
with the `xcrun simctl shutdown` that releases them. Doctor shows `proc.hung` as `hung` findings
(subject `<host>:<pid>`), `agent-fleet kill` accepts its pids as above, and `agent-fleet proc
<pid>` prints what the log says of a pid on this host: `hung`, `kept` (a `proc.kept` on
the pid itself still holding, or a `proc.service` ownership, shown `service <unit>`),
`orphan`, `waiting`, `no report` or `gone`. Apart from a hog group whose every member is a proved orphan and none still named by a `proc.kept` record, nothing is killed
automatically.

## Spawning

The fleet starts agents itself. A `fleet.toml` says how (`docs/fleet.example.toml` is the
commented reference, and the template `agent-fleet init` writes): a `session` (absent: the herdr session the CLI runs
in, from `HERDR_SESSION`), a `base` ref (default `origin/main`), a
`brief` template next to the file with `@@KEY@@` placeholders, an optional `ready` script run
inside a new worktree before the agent starts (absent: the new tree's own
`.agent-fleet/ready.sh`, run as the host user with the tree as `$1` only when it is the copy
committed on `origin/HEAD`, the trust rule of a repo's `[sweep] clean`; a copy that differs or is
not committed there is logged and skipped, and a run that fails fails the spawn. So a repository
brings its hook to a fleet.toml several repositories share, and a `ready` in fleet.toml replaces
it), an optional `retire` script (same path rules; the
scalar key or `[retire] script`) run
with a closed agent's worktree as `$1` (absent: `agent-fleet retire` runs `git worktree remove`,
which deletes ignored files such as `target/` with the tree; it refuses commits on no branch,
processes still in the tree and unpushed submodule work, and forces only past changes
`--decide` accepted or clean, pushed submodules. Before any removal, forced or not (a plain one
takes ignored files, and a repository in an ignored dir with them), every repository inside the
tree (submodules nested or deinited, any embedded `.git`) must be clean with no commit off a
remote, reflogs included; a refusal names up to three of the commits by sha and subject, and for
commits only a reflog holds says to check them, put what is needed on a branch and push it, and
drop the rest with `git -C <gitdir> reflog expire --expire-unreachable=now --all`; the host's retire of a closed pane runs nothing). Before
the tree goes, a retire waits for the closed pane's processes to leave it, then stops the
retiring agent's own leftovers itself — TERM, then KILL after 5 s — and says so in its result
(`stopped 12 TERM, 34 KILL`), with the disk the tree freed (`freed 3.6 GB`). Under the same
locks it removes the retiring agent's legacy cache directories directly under `~/.cache` (the
short name exact, or plus `-` or `.` and a suffix, attributed to it alone as in the disk
breakdown, and not while a respawn under its id is in flight) when no live process has one
open (proved as for `doctor --apply`), reporting
their bytes as `cache freed`; a busy or unproven cache is left and named in the result. Only a proved
leftover is stopped: one reparented to init or a service manager, or under a dead group
leader, plus a descendant still inside one's own process group; a process that is
an agent program, under the multiplexer, a session multiplexer's server (a `tmux` or `screen`
daemon keeps the tree as its cwd but is never a leftover, and the panes it holds are never
swept), an ssh ControlMaster or its ProxyCommand (a `git push` in the tree can leave one
there), a live browser's crashpad handler, under a live parent the fleet cannot name (an ssh shell, an editor), in another
agent's tree or the caller's own is never stopped, and a descendant that left the leftover's
group — a setsid'd daemon — is a tree of its own. Nor is a process another agent's keep
covers under the automatic-stop rule, proved or undecidable from an unreadable cwd; because a
detached job's group signal is indivisible, one covered member refuses the whole group. Only
the retire of the owning agent itself exempts that agent's keeps, which the successful retire
ends; a tree cleanup retires no agent and honors them. With no `retire` hook to judge it a tree
still held by one of these is refused as before.
A hook or command that outlives its time limit (the `ready` and `retire` scripts, the sweep,
a tool call the host checks) is killed with its whole process group — its grandchildren go
with it, where a lone `kill` of the child used to orphan them. The `retire` hook alone keeps
the caller's process group instead: a signal sent to the caller's group (a Ctrl-C on
`agent-fleet retire`) reaches it too, so an interrupted retire leaves no hook still holding
the lock fd — and its timeout can only kill the hook itself. `[merge]` for `agent-fleet merge` (see Merging),
`[vars]` for extra tokens, `[profiles]` —
a `kind` (the `agent.start` program), `args`, `unset_env` and `env`, a `prefix` for agent
names, an optional per-repo `cap`, a `fallback`, `handoff_min`, an optional profile-level
`host` pin, an optional `review` profile (see Reviewer at READY), and `browser` (see Browser
tools) — and `[[rules]]`, first
match wins, a rule with no `match` being the default. A rule's `host` is one host or a list of
hosts it allows: the first is preferred and the rest are reroute candidates. `match` keywords are
case-insensitive whole words against the issue's title and labels — never the `--scope` text, which narrows the
work and never picks the worker; `label:x` matches only
a label named x. Config errors name the line that is wrong: an unknown profile, a fallback
cycle, two defaults, no default.

### Reviewer at READY

For a worker that cannot run review subagents (#369), its profile names a reviewer profile:
`review = "<profile>"`; `review_brief = "<file>"` next to fleet.toml is the reviewer brief, else a
generic one. The host reads both from the connected checkout's base branch (`origin/HEAD`, else
`origin/main`, as of its last fetch), since that checkout is often behind it; when the base branch
has no fleet.toml it reads the working tree's (or the machine's), and logs once when the checkout
has a fleet.toml of its own. The spawn still reads the reviewer profile from the working tree, so a
base-branch `review` whose profile the working tree lacks is ignored and logged once until the
checkout is pulled. When an agent spawned on this host and session from such a profile sends a `READY` tell naming `<owner/repo>#<pr>`
(the first one in its `ref`, then in its text; any repository's, so a PR in a submodule's repository counts) and a full commit sha (the text's last word of 40 hex digits), the fold's PR lifecycle keeps that READY as durable review evidence: a later ordinary tell does not overwrite it and it does not age out. Before spawning for one, and before telling the lead why it cannot, the host asks GitHub whether the PR is still open (one fresh positive answer lasts a minute, a negative one an hour; a failed check does nothing this tick): a READY of a PR merged or closed outside `agent-fleet merge` owes no review, so it neither resurrects a reviewer nor tells anyone (#610). While the lifecycle still owes the reviewer, the host
writes the attempt: `spawn.requested`, then (once the hub took it) `task.created` `task:<repo name>/<name>` titled `review <owner/repo>#<pr> at <sha8>`,
and `task.assigned` to the reviewer with the worker's lead as lead. The reviewer borrows the author's tree only when that tree can hold the PR (#569) and the review profile is not pinned to another host: the PR is in the worker's repository, or its repository is an initialized submodule checkout at the PR commit inside that tree (#617). A claude author reviews its own PR with review subagents in its own session,
and a reviewer spawn is only for an author that cannot run them. The first attempt's spawn is for
`<review prefix>rv<pr>-<sha8>` of the review profile (a re-asked one at the same sha appends `-r2`,
then `-r3` and so on, so a finished attempt's agent and task ids are never reused). In the borrowed form it is in the worker's repository, on the
worker's host, with `worktree` set to the tree the worker's spawn was answered `ok` with — or, for a submodule PR, the initialized checkout inside it — and
`branch` the worker's: the reviewer opens there, as a handoff does, and reuses its build. Only an initialized gitlink checkout whose own top level is that path and whose HEAD is the PR commit counts; a checkout at another commit falls back to the fresh form, and a path escaping the worker's tree, one never initialized in the tree's local config, one the parent's index does not register as its gitlink, or one whose URL names another repository, is no checkout. A review profile pinned to another host is honored rather than refused (#616): the reviewer starts there in its own fresh worktree. A PR of another repository than the worker's tree without such a submodule checkout likewise cannot borrow that tree, so the reviewer gets a fresh worktree on the pinned host, else the worker's. A fresh spawn leaves `worktree` unset and makes its own `branch` (the reviewer name); its brief fetches the PR's head and checks it out detached. The fresh worktree is in the PR's repository when the worker's host connects that repository (so its fleet.toml can be read), the host that will run the reviewer connects it too, and that fleet.toml knows the review profile (the spawn reads the profile, and `auto_retire` its `[idle]`, from there), else in the worker's repository, fetching the pull ref from the PR repository; a pinned host that connects the worker's repository but not the PR's therefore uses the worker's. It starts nothing, and the host logs why and tells the worker's lead `BLOCKED` once, when
the borrowed form is required but the worker has no tree of its own (its spawn unanswered, failed, `in_place` or pruned), when the review profile is pinned to a host that has not reported here or whose last `host.health` does not list the checkout repository (that host could only fail the spawn), or when the review profile is claude and the target host's
last `host.health` lists the checkout repository in `claude_untrusted` (the fleet never answers Claude's
trust dialog: the operator trusts the repository once there, by starting claude in a worktree of
it and accepting `Yes, I trust this folder and its repository`); `merge` then reports the review
missing ("no reviewer host") at once. The worker's host also logs and tells the lead `BLOCKED`
once when the worker's repository is unknown or not connected there; `merge` keeps waiting for
that review. It has no issue (the
worker keeps its task) and the worker's lead as lead. An existing task, agent or spawn of that name holds off a duplicate. A
new `READY` at the same sha does nothing while that review is still due, requested or running; once it is posted or gone, a fresh `READY` asks the next attempt, and a `READY` at a new sha always starts a new reviewer. A `READY`
missing the PR or the full sha, or a brief that does not render, is logged by the host once; a
spawn the hub refused is asked again next tick, and a spawn whose task write did not land has only that deterministic task and assignment retried. Since replica order is not causal, a reviewer spawn or result that folds before its READY is replayed from the canonical spawn table when the READY lands, and a result that folds before its request applies when that request lands; one written before a fresh same-sha READY remains the prior attempt's evidence. Replayed spawns are tried in request order, so one the independence rule refuses does not starve a later independent spawn. The reviewer is independent of the work: the current implementer and every replaced predecessor are refused as reviewers, and a handoff that would make the active reviewer the implementer does not move the work. The generic
brief's `@@TREE@@` paragraph names the form. In a borrowed tree the reviewer checks that `git rev-parse HEAD` is the sha (else post a `not reviewed`
PR comment with no `REVIEW:` line, tell the lead `BLOCKED` and stop with its task open, so the
merge gate keeps waiting for the lead) and never checks out, commits, stashes, resets or edits. In a fresh tree it first runs `git fetch <remote> pull/<pr>/head && git checkout --detach <sha>`, and before closing it restores the worktree with `git checkout <branch> && git submodule update --init --recursive` so `git status --short` prints nothing. Either way it reviews the commit (`git diff`, `git show <sha>:<path>`)
and builds or tests only while `git status --porcelain` is empty, posts ONE PR comment whose last
line is `REVIEW: <sha> <n findings>`, never writes a `VERDICT`, pushes or merges, writes `review.posted` with `agent-fleet review-posted <owner/repo>#<pr> <sha> <n>`, then `task done` its task and tells the lead
`DONE`; the host appends that evidence command to a custom `review_brief` too. `auto_retire` then retires it (every task it owns ended). A repository's `review_brief`
may place `@@TREE@@` where the worktree instructions belong. A brief without that token is unchanged in the borrowed form; in the fresh form the tree paragraph is prepended, because a brief written before the token existed assumes the borrowed form and any conflicting checkout prohibition yields to the fresh tree's preparation and restoration. A borrowed tree is the
author's, never the reviewer's (`review::borrowed`: the host-made reviewer spawn with
`worktree` set, or a handoff of one, followed back through `replaces`): retiring the reviewer
closes its pane and leaves the tree, as for an in-place agent, and is refused while its spawn is
unanswered (its pane may still come up); the author's retire treats a reviewer in it as holding
the tree from its request until an `agent.down` after its answer; a submodule checkout inside the
tree counts as in it, because removing the tree would remove that checkout too (#617). A fresh reviewer owns its tree, which retires with it. `doctor` does not report the
author and its borrowing reviewer in one tree as `duplicate`. Brief tokens:
`@@NAME@@ @@SLUG@@` (the PR's repository) `@@REMOTE@@` (`origin` when the reviewer borrows a tree or checks out the PR's repository, else the PR repository's HTTPS git URL) `@@PR@@ @@SHA@@ @@SHA8@@ @@WORKER@@ @@LEAD@@ @@TASK@@ @@TREE@@` and `[vars]`. The lead
still gives the deciding verdict (`agent-fleet verdict`, or the reviewer's own); `merge` reads
the verdict and the independent-review state from the PR lifecycle, never from comments or the
last-report projection, and waits for the reviewer's own `review.posted` before merging. No `review` key, nothing
changes.

A rule's `profile` is one name or a list (`profile = ["devin", "codex", "agy"]`). With a list, `spawn`
takes the least-loaded listed profile that is under its `cap` and whose agent program has quota on
the host; list order breaks ties, and the decision line (`spawn --dry-run` prints it) says which
was skipped and why. When none of them can take it, the first one's `fallback` chain applies as for
a single name. `--profile` still bypasses the list. A profile's `host` pin overrides the rule's
host choice for that profile and is strict: pressure on the pinned host refuses rather than
rerouting. An explicit `--host` still wins over the pin. A handoff stays in the old worktree on
the old host, so a profile pinned elsewhere cannot take the handoff.

Quota means more than "not already at zero" for agy, because the account is shared by every agy
on the host. An agy spawn is refused when the host has no fresh quota/login report (10 min), the
probe says the CLI is logged out, the Gemini 5-hour bucket has under 50% remaining with its reset
more than 30 min away, or the Gemini weekly bucket has under 15% remaining. The Claude/GPT buckets
in the same report do not gate a Gemini agy spawn. Every agy spawn is launched with
`--log-file <host data dir>/agy/<agent>.log`; a profile may not choose another path, because
the host can watch only the log it assigns. The host reads that file for the program's own
`Individual quota reached` line.

Every codex spawn is launched with `-c projects={"<worktree>"={trust_level="trusted"}}`: codex
asks "Trust this folder?" in each directory its config does not list, and a fresh worktree never
is, so the brief would land on the dialog. The override holds for that run only and replaces
codex's `projects` table for it, so the path is keyed both as given and with symlinks resolved
(codex looks up its real cwd); `~/.codex/config.toml` is not written. It also carries `-c
check_for_update_on_startup=false`: an outdated codex otherwise opens on its update prompt, and
the brief waits on it until the spawn times out. When an agent never goes
idle or done, or never takes the brief, the failed `spawn.result` ends with the last non-blank
lines of the pane's visible screen.

A startup screen the fleet must never answer fails the spawn instead: Claude Code's folder-trust
dialog (`Yes, I trust this folder` / `No, exit`; cause `claude asks whether to trust this folder:
the operator decides …`), codex's "Hooks need review"
dialog (`2. Trust all and continue`) and its "1 hook needs review before it can run" screen
(`t trust all · enter review`) are the operator's security decision. So is codex's
"Approaching rate limits" model-switch picker (`Keep current model`): the fleet never picks a
model for an agent.
A claude agent gets no key (no brief, no Enter, no re-send) until its pane shows Claude's own
input box: its top edge (a rule of `─`, which may carry the session's `--name` near its end), a line starting with the prompt glyph right below it, and a plain rule
further down. The host reads the pane before each key, for up to 30 s once herdr calls the
agent idle or done; any other screen, a dialog or not, fails the spawn with the screen. Its cause
is Claude's trust dialog when that shows (matched by its shape, best effort: an option line
starting `Yes, `, one starting `No, `, a line naming trust, and its `Accessing workspace:` title
or a line starting `enter to confirm`), else `claude never showed its input prompt: the operator
decides what holds it`. The label names the screen; the input box is the guard.
For a codex or claude agent the host reads the pane once it is idle or done, before the brief, and again
after it; a screen it cannot read before the brief fails the spawn too, since the brief might
land on one. On such a screen it sends no brief and no key, and the failed `spawn.result` names the cause
(`codex wants a hook reviewed before it runs: the operator decides (trust it in codex once, or
remove the hook)`) and ends with the screen. The pane closes and the worktree retires as for
any failed spawn. codex's known screens are one list in `src/spawn.rs`, Claude's dialog is matched by its shape (`claude_trust_dialog`); the picker is matched on its own layout (its
title alone on a line, then a numbered `Keep current model` option), so prose naming it is none.

The machine's rules are `fleet.toml` and its brief in the instance's config directory: the user
config directory (`~/.config/agent-fleet` on Linux) for the default instance and `instances/<name>`
under it for the others; `AGENT_FLEET_CONFIG_DIR` names the directory outright. `agent-fleet init`
writes both from `docs/fleet.example.toml` and `docs/brief.example.md`, reduced to the agent
programs on `PATH` (`claude`, `codex`, `devin`, `agy`, `omp`; the template verbatim when none is found):
a profile whose program is missing is dropped, and every mention of it — a `fallback`, a rule's
`profile` — resolves down the fallback chain to the first program that is there, a mention with
none dropping its rule. The standalone `omp` profile is outside the fallback chain. When that
chain has no installed program and `omp` is present, the default rule targets `omp`; otherwise
select it with `--profile omp`. The host passes kind `omp` to herdr's `agent.start` unchanged.
`init` never overwrites a file. It also lists the user-level skills
(`$CLAUDE_CONFIG_DIR` or `~/.claude`, `$CODEX_HOME` or `~/.codex`, each `/skills/*/SKILL.md`)
that name herdr, tmux or cmux, and warns that in a fleet agents message each other with `tell`
and start agents with `spawn`; it changes nothing about them. A checkout with its own
`.agent-fleet/fleet.toml` uses that file instead, wholesale; otherwise the machine's applies.
Config errors name the file that was read.

**Connected repositories.** The machine's `fleet.toml` has a `[repos]` table, `"owner/repo" =
"<checkout>"`, read only from that file. `agent-fleet repo add <owner/repo> [<dir>]` records the
git toplevel of `<dir>` (default: the current directory); it refuses a directory outside a git
checkout and a checkout whose `origin` is not a GitHub remote of `<owner/repo>` (compared
case-insensitively), because the host would create that other repository's worktrees and
branches. It edits that one line and keeps every comment; adding the same checkout again changes
nothing. `repo rm <owner/repo>` removes the line, `repo ls` lists the table. `repo add` lists the
checkout's project-level skills that name a terminal multiplexer the same way, from
`.claude/skills` and `.codex/skills`. `repo add` needs
`init` first.

`agent-fleet spawn <owner/repo>#<issue>` reads the issue with `gh issue view` (`AGENT_FLEET_GH`
names the binary), picks the rule — `--profile`, `--host` and `--level` override it. The target
host must also be under its machine-pressure limits before the request is written: the 5-minute
load per online core of its last `host.health` at or below fleet.toml `max_load_per_core` (default
2.0), statvfs free bytes on the worktree volume at or above `min_disk_free_gb` (default 5),
memory available at or above `min_memory_free_gb` (default 2), and — only when fleet.toml sets
`max_swap_used_gb` — swap in use at or below it (off by default: cold swap says nothing about
thrashing). A
host whose heartbeat omits machine numbers is not condemned for load; its disk numbers are part of
every heartbeat. A rule with one host (or an explicit `--host`) refuses with the exact pressure;
a rule's ordered host list skips an over-limit host for another listed host under the limits, and
the decision line says why. A low-disk reason includes the largest entries of the host's cached
`dust` breakdown when it has one. Such a refusal is queued, not lost (#374): `spawn` writes
`spawn.queued` (the target, its `spawn` arguments, this host, the directory it ran in and the
reason), prints `queued <target> (<id>, place <n>): <reason>` and exits 0 (the arguments keep
`--instance` and `--project`); `--no-queue` exits 75
instead. The entry is one state machine: `Waiting` (with its try count) → `Trying` (one claimed
attempt) → `Left` (the outcome, and whether the requester was told); `Left` is kept a day, like
an answered spawn, then pruned. Every 2 min the host it ran on passes over its queue: first the
tells a `Left` still owes, then the entries that waited out the 2 h, then the retries, oldest
first, at most one start per pass so the next sees the load it adds. Before a retry the host
writes `spawn.retry` `re` = the entry with the next attempt number — the claim is in the log
ahead of the child it covers, so a host that stops mid-attempt leaves `Trying`, never an
unwritten retry; the fold accepts only a newer attempt, and a `Trying` claim older than ~90 s is
stale and retried as a newer one. The retry itself is the same `spawn` run as the requester
(`--as`) with `--no-queue --no-wait --queued <id>`: its `spawn.requested` carries `re` = the
entry, so the fold that takes the request is the one that moves the entry to `Left` `started` —
a lost write after it cannot start it twice (the host also writes `spawn.unqueued` `started`, for hubs and CLIs that drop an entry only on that) — only a request by the entry's requester counts, whichever host it names (the retry can reroute), and one naming a `Left` entry is refused, so whichever
of a drop and a start folds first wins and a dropped spawn cannot start. Exit 75 leaves the
attempt `Trying` (stale, retried); any other failure, a wrong-shaped entry or a missing
directory writes `spawn.unqueued` `failed`; the next pass sends the requester's `SPAWN-FAILED`
tell, `re` = the entry, from the folded `Left`, so a close the fold refused tells nobody, and the
tell's own fold marks `told`, so a lost tell is re-sent.
`agent-fleet ps` lists the open entries (place, age, requester, reason) and `agent-fleet
unqueue <id>` lets the requester drop one; a drop while a retry runs does not stop that retry —
if the request folded first the drop is refused. A refusal is queued only when `agent-fleet host`
is up on this host
(a `host.health` in the last 3 min) and the target is an issue; the same target already queued on
this host is named, not queued twice. The host stops a pass at the first refusal for the limits,
so nothing younger jumps the queue. The `[chores.queue]` passes `--no-queue`: it has its own
retry. The host runs an entry only in
the shape `spawn` writes — `--instance`/`--project` with values, then `spawn <target>` with the
entry's target, no `--as` or `--queued` — in a directory that exists; anything else is `failed`
and told,
never run. A profile at `cap`
(live agents of the profile for this repo plus pending requests) has no seat: the spawn is
refused, never moved to another profile. A profile whose kind's quota on the target host is
exhausted — while a 100% window's reset is still ahead or the `exhausted` read is under 30 min
old, or a devin profile on a host where a devin's recorded `rate_limit` reset is still ahead —
passes to its `fallback`, unless `--profile` named it: an explicit profile is started as named
or refused. Every step lands in `why`. The brief renders in one pass over the template: tokens
NAME, KIND (the profile name), PROGRAM (the kind), SLUG, ISSUE, TITLE, BRANCH, SCOPE, HOST,
LEVEL, LEAD (`coordinator` when the lead is the root coordinator, else the lead's agent id),
HANDOFF (empty unless a handoff), the `[vars]` and `--set KEY=VALUE`; a value is
never re-expanded and a placeholder with no value refuses the spawn. `--dry-run` prints the
decision and the brief and writes nothing; otherwise `spawn.requested` is written and the CLI
follows the hub until `spawn.result` arrives (10 min, `--no-wait` skips the wait). Before
anything is written, the agent name (`--name`, or the one derived from the profile prefix) must
pass herdr's rule — a lowercase letter first, then only lowercase letters, digits, `-` or `_`,
1-32 characters — or the spawn is refused with the rule and an example (`r-1154, not r-1.1.54`)
instead of failing at the host's `agent.start` (#338). A handoff (CLI, quota or stuck) checks
its new name the same way; without an issue that name is the new profile's prefix plus the old
name less the old profile's prefix (`dv-x` to `s-` is `s-x`).

`spawn --expect 30m` (also `s`, `h` or `d`) fixes how long the task is expected to stay open. The
request stores it as `expect: {seconds, source}`; without the flag the CLI reads the profile's p90
minutes-to-done from the last 14 days of the log (`source: profile-p90`), and with no finished
spawns to read uses `[slow] default_expect` minutes (`source: default`; 60 unless the project
sets it). The host copies the request's `expect` into the `task.assigned` it writes, and the reducer stores it on the task, so a later config or scorecard
change does not rewrite the expectation.

Work with no issue: `agent-fleet spawn <owner/repo> --title "<what>"`. The rules match on the
title, the default name is the profile's prefix plus the title's words (32 characters at most),
ISSUE renders empty, and the task is `task:<repo name>/<name>`. The CLI creates that task; the host
assigns it to the new agent when its `spawn.result` is ok, as for an issue, so `--no-wait` leaves it
assigned too. A handoff with no issue assigns no task. A waiting `spawn` that then finds the task
unowned (a host older than this) assigns it itself, a 409 counting as done, and warns when another
agent holds it.
Every brief also has REF (`owner/repo#N`, or `owner/repo` with no issue) and TASK (the task id).

The host agent serves requests naming its host and session, against the checkout of the
request's repository: the machine's `[repos]`, re-read at each spawn and each scan so a repository
connected after the host started is served without a restart, merged with `--repo
<owner/repo>=<dir>` flags (a bare `--repo <dir>` watches a checkout and derives the slug from its
`origin` remote). A flag wins over `[repos]` for the same repository. With neither, the request
fails with `no checkout for <owner/repo> on this host: run agent-fleet repo add`. A request names
the `profile`; the host reads `kind`, `args`, `unset_env`, `env`, `base` and `ready` from that
checkout's `.agent-fleet/fleet.toml`, else the machine's — a request never carries executable
configuration, and a handoff's worktree is not a config source — and refuses
(`ok=false`) a `name` or `branch` that starts with `-`, or a `branch` `git check-ref-format
--branch` rejects. For a new worktree it fetches
`origin`, calls `worktree.create` (label `<name> #<issue>`, no focus, trust the repository); a
create that fails on an existing branch is retried once after reclaiming it, and only when it
holds no work — no commit the remotes lack, a clean tree. A new worktree also gets the spawn's
marker (`agent-fleet`, naming the agent) in its git admin dir — `…/.git/worktrees/<name>/`,
where `git status` never looks: the durable proof the fleet made the tree, which outlives the
spawn record's day and even an `rm -rf` of the tree itself. With `worktree` set on the request (a
handoff), it opens a `workspace.create` there instead and never removes the worktree. With
`in_place` it does the same in the host's own checkout of `repo` (no fetch, worktree or branch),
and answers `spawn.result` with that checkout as `worktree`; `in_place` with `worktree` is
refused, except in a handoff carrying an in-place checkout forward: there `worktree` pins the
checkout the replaced agent used. A successful spawn answers with its worktree's canonical path.
A handoff or borrowed-tree reviewer request written on the tree's host canonicalizes the tree
before `spawn.requested` is written; a writer away from the host cannot resolve its filesystem,
and a log written before this rule may carry both spellings. The host opens a request's worktree,
or an in-place checkout, by the canonical spelling too, and the fold judges a retire's ownership
against the request and that answer: a request spelled through a symlink cannot slip a success
past the retire's claim. A retire of an in-place agent closes its pane and removes nothing
(neither `retire` hook nor `git worktree remove` runs). `agent-fleet spawn --brief <file>`
sends the file as `brief` as written: no token rendering, no coordinator prompt; an empty file
is refused. Then
`ready` runs (new worktrees only, 15 min). Before any real command is typed, the pane's shell
proves it is reading complete input lines: the host sends disposable arithmetic probes whose
output is a sum never present in the echoed command (up to 30 probes, each waited on for 2 s,
bounded by 60 s overall). This typed setup uses POSIX-sh arithmetic, `unset` and `export`;
a non-POSIX interactive shell fails closed at readiness. The host does not ctrl-c a shell that has not answered yet — that shell may
still be running its startup files. Once a probe answers, the host lets already queued startup
input settle for 250 ms and ctrl-cs the partial line it produced; the ctrl-c is itself checked.
Required `unset_env` entries are then typed as one idempotent `unset` command ending in an
attempt-specific arithmetic confirmation whose expansion is valid only while those variables are
unset. Bytes accepted by herdr are not enough: only the confirmation proves the scrubbed state,
even if a terminal reply's semicolon split the typed command. On timeout the whole command is ctrl-c'd and retried, up to 5 tries.
`env` entries follow as one `export` command, after the scrub and before the agent starts. Names
obey the same variable-name rule; a name in both lists fails fleet.toml. Values are typed into the
pane and stay visible there, so `env` is for paths and options, never secrets. Values are shell-quoted
(NUL is impossible in any environment value and fails fleet.toml),
with `~` exactly or a leading `~/` expanded to the host user's home (`~user` stays literal), and the same
confirmed-line mechanism proves every variable holds its exact value before the spawn proceeds.
`TMPDIR`, `TMP` and `TEMP` are then exported as the agent's scratch dir, overriding profile `env`
entries of those names, outside any checkout:
`<cache dir>/agent-fleet/tmp/<session>/<name>` (`~/.cache/agent-fleet/tmp/...` on Linux,
`~/Library/Caches/agent-fleet/tmp/...` on macOS), created by the same confirmed line. The host removes it when the agent's pane or workspace closes (not when
the agent only leaves its pane, nor when a pane it left closes later), so `agent-fleet retire`,
which closes the pane, removes it too; and when its spawn fails. A retire itself never touches it: it may end minutes after the close,
when a respawn under the same name already uses the dir. Best effort — a pane that
refuses the line, or a machine with no home directory, is logged, the spawn goes on. On a macOS
host, in a worktree with a `Cargo.toml`, when no config cargo reads sets `split-debuginfo` (the
worktree's `Cargo.toml`, each `.cargo/config(.toml)` from the worktree up to `/`, and
`$CARGO_HOME`'s, default `~/.cargo`: the env var would override them), a second confirmed best-effort line exports
`CARGO_PROFILE_DEV_SPLIT_DEBUGINFO` and `CARGO_PROFILE_TEST_SPLIT_DEBUGINFO` as `packed`, keeping a
value already in the environment (#303). macOS defaults those profiles to `unpacked`, and each
incremental build then leaves its codegen units' `.o` files in `target/debug/deps` and never removes
the old ones (measured: 512 more per build; one worktree's `target/` reached 20.6 GB, ~90% stale
objects). With `packed` the count stays flat; a rebuild after a one-line edit took 12–16 s instead
of 3 s. A final
checked ctrl-c immediately precedes `agent.start`; before it, a profile with
`browser = false` drops the program's browser tools (Browser tools below). `agent.start` retries `agent_pane_busy` for 10 tries
2 s apart. The brief goes out the way that
works: `agent.wait` for `idle` or `done` (2 min; herdr reports codex's fresh home screen as
`done`, never `idle`), `agent.prompt` waiting for working|blocked|done (30 s), one Enter and a wait
for working|blocked (15 s; `done` is where the agent rested before the brief) on a stall, then one
re-send — never twice to an agent that started working. On success the host
writes `agent.role` (level, lead from the request) and `task.assigned` for the spawn's task —
`task:<repo name>/<issue>`, or `task:<repo name>/<name>` with no issue; none for a handoff with
no issue. An ordinary spawn's assignment conflict is not a failure: the agent already has its
brief. A handoff's failed takeover is retried once against the hub's authoritative attempt, and
when it still does not move the task the `HANDOFF` tell says so and the replaced agent stays up;
then the host answers `spawn.result` and closes a fully replaced agent's pane and workspace —
never its worktree. A failed or expired `spawn.result` sends `SPAWN-FAILED <name>: <reason>` to the requester and
the agent's lead (the coordinator when neither is an agent). An agent that never reaches `working`
tracks its lifecycle in `state.never_started` (`waiting` -> `quota_told` | `requester_told` |
`lead_told` -> `reported`, or terminal `started` once it reaches `working`, keyed by full agent id
and guarded by its `agent.up` session): it sends the requester `SPAWN-FAILED` and the lead
`NEVER_STARTED` (or `QUOTA` on a quota stop, `ref` the agent's full id, `re` its session; one
message when requester and lead are the same agent), retrying only a missing notice if one publish
failed. `retire` runs (5 min) when an agent's
last pane is closed (`pane.closed`, `pane.exited`, `workspace.closed`; not an agent that left its
pane, not a herdr listing gap), and on a failed spawn's new worktree before it is removed; only for
a worktree a spawn made, and not while another agent holds it (a handoff, a reviewer). A closed pane's
retire first claims the tree with `worktree.retiring`; the log is then read again, and a spawn or
agent that claimed it or came alive since the close ends the claim `done: false` without the hook
running. The script must itself refuse an
occupied or dirty tree; the host does not look while it runs, except that it waits up to 5 s
for processes rooted in the tree to leave before the script runs: a closed pane's own hooks
(a statusline script) outlive it by a second or so. A refusal becomes a
`blocker.raised` naming the agent, and nothing is forced. Any failure undoes what the spawn
took and answers `ok=false`. The host reads each request again immediately before `spawn.started`:
one answered meanwhile, claimed by another run or whose agent came up is left alone; one older than
15 min is answered `expired`, never run.

`agent-fleet handoff <agent> [--to <profile>] [--note TEXT]` gives the agent's issue, branch and
existing worktree to a new agent of `--to` (default: its profile's fallback) with a HANDOFF note.
The host does the same itself only for the quota case and only under `--stuck-act` — an agent
that never reached `working` whose kind went out of quota on this host before it stopped, with
the reset known and far out, goes to `on_quota` as under
Stuck causes; without `--stuck-act` the would-be handoff is a tell, deduped like every tell.
Any other never-started agent (`handoff_min` minutes since its successful spawn
without reaching `working`) is a tell to the lead, never a handoff. An agent
that worked, is `working` or `done`, or whose task closed is never handed off; a replacement
request that failed does not block a retry.

### Browser tools

A spawned agent inherits every MCP server of the operator's agent config, browser ones
included: workers read dashboards and consoles in the operator's own Chrome. A profile's
`browser` key, default `true`, decides; `false` is for a profile with a reason to keep its agents
out of the browser (their tabs are not attributed). With `browser = false` the host, before
`agent.start`:

- **claude**: reads the servers claude would load from its `.claude.json` (user scope, and the
  local scope of the agent's worktree; local wins a name), drops every browser server, writes
  the rest as `{"mcpServers": …}` to `mcp.json` in the agent's scratch dir (mode 0600: a
  server's `env` may hold tokens), and appends `--no-chrome --strict-mcp-config --mcp-config
  <file>`. A checkout's `.mcp.json` is not carried over (claude asks before running those, and
  `--mcp-config` would skip the ask), and plugin servers do not load under
  `--strict-mcp-config`.
- **codex**: appends `-c mcp_servers.<name>.enabled=false` for each browser server in its
  `config.toml`. codex splits a `-c` key at every dot and reads no quotes in it, so a browser
  server whose name is not made of letters, digits, `_` and `-` fails the spawn with its name.
- other programs start unchanged.

The file is the one the pane's agent reads: `$CLAUDE_CONFIG_DIR/.claude.json` and
`$CODEX_HOME/config.toml` when the profile's `env` sets the variable, or when the host has it and
the profile does not `unset_env` it, else `~/.claude.json` and `~/.codex/config.toml`. A browser
server is one whose name,
`command`, `args` or `url` holds `chrome-devtools`, `claude-in-chrome`, `playwright`,
`puppeteer`, `browser`, `node_repl` or `cua_node` (Codex's computer-use REPL, which drives
the operator's Chrome), in any case; the host logs the dropped ones by name. A config file
that exists but does not parse, or a host with no home or scratch dir, fails the spawn rather
than starting the agent with no servers at all; a missing file is no servers. A profile
with `browser = false` may not pass the switches the host sets (claude's `--mcp-config`,
`--strict-mcp-config`, `--chrome`, `--no-chrome`; a codex `mcp_servers` override): fleet.toml
fails to load, naming the profile. For claude and codex the brief ends with the line
`browser tools: off (profile)`. `browser = true`, the default, starts the agent unchanged, with
no line.

## Merging

`agent-fleet merge <owner/repo>#<pr> <sha> [--allow-pin-rewind=<reason>] [--skip-review=<reason>]` is the one way an
approved PR merges, its author's own included. Any failure refuses with nothing merged.

1. The base branch's `.agent-fleet/fleet.toml` (read through `gh api`, so a PR cannot change its
   own gate) gives `[merge]`: `gate`, a script path in the repository, and `host`, the fleet host
   that runs the merge. Only GitHub's 404 means no file (then: no gate, this host); any other
   read error refuses.
2. `host` set and not this host: the CLI writes `merge.requested` and follows the hub for the
   `merge.result` (75 min); that host runs every step below itself, each request in its own
   task, and writes `merge.done`. A request it first sees more than 15 min old is answered
   `expired` (or ok, when the PR is already merged at that head). The rest of this list runs on the host that merges.
3. The PR is open and its head starts with `sha` (7 to 40 hex digits). Already `MERGED` at that
   head (a repeated request) reports the merge and does nothing.
4. The hub's kept `review.verdict` for the PR is `ready` at the head's full sha; `merge` prints
   who gave it. `agent-fleet verdict <owner/repo>#<pr> READY|CHANGES <full sha>` writes the
   event and posts the `VERDICT:` comment, which is the human-readable trail only: every agent
   posts under one GitHub account, so a comment's author cannot say whose verdict it is. The
   fold counts a verdict from the reviewer successfully spawned for the PR at that sha (by the host, or by
   a lead or root with the `reviewer` profile) or from a lead or root (the implementer's chain included), never from the PR's own implementer (the binding moves with a handoff, and replaced predecessors
   remain implementers of the same work) — a
   refused verdict is kept with why, and `merge` refuses naming its writer, as it does a kept
   `changes`, no verdict at all, or a hub it cannot read. A READY at another sha still counts —
   it is "carried" — when every commit on the head's first-parent chain down to that sha is a
   clean two-parent merge: the other parent an ancestor of `origin/<base>` and the merge's tree
   equal to `git merge-tree --write-tree`'s own answer, so the verdict covered exactly this
   content. Up to 50 merges, proved in this machine's checkout (step 8's); anything else
   refuses.
5. When the worker's profile names `review`, the independent review at the READY's sha must be
   accounted for in the PR lifecycle before the merge. The lifecycle enters that evidence on the
   READY itself, so a later ordinary tell, an `agent.down` or the passage of time cannot erase it.
   A `review.posted` at that sha from the reviewer the lifecycle names satisfies it, and merge
   prints `review at <sha8>: <n> findings`. A reviewer gone without one does not block: its spawn
   failed, its agent was retired, its agent is down and not back for `GONE_AFTER` (10 min; any
   `agent.down` the fold counts, such as a closed pane nobody retired or a herdr outage), its
   host's `host.health` is silent past the same window, its worker's host has no live
   `host.health` with which it could still write the spawn, or its task is terminal;
   when no reviewer spawn exists yet and no host may take its claude reviewer, merge computes the
   same refusal ("no reviewer host", see Reviewer at READY). Only the worker's host can inspect
   the worker's tree for the initialized submodule checkout that makes a different-repository PR
   borrowed rather than fresh (#617), and only while the worker spawn's answered worktree is
   still in the log; an unpinned cross-repository merge running on another host, or without that
   answer, judges the fresh placement instead, so a placement no host can take is still bounded
   and missing there. Merge prints `review missing at
   <sha8>` with why. Otherwise the merge refuses, naming the reviewer agent and how long it has
   run; while no reviewer spawn is written yet it says so instead, with the time since the READY
   and the worker host that owes the spawn (whose log and the lead's `BLOCKED` say why it cannot). A handoff's task assignee takes the review over only when its spawn names the reviewer it
   replaces and that replacement is up. `--skip-review=<reason>`
   overrides; the reason is printed, carried on `merge.requested`/`merge.done`, and posted on the
   PR once the merge is issued. When the hub itself is unreadable the merge refuses (`cannot read
   the hub to check the due review; retry or --skip-review <reason>`); the skip overrides that too.
   Once the lifecycle carries a requested, running, posted or gone review, that evidence gates
   the merge even when the base branch's fleet.toml can no longer reconstruct the routing;
   only predicting a spawn not yet written depends on that config. A carried READY (step 4's)
   uses the sha the READY named unless a newer worker READY has
   since reset the review due; then that newest READY's review gates the merge.
6. Every submodule pin the PR moves (a `Subproject commit` change in its file list) moves forward
   from the base branch's: GitHub's compare says the PR's pin is `ahead` of (or `identical` to) the
   base's. A pin off GitHub, missing on the base branch, or one compare cannot prove is refused
   like a rewind; `--allow-pin-rewind=<reason>` lets it through with the reason printed.
7. `mergeable` is not `CONFLICTING` (`UNKNOWN` is read again 5 times, 6 s apart, then let through:
   GitHub refuses a conflicting merge itself).
8. With a `gate`: this machine's checkout (the connected one, `agent-fleet repo add`, else the
   current one, or a host's `--repo`, when its `origin` is the repository) is only the source of
   the repository's objects and locks. When that checkout is itself on `<base>`, it must be at a
   commit on a freshly fetched `origin/<base>` with the script unmodified. On any other branch
   (or detached), the gate runs in a fresh detached worktree of `origin/<base>` instead, removed
   after the run; a `merge-gate.base.*` worktree still registered there once the lock is held is
   a crashed gate's and is removed first. Either way a PR's own branch never judges itself. One
   gate runs at a time per repository on a machine (a lock in its git common dir, taken before the
   checkout is read); a
   gate must leave the checkout where it found it. `<base tree>/<gate> <head sha>` runs there with
   `AGENT_FLEET_MERGE_PR=<owner/repo>#<pr>` and, when given, `AGENT_FLEET_ALLOW_PIN_REWIND`, in its
   own process group; exit 0 passes, 60 min kills the group. Without a gate: `gh pr checks
   --required`, waited on while they run (9 min); each must `pass` or be `skipping` and at least
   one must pass; anything else refuses.
9. The head, the verdict and the independent-review evidence are read again — the latter two
   from a fresh hub read, so a push, a verdict or a fresh READY written during the gate refuses —
   then `gh pr merge --squash --match-head-commit
   <head>`, never `--admin`. Once the PR is seen `MERGED`, or a repeated request finds it already
   merged at that head, the runner writes `merge.done`. Not seen `MERGED` within 15 s (a merge
   queue): reported as issued, `commit` absent, and no `merge.done` is written — the merge is not
   terminal yet, so the verdict is not spent early. For a merge run by its `[merge] host`, that
   host keeps watching the answered request and writes `merge.done` when GitHub makes the PR
   merged or closed; it logs a `gh` error once until it changes, and a `merge.done` it could not
   write is written again on its next read. For a merge run by hand no host watches it: the command says so, and a later
   `agent-fleet merge <owner/repo>#<pr> <sha>` that finds it merged records the end.

## Self-update

A host runs the binary `cargo install --path <clone>` built from its own clone. The build embeds
the clone's commit (`build.rs`, `git rev-parse HEAD`) and the clone's path (`CARGO_MANIFEST_DIR`);
`host.health` reports the commit, `agent-fleet ps` shows it, `agent-fleet --version` prints it
after the crate version, and `doctor` reports `build` when live hosts disagree, or agree on a
commit that binary-affecting `origin/main` commits have been ahead of for 15 min.

`agent-fleet self-update` writes `update.requested`. Each host that sees it within 15 min and
has not answered it yet, in the clone its binary was built from: refuses a clone not on `main`
or with uncommitted changes to tracked files, fetches `origin/main` and merges it with
`git merge --ff-only`. Unless the pulled head is the commit it already runs, it compares the
commit its binary reports with that head. When every changed path is outside `src/`, is not a
root `Cargo.*` file and is not `build.rs`, the update ends there: the clone has fast-forwarded, but the
host does not build, replace its binary or restart, and its ok answer names the commit it still
runs. Anything not proved to be outside those paths rebuilds. The comparison starts at the
binary's own commit, not merely at the clone's `HEAD`, because a failed or skipped update can
already have moved `HEAD`; a source change pulled once is never forgotten. Otherwise it runs
`cargo install --locked --path <clone> --root <tmp>` (the `cargo` beside its own binary, else the
one on `PATH`) with `<tmp>` in its binary's directory, runs the build's `--version` and refuses
one that does not name the pulled head (the old binary stays, the answer is not ok), and renames
the build over its binary — never overwriting it in place, which kills a running binary on
macOS. A skipped update answers `update.result` and keeps running. Otherwise the host answers
`update.result` (ok, the commit it will run, or on failure the commit it still runs, and the
error). When it replaced its binary it then exits with status 75 so its supervisor (systemd
`Restart=on-failure` or launchd
`KeepAlive`) starts the new binary. The CLI waits (20 min) until each host that sent
`host.health` in the last 3 min has refused, or reports in `host.health` the commit it named,
and prints each one's commit. Then it walks its own `PATH` (as the shell that ran it sees it)
for every `agent-fleet` file: when the first one is not the build this host now runs but a later
one is, it prints a WARNING naming both paths and what each one's `--version` says, since every
call through `PATH` runs the earlier copy (#332). `agent-fleet doctor` reports the same as a `path`
finding. Neither ever moves or deletes a file. With no file on `PATH` that is the host's build
(the host has not restarted onto it yet), nothing is claimed. A shadow too old to read the
hub's state cannot report itself: run `doctor` by the installed binary's full path then. Its writers list names `host` only, and
the CLI writes it as `host:<this machine>`, but that is a schema rule, **not access control**:
the hub has one shared token and an actor names itself, so anyone holding the token can still
write it, as any other event. Treat the token as the right to restart the fleet.

**Automatic trigger.** Every 5 minutes a host fetches `origin/main` of its clone. When the commit
its binary was built from is an ancestor of `origin/main`, not equal to it, and the difference
touches `src/`, a root `Cargo.*` file or `build.rs`, it writes `update.requested` with `host`
set to itself, so no other host runs it; it runs like any other request. A target without such a
change is not behind and does not start `behind_since`. It asks once per `origin/main` commit: a
build that failed is not asked for again until `origin/main` moves. It asks nothing while a
request for this host waits, while an update holds
the clone's lock, or when its commit is not an ancestor of `origin/main` (a build from
elsewhere) or unknown. From the first fetch that finds it behind until one finds it is not, its
`host.health` carries `behind_since`; a failed fetch or a held lock leaves it as it was.

The update is hardened:

- **Work in flight.** A spawn execution or handoff running when the build finishes would be cut
  off by the exit, not run again: a spawn is answered `host restarted`; a re-request starts fresh. The host answers `update.result`, then moves
  its run mode from `serving` to `draining` — one explicit state behind the one lock the work
  list lives in, so a guard's registration and the mode change cannot slip apart. No new guard
  is handed out: not to a spawn or handoff, not to a removal task (a worktree retire, the disk
  sweep, the repos' cleans) or a doorbell typing, The restarted process's sweep and
  delivery loop take these up again; a retire refused here waits for its dead-tree sweep. The host waits until the running ones end, then moves to
  `exiting` and exits. It waits at most 10 minutes (under the
  15 at which a spawn request is answered `expired`, so one that arrived as the drain began is
  still fresh for the new process), then tells the root coordinator what was cut off and exits
  anyway, so a hung one cannot keep the old binary running. If the answer could not be
  written, the host still restarts: the new process finds the request unanswered and answers it.
- **Time limits.** `git fetch` 2 min, other git 1 min, `cargo install` 30 min; the process group
  is killed on a timeout and the update answers with the error. No command reads stdin, and git
  never prompts (`GIT_TERMINAL_PROMPT=0` for every command it runs; ssh `BatchMode` for git, unless
  `GIT_SSH_COMMAND`, `GIT_SSH` or the clone's `core.sshCommand` is set).
- **One at a time.** An `flock` in the clone's git dir, taken before the checks and held through
  the pull and build: a second update in the same clone (two hosts on one machine) waits for the
  first (up to 35 minutes), then runs; it is never raced, and a wait that times out answers with
  an error. The timer's fetch does not wait: it skips its turn.
- **Rollback.** The previous binary is kept as `<binary>.prev` (a hard link, else a copy, made
  under a temporary name and renamed into place, so a failed copy leaves the previous rollback
  copy whole); one generation, replaced by each update. If it cannot be kept the update fails
  before the rename.
  To roll back, rename it over the binary and restart the host. The hub on that machine does
  not follow a rollback to an older commit (an old binary refuses a log that holds event types it
  does not know): it keeps running the newer code; restart it by hand to roll it back too, only
  while the log holds no newer event types.
- **Leftovers.** At start a host removes `.agent-fleet-update-<pid>` directories from its
  binary's directory that are older than 45 minutes and whose process is gone (a killed update
  leaves one; a live pid is another host's build in progress).

**The hub follows the binary.** Every 5 seconds the hub looks whether the file it runs from was
replaced (a new device or inode at its path). The same new file must be seen on two polls in a row
(a copy still being written changes it more than once). Then three checks, all of which must pass:

- `<binary> --version` exits 0 and prints `agent-fleet <version> <commit>` (the commit it was
  built from; outside a git checkout it prints no commit, and so cannot be followed);
- the commit is the hub's own or one built on it (`git merge-base --is-ancestor` in the clone the
  hub was built from). An older or unrelated build (a rollback), a commit git does not know, no
  clone to ask, or a hub that does not know its own commit: **not followed**, unknown means no;
- `<binary> hub --check` (the hub's own arguments, plus `--check`) exits 0: it opens the log
  read-only and folds it, and parses the token table, the two things a new hub does before it
  listens that can stop it from starting and leave none (an event this binary cannot read, a
  table line it rejects). Nothing is written, and a missing log is not created.

A replacement that fails any of them is not followed: the hub keeps running and logs why. When
the failure is definite (an older or unrelated build, a log or table the binary cannot read, a
line with no commit) it looks again only when the file is replaced again (restart the hub by
hand to run it anyway). When nothing was proved (the binary or git did not answer in time, git is
missing, a commit it has not fetched) it asks again every minute and logs when the reason
changes. The file is looked at once more after the checks, and if it was replaced meanwhile the
new one is checked instead.
Otherwise it waits for the request it is serving to finish and replaces its process with the new
binary, with the same arguments and environment (`exec`: the same pid, so a supervisor sees no
exit, and a hub started by hand needs none). If the exec fails it exits with status 75, for a
supervisor to start. So a host's self-update brings the hub on the same machine along (the host
replaces the binary and exits; the hub notices within seconds), and so does any other
replacement of the binary, `cargo install` or `cargo build` included. A change to the protocol
that adds a field still needs the hub on the new binary before the hosts that write it: until it
is, it refuses what they write.

**Logs.** The host logs one line when its timer asks itself to update (both commits), and one
when an update ends: built and installed (the new and old commit), already current, skipped
because the pulled commits do not change the binary, or failed with the cause.

**Tools.** The watch tick finds `lsof` at `/usr/sbin/lsof` (where macOS keeps it) or
`/usr/bin/lsof` before falling back to `PATH`: a supervisor's `PATH` (launchd's default) lacks
`/usr/sbin`. At start the host appends each of `/usr/local/bin`, `/usr/bin`, `/bin`, `/usr/sbin`,
`/sbin` that its `PATH` lacks, so every hook it spawns (`ready`, `retire`, the merge gate) finds
`lsof` (#353). Existing entries keep their order.

## The operator's screen

`agent-fleet tui` shows the state live (every 2 s): agents with their CPU, memory, task and branch;
worktrees with unpushed and dirty work and what they run; tasks; findings, with what `proc` says
of each pid a finding names; resources with their holder, queue and rules; and the board's Inbox.
Every action asks first and shows its outcome line.

**Everything the CLI does.** `:` opens a command line that runs the CLI itself: this binary, with
the screen's `--instance`, `--hub`, `--token-file`, `--as`, `--project` and `--host-name`, in the
background. So each action writes the same events, with the same checks and refusals, as the
command typed in a shell. Tab completes commands, agents, tasks, blockers, levels and the
profiles of fleet.toml. A command that only reads (`stats`, `doctor`, `proc`, `ps`, `ui`, `task
ls|show`, `role <agent>`, `api schema`, `help`, `dev ls|clean` without `--execute`
and any `--help`) runs at once; any other asks first. `spawn` runs its `--dry-run` first
and spawns on `y`, following until `spawn.result` as the CLI does. A failure, or an output longer
than one line, opens over the screen; `o` opens the last one again. The services (`hub`, `host`)
and the hooks are refused there. Keys fill the command line from the selected row: role and
handoff for an agent; task add, assign, block, unblock, dep add and rm for a task; kill for a hung
or orphaned process finding (on this host); a capacity rule; spawn; a tell to the coordinator.

**Every instance.** `tui --all` shows every instance `agent-fleet instances` lists on one screen,
each through a context with that instance's data dir, so its own hub URL, token and replica, and
the other flags of the command line. It refuses `--hub`, `--token-file`, `AGENT_FLEET_HOME` and
`AGENT_FLEET_CONFIG_DIR`, which would pin every instance to one hub, data or config dir. Every 2 s
it reads each instance, from its hub or else its replica, as the single screen does. The reads
run side by side and the screen takes each one as it ends, so a hub that is slow or down holds up
neither the keys nor the other instances. Lines under the title name each instance with its
agents, working agents and findings, `replica: …` when it is read off its replica, or `no state`
when it has neither; they wrap so that none is cut off. It starts on the `--instance` it runs
under when that one is listed; `[` and `]` switch, and the tabs then show only that instance,
empty until its own state is read. Every action, answer and `:` command goes to the instance on
screen (its `--instance`); its prompt and outcome start with the instance's name, its output
title names it, and the footer lists `[ ] Instance`. A spawn's dry run keeps its spawn behind `y`
only while its instance is on screen. A worktree is not removed while an agent of any instance
works in it. With one instance listed, `--all` is the single screen. Without `--all`, the screen
is the single instance's, as above.

`f` focuses an agent's pane only from inside its herdr session: a pane id names a pane of one
session.

**Asks.** The Asks tab is the board's Inbox: `a` answers and `A` approves an open question
through `POST /board/answer`, so it needs the shared token, as the board does.

Two actions are local to the machine: removing a worktree no agent works in, and killing the
processes left in one (only those still running there, so a reused pid is never hit).

**Repository hook.** A repository knows what fleet cannot: which database, caches and
simulators a worktree holds, and how its stack stops. If its main checkout has an executable
`.agent-fleet/hook`, removing a worktree runs `.agent-fleet/hook retire <path>` instead of
`git worktree remove`; the hook does the repository's own teardown and exits non-zero to refuse.

**Cleaning worktrees.** `agent-fleet dev ls|clean [--execute] [--repo owner/repo]` reads the
worktrees and local branches of the machine's `[repos]`, of the main checkouts the host reports
in `worktree.state`, and of the checkout it runs in. A branch is finished when its tip is the head
of one of your merged or closed PRs (`pr`), is in the default branch (`in main`), or is in
`origin/<branch>` (`pushed`); an open PR keeps it. Only `pr` retires a worktree, through the
repository hook as above, and the outcome line reports an open PR on its branch as `x` does. A
worktree is kept when it is the main checkout, is locked (the reason first), is the caller's,
holds uncommitted files, or a live agent works in it: its cwd (`agent.usage`) is in it or it was
spawned into it (`spawn.result`). `doctor` uses the same agents for `forgotten`. A lock whose
reason names a pid that is gone (Claude Code's `claude agent <id> (pid N start S)`) is called
stale, with its `git worktree unlock` command; clean never unlocks or forces. Processes whose cwd
is in a worktree clean retires, read live (cwds from `/proc` on Linux, from one `lsof -a -d cwd
-Fpn` elsewhere; when neither answers, every worktree is kept as "processes unknown"), are stopped before it goes: TERM, then KILL after 5 s, each re-read just before its signal so a
pid reused by another process (another start time or cwd) is never hit. `ls` and the dry run list
them, pid and command. A herdr pane, anything under an agent program (`claude`, `codex`, `devin`, `agy`)
and the caller and its ancestors are never stopped; one of them in the worktree keeps it. Without
a hub or replica, no agent is known. `ls` shows each worktree's `dev` slot (`docs/DEV.md`), its
ports and running services; `clean --execute` runs a worktree's `dev down --release` (its
services' process groups stopped, its state and slot freed) before the leftover processes are
stopped and it is retired. `:dev ls` and `:dev clean` run at once from the screen unless they
have `--execute`.

## The board

`agent-fleet ui` opens the hub's page in the default browser, already signed in: the token rides
in the URL fragment, which a browser never sends to a server, and the page keeps it in local
storage and drops it from the address bar. `--url` prints the address without the token;
anyone else opening it pastes the token once. The page refreshes every 3 s. Its first tab is a
tree: each repository, its worktrees with unpushed and dirty work, what they run and their
findings, the agents in them with state, CPU and memory, and the tasks those agents hold with
their blockers; then agents outside a known worktree, and open tasks with no agent up, by project.

## Instances

One machine can run several fleets, one per project or product. `--instance <name>` (or
`AGENT_FLEET_INSTANCE`) picks one; each has its own directory, so its own hub log, token, spool and
replica, and its own config directory, so its own `fleet.toml`, brief and connected repos.
`agent-fleet hub` writes its URL into the instance's directory, and every other command of that
instance finds its hub there, unless `AGENT_FLEET_HUB` says otherwise. An instance whose hub runs
on another machine gets that file by hand: its one line is the hub's URL. Two hubs on one machine
need two `--listen` ports. A host agent serves one instance and one herdr session.
`agent-fleet instances` lists them.

With neither `--instance` nor `AGENT_FLEET_INSTANCE`, a command run in a herdr pane (`HERDR_SESSION`
set) uses the instance named after the session when that instance's directory holds a `hub` file;
otherwise it uses `default`. So the agents of session `web` talk to instance `web` once it has a
hub, with nothing set in their environment.

## Files

Everything of an instance lives in one data directory: `AGENT_FLEET_HOME`, or the platform data
directory (`directories` crate) for the default instance and `instances/<name>` under it for
the others: `hub.db`, `replica.db`, `spool.jsonl`, `spool.rejected.jsonl`, `spool.verdicts.jsonl`, `token`,
`hub-tokens` (the hub's scoped tokens), `hub` (the
hub's URL), and the lock files `spool.lock` and `spool.flush`. `AGENT_FLEET_TOKEN_FILE` and `agent-fleet hub --db` move
the token and the hub database elsewhere.

## Not in v1

Decisions (`decision.*`) and any human channel beyond the Inbox answer, data-defined extension types,
the web board, code-host ingest, a NATS transport, `agent-fleet run`/`kill` process ownership, Windows.
These are v2.
