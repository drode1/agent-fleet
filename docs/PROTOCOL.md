# The fleet protocol: OpenCode V2

The event envelope remains v1; V2 names the OpenCode execution backend, not a new event
schema. See [OpenCode operation](OPENCODE.md) and [migration](MIGRATION-OPENCODE.md).

agent-fleet coordinates agents running in managed OpenCode sessions across machines. It answers
two questions: *what is everyone doing?* and *did my message actually arrive?*

Three rules carry the design:

1. **The protocol is an event schema.** Every fact is a typed event in an append-only log.
   State is a fold over the events (`state = fold(events)`), and every view is a function of the
   state. A new feature is a new event type plus one reducer case.
2. **Messages are doorbells; events are the truth.** A prompt may be accepted without a proven
   turn. The message is an event first (`msg.sent`), and delivery is a second event
   (`msg.delivered`) only after matching input and turn evidence for the current generation.
3. **Humans are authenticated, agents do not speak for them.** An event whose actor is a human
   may only enter through a human-only channel. The one channel is the board's answer route,
   `POST /board/answer`, behind the shared hub token; `POST /events` refuses `actor.kind = human` outright.

## Topology

```
        agent-fleet hub  (one process: SQLite log, reducer, HTTP + SSE, the only sequencer)
           ▲  events / SSE
           │
   agent-fleet host (one per machine and server label) ── OpenCode V2 ──▶ sessions
           ▲
   fleet CLI (agents) ── local spool when the hub is unreachable
```

- **Hub** (`agent-fleet hub`): appends events, folds them, serves `/state` and an SSE feed. It is the
  single sequencer for the task-ownership writes (`task.assigned`, `task.unassigned` and
  `task.state`). It binds a specific
  address (default `127.0.0.1:7710`) and refuses `0.0.0.0` / `::`.
- **Host agent** (`agent-fleet host`): one per machine and OpenCode server label. It reconciles
  session events and history, reports machine load, memory and disk health, keeps a full local replica
  of the log, and delivers doorbells to its agents.
- **CLI** (`agent-fleet …`): what agents use. Ordinary writes go to a local spool when the hub is down
  and replay later. Exclusive writes refuse instead; the task-ownership writes are exclusive.

An unavailable hub degrades visibility and prevents operations requiring authoritative
coordination. Existing work may continue, but exclusive writes cannot be confirmed offline.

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
| presence | `agent.up` | agent, host, kind?, state, pane? — its event ID opens a Fleet generation. In V2 the legacy `pane` field carries an OpenCode session ID; it is not a terminal pane. An older up cannot replace a newer generation. | | host |
| | `agent.state` | agent, state (`idle` `working` `blocked` `done` `unknown`), session? (the `agent.up` id it belongs to) — one naming another session changes nothing; one naming none is folded (older writers) | | host |
| | `agent.seen` | agent, session, state — heartbeat for the current Fleet generation (`session` is the `agent.up` event ID, not the OpenCode session ID); another generation or an agent not up has no effect. | | host |
| | `agent.down` | agent, reason?, session? — one naming another session than the agent's current one changes nothing, so a late down of an older incarnation leaves the new one up; one naming none takes the agent down; one for an agent that is not up changes nothing, so a repeated or late down never releases what was given to the id since | | host |
| | `agent.cleared` | agent — legacy conversation-clear event; earlier terminal writers used it when a conversation ended. V2 delivery is bound to the current OpenCode session and generation. | | host |
| | `agent.renamed` | agent, pane, from?, rule — legacy identity/rename event; `pane` is a wire field, not evidence of a V2 terminal. The fold preserves renames and related role links for older logs. | | agent, host, human |
| | `host.health` | host, disk_free, disk_total, agents, machine?, disk?, repos[]?, claude_untrusted[]?, stats?, commit?, behind_since? — host resource and build information. `claude_untrusted` is a legacy field, not an OpenCode trust check. | | host |
| | `agent.usage` | agent, rss_kb?, cpu_pct?, procs?, cwd?, session? (the `agent.up` id the sample is of; one naming another session changes nothing, one naming none is folded) (each scan) | | host |
| | `agent.role` | agent, level? (`root-coordinator` `domain-lead` `implementation-lead` `implementer`; absent `level` removes the role), lead?, domain?, model_role? (OpenCode model role, independent of level). A role selection carrying `re` is applied only to that current `agent.up` generation | re? = the current agent.up | agent, host |
| machine | `worktree.state` | host, path, repo, branch?, head, unpushed, dirty, dirty_submodules?, files[], last_commit, in_main?, herdr? — worktree state; `herdr` is a legacy wire field and does not prove V2 worktree ownership. | | host |
| | `worktree.gone` | host, path (a `worktree.state` not newer than it does not bring the tree back) | | host |
| | `worktree.retiring` | host, path, by, at, agent? (a retire owns the tree: until `worktree.retire_ended`, a successful `spawn.result` for a spawn that claims `path` or names `agent` is refused, and the host launches no spawn on it; written only by host `host`, which is `by`; `at` is the attempt) | re? = path-retire request | host |
| | `worktree.retire_ended` | host, path, done (true: removed; false: kept), at (the `at` of the `worktree.retiring` it ends: an end of another attempt, or from another host, is refused) | | host |
| | `worktree.path_retire_requested` | host, server, path, decide? — operator request for exactly one canonical absolute path; accepted only with the shared operator token and actor `human:operator` | | human |
| | `worktree.path_retire_result` | host, path, ok, text, attempt? — only the named host answers; success or failure of a started request must name the exact `at` of its linked claim | re = path request | host |
| | `worktree.procs` | host, path, procs, rss_kb, cpu_pct, names[], pids[], orphaned, read_at? (each scan; `procs: 0` once when they end; on macOS the working directories come from the scan's `lsof` read) | | host |
| | `agent.quota` | host, kind, windows[] ({name, used_pct, resets_at?}), plan?, exhausted, read_at (each minute, when anything but `read_at` changes) | | host |
| resource | `resource.taken` | host, resource, pid, cwd?, scope?, since | | host |
| | `resource.waiting` | host, resource, pid, cwd?, scope?, since | | host |
| | `resource.released` | host, resource, pid? (without `pid`: nobody holds or waits) | | host |
| | `resource.limit` | host, name, resources[], max, until? (empty `resources` removes it) | | agent, host |
| safety | `kill.refused` | host, pid, name, reason | | agent, host |
| | `pane.refused` | host, pane, agent, command — legacy terminal-write refusal event retained for older logs. | | agent, host |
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
| spawn | `spawn.requested` | name, agent, host, session, repo, issue?, branch, profile, model_role?, brief, level?, lead?, worktree?, in_place?, replaces?, expect? ({seconds, source}), why | re? (a `spawn.queued`: this is its retry — the request is the entry's `started` close, and one naming a `Left` entry never existed) | agent, host |
| | `spawn.started` | agent, run — the host reserves the request before touching its tree or session; only the host named by the request may write it. After restart, reconcile the deterministic OpenCode session ID, Fleet metadata, agent, directory and permissions, then prove that the stable brief ID belongs to a corresponding turn. An empty session or unrelated execution is not success. If proof remains unavailable past the recovery window, report failure without deleting the session or worktree. | re = the request | host |
| | `spawn.result` | agent, ok, pane?, worktree?, error?, detail? (including `role_fallback`) — folds only from the host the request names, for the agent it names; the spawn table (`spawn_next`) refuses a second answer, except that an ok after `expired` or a failure is a correction to up. Because replica order is not causal, an answer that folds before its request is held, and the held answers apply through the same table, in order, when the request lands | re = the request | host |
| | `spawn.followup` | generation, effect (`role` or `task`), model_role? — conditional sequencer command, not a journal event; on success the hub appends the corresponding ordinary role or assignment with the same ID | re = the request | host |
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
| | `review.verdict` | repo, pr, sha, verdict (`ready`, `changes`), at_head? — a verdict on the PR at that sha by `agent-fleet verdict`, which also posts the `VERDICT:` trail comment; `merge` reads the verdict in the PR lifecycle, never the comment. The lifecycle counts the verdict only when the writer is the reviewer it names for the PR at that sha whose spawn succeeded, a lead or root (the implementer's chain included), or the reviewer spawned for it by a lead or root under the legacy `reviewer` profile rule; the PR's own implementer's is refused — the implementer being the first worker whose READY tell named the PR (leads, roots and the reviewer never bind), moving with the work through a handoff, with each replaced predecessor still an implementer of that same work — kept with why only while nothing accepted stands, so `merge` can name its writer. A `changes` verdict is a veto and is never refused on writer grounds. The newest accepted verdict at the PR's live head decides. The hub reads that head with `gh` as it takes the event and writes `at_head` (true or false) itself, dropping any value the writer sent. When the lookup fails the hub refuses the verdict (409, `hub could not read the PR head: <cause>`); it is absent only on events logged before the field. A verdict at the live head replaces a kept one at another sha, and a verdict the hub saw was not at the live head never does. An unobserved one does not erase a kept verdict at the live head or at the newest READY's sha unless it names the sha of a newer READY. A `changes` at a sha is replaced by a `ready` at that sha only from the same writer. The writer is whoever the hub token authenticates — the hub does not authenticate per agent, so in an OpenCode session `agent-fleet verdict` pins the session's agent and refuses a disagreeing `--as` | | agent |
| | `review.posted` | repo, pr, sha, findings — the independent reviewer's durable report evidence, written by `agent-fleet review-posted` after its PR comment and before its task closes. The PR lifecycle counts it only from the reviewer it names for the PR at that sha, and only once that reviewer spawn has answered ok; because replica order is not causal, the fold keeps a post that arrives before that proof and promotes it when the proof lands; `review-posted` then says the post is pending until the spawn result lands and exits 0, and exits non-zero only when the post does not count. A fresh READY starts a new attempt, which a prior attempt's post cannot satisfy. The comment remains the human-readable trail. The writer is whoever the hub token authenticates — the hub does not authenticate per agent, so in an OpenCode session the command pins the session's agent and refuses a disagreeing `--as` | | agent |
| | `agent.unmanaged` | host, pid, program?, cwd?, since? — no `program` clears the report; only `host:<host>` may write or clear it | | host |
| | `proc.orphaned` | host, pid, cwd?, why?, since?, started? — one proof state keyed `<host>:<pid>`, with `started` the process-attempt id and `since` that attempt's first proof. A positive proof without `started` folds nothing; `stray in a live worktree` is the report-only state, every other proof the `Orphan` state. No `why` is the scan's clear: it touches no keep, nor the service state of its own attempt, and, for this or a newer attempt, leaves an `Unproved` tombstone even with no record yet, so a proof it superseded, folded late, is refused. While a keep stands, a proof of any attempt of that pid is refused. Only `host:<host>` may write or clear it. A write of an older process attempt, or a stale write of the same attempt, is refused. The recorded proof is diagnostic in V2 and does not authorize automatic process termination | | host |
| | `proc.service` | host, pid, unit?, started? — a process a service manager runs, reported only for pids an orphan proof would otherwise hold: a systemd `*.service` cgroup member (a `*.scope` — a login session, a pane — a slice or the root is never one, and whatever the scan's own unit is exempts nothing), or a `launchctl list` job (not `application.*`, not `agent-fleet.*`); service-managed is intentional, never an orphan. It is another state of the same `<host>:<pid>` proof record; a positive report without `started` folds nothing. No `unit` clears the service state; folded only from the host actor it names (`host:<host>`) | | host |
| | `proc.kept` | host, pid, agent, why, until?, started, cwd? — the owning agent (or its lead, via `agent-fleet keep`) declares the process intentional, another state of the same `<host>:<pid>` proof record; `cwd` is where it ran, so a descendant inside that tree started after it is covered too. For a process no worktree owns, `agent` is `--for` or the caller, written by the named agent itself, a domain-lead or the root-coordinator. Wherever the writer's session is, the fold accepts it only while writer and owner are agents the hub knows up and the writer is the owner, in its lead chain, a domain-lead or the root-coordinator. A re-keep replaces, and an `until` already past folds nothing. A keep is never refused as stale against a scan written on the host's clock | | agent |
| | `proc.unkept` | host, pid, started — the host's scan ends the keep of that process attempt because the process is gone or a zombie. Another start on the kept pid is no end (a stepped wall clock moves a Linux start): a reused pid stays kept, failing closed, until its process exits too. Only `host:<host>` may write it, and a start that does not name the standing keep's attempt folds nothing | | host |
| | `proc.hog` | host, pgid, procs, pids[]?, cpu_pct?, chain[], started?, since?, stopped?, stopped_at? — process-group observation; V2 reports high CPU for diagnosis and does not automatically stop the group. Stopped fields are retained for older records. Folded only from the named host. | | host |
| | `proc.hung` | host, pid, pids[]?, agent?, command?, started?, evidence?, since?, checked?, notice? — the topmost hung process an agent started and the hung ones under it (the watch tick, every 2 min); no `evidence` clears the report. `notice` is `{state: untold}`, `owner_told` or `escalated` (with `at`) and only moves forward; no `notice` keeps the stored one (no writer sets it yet; a binary without the field drops a record that carries it, so every reader upgrades before the first writer does). A report naming another `started` starts a new episode; a clear whose `started` is older than the stored one is refused, and one with no `started` clears whatever stands; folded only from the host actor it names (`host:<host>`) | | host |
| | `proc.detached` | host, pid, agent, cmd?, started?, sid? (the job's own session, Linux: `run --detach` starts it with `setsid`, so sid == pid; kept in `State.job_sessions` past the record's clear, until the agent's `agent.down` or the host's clear with `sid`, sent once no live process holds that session and its number may be reused, or its pid already leads a process newer than the job; neither clear judges a job started after the host's process-table read; a clear with `sid` ends the session and leaves the group records alone; the same agent's later leader record, `sid == pid` and started after the session's job, takes its reused session over; another agent's record never moves a session, as its `started` is its own claim: only the host's end clear does, handing the session to the group record at that pid when it started after the ended session, #477) — a `run --detach` process group: `pid` is the leader's, which is also the group id, `agent` the recorded owner; the historical automatic-stop behavior is not a V2 session-safety guarantee, `started` pins the leader against pid reuse; folded only from the agent it names, with `started`; no `started` clears the record, only from the host actor it names (`host:<host>`) — the leader is gone or its pid was reused | | agent, host |
| | `agent.stuck` | agent, cause?, detail, until?, session? — no `cause` clears the record. One for an agent that is not up, naming another session than the agent's current one (#477), or a `cause` written before the agent last started working, is dropped | | host |
| | `agent.signal` | agent, program, signal, detail? — a stop kind (`rate_limit`, `quota`, `error`, `account`, `permission`, `question`, `context_full`, `compacting`) stops the agent; `compacted` ends a `compacting` stop only; `idle` and OpenCode `retry` change nothing; `prompt`, `turn_end`, `resumed` and other unmapped ones end the stop. Dropped: of an agent that is not up, written before the current incarnation's `agent.up`, or for OpenCode without the current generation in `re` | OpenCode: the current `agent.up` | agent, host |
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

Ownership is tied to a live implementer or implementation-lead session, not to a session that has
already gone: an `agent.down` moves that owner's open tasks to `orphaned` in the fold and
resolves the blockers open on those tasks. A domain-lead or root-coordinator task survives `agent.down`,
because that role survives the restart and its holder comes back under the same id. An explicit
retire is different: a `retire.result` of `retired`, `stashed` or `gone` releases the owner's open
tasks and drops its process keeps whatever level it holds; `kept`, `refused` and `expired` release
nothing. A request is `requested` until its one answer closes it with that outcome. It pins the
agent's life (the `agent.up` that began it; a re-up of the same life keeps it) at the moment it was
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
name or a session. A role can be declared before the agent's first `agent.up`, survives the agent
going down and coming back, and only an `agent.role` without `level` removes it. An agent's
reports (`agent-fleet role`, and what keeps a lead from being idle) are only those that are up.

Historical `agent.quota` rows remain readable, keyed by host and program/account kind.
The fold keeps the freshest `read_at`, distinguishes an active exhausted window or fresh
exhausted flag from a stale report, and keeps `exhausted_since` for the current outage.
A legacy quota record is not evidence of V2 session credentials or availability.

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
  task list, no task moves and the tell says so. The replaced agent's session is interrupted and archived only when its replacement's start is verified and every task moved, so review tells and FIX requests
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

The hub authenticates tokens, not an operating-system process or an individual agent. A host
actor may report only the host-scoped facts permitted by the event rules; agent identity and
generation checks constrain the fold but are not OS-user isolation. Protect hub tokens and the
OpenCode password file from other users. The password is used for HTTP and SSE Basic
authentication and must not appear in URLs, prompts, metadata or agent environments. A process
report is diagnostic, not authorization to signal a process. Sessions under one OS account share
that account's authority; do not use them as a security boundary.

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
process-attempt state — orphan or report-only scan proof, keep or service claim, or the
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
| `delivered` | the `agent.down` of the agent rung not merely a missing inventory entry, or its `agent.cleared` | `delivered` (`rings` 0: no recipient has had one) |
| `sent`, `delivered` | a `TELL-DIGEST` naming it | `digested` (`digest`) |
| `sent`, `delivered`, `digested` | the recipient's `msg.read`, of it or of its digest | `read` (`by`, `at`) |
| `sent`, `delivered`, `digested` | a `DEADLETTER` naming it or its digest | `dead-lettered` (`letter`, `at`) |

A `msg.delivered` counts only from the recipient's host and for the current recipient (none while
its role is vacant). One whose `session` is not the recipient's current `agent.up` (an older one, or the recipient is
down) is refused; a session changed in place (`/clear`) opens a new `agent.up`. A digest closing
a digest does not take it. `read`, `dead-lettered` and `dropped`
are final and kept 24 h.

## Doorbells

A `msg.sent` is durable mail, not proof that an agent saw it. The host delivers to the
current session and Fleet generation with a synthetic input. It saves the intent to
`unseen-rings.json` before sending; its stable message ID identifies the mail, delivery cycle,
session and generation. HTTP acceptance or an execution-started notification alone does not
prove delivery. The host records `msg.delivered` only after finding the matching user/synthetic
input and corresponding turn boundaries in persisted history. A neighbouring turn, an incomplete
earlier turn, a cancelled input or evidence for another generation cannot satisfy that proof.

Accepted-but-uncertain and cancelled sends are reconciled, not blindly repeated, including
after a restart: deleting the intent file to force a retry can duplicate work. A definite
NotTaken can be retried after 60 seconds only after checking the identity again; event-driven
reconciliation is coalesced at 500 ms. Conflicts and unknown outcomes require reconciliation.

### Read and retransmit

Delivery is not reading. The recipient's `agent-fleet read` records the acknowledgement.
Unread mail is re-rung with backoff of 5, 10, 20, 40 and 60 minutes, up to six retries,
with stable deduplication. Escalation and digest rules remain based on the durable mail and
read events, not a visual indication or an accepted prompt.

## Presence

A host connects one Fleet server label to an OpenCode server. It uses `--opencode-url`,
then `OPENCODE_SERVER_URL`, or discovers a URL through `opencode-cli api GET /api/info`;
`--opencode-cli` selects the discovery executable. Password-protected servers use the
private mode-0600 file named by `AGENT_FLEET_OPENCODE_PASSWORD_FILE`, with Basic user
`opencode` for HTTP and SSE. Use loopback HTTP or HTTPS, and restart the host after changing
the password. Do not place credentials in the URL or agent-accessible metadata.

The host associates each Fleet agent with an OpenCode server, session and current `agent.up`
generation. The legacy event field `agent.up.data.pane` carries the OpenCode session ID; it
does not name a terminal. A later generation supersedes an older one. A missing item in a
partial inventory, an unreachable server or a stream disconnect is not proof of absence.
Only explicit absence or verified archival establishes down; destructive cleanup additionally
requires the hub to confirm down for the same generation.

The host persists a history cursor for each (server, session ID). No cursor and sequence zero
are distinct. `GET /api/event` is a wake-up, not authoritative history: after reconnect, the
host reconciles durable history, inbox, permission requests and forms, and periodically
reconciles at least every 30 seconds even without events. A `log.synced` counter without the
persisted payload is not delivery or compaction evidence and must not advance proof. History
requests and headers have bounded timeouts; the live stream has no overall request timeout,
and frames are bounded to 16 MiB. A replica is not a substitute for a reachable authority when
an exclusive decision is required.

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
  in `uptime_s`), and the last vitals: memory, CPU, rings and failed rings, OpenCode errors (the historical wire counter may be named `herdr_errors`),
  events spooled or not written at all. Machine load, memory, disk free space and the cached
  breakdown are in `host.health` itself; `agent-fleet ps` prints a HOSTS section with them and
  their pressure reasons, the board and TUI mark a host over a default limit red, and
  `agent-fleet doctor` reports a live host currently over one.
- **Hub.** Uptime, memory, CPU, log size, followers, the time each recent `POST /events`
  spent in the hub (lock wait included), and posts by outcome (accepted, duplicate, 400, 409…).

`agent-fleet bench` runs a throwaway hub in-process and measures it with the same client the CLI
uses: post latency alone and under contention, throughput, how far a follower lags a writer,
and whether racing claims stay exclusive. It measures the hub and the client, not the OpenCode server or
the agents.

## Watching the machine

Host health and process scans report load, memory, disk, worktrees and suspicious processes.
`agent-fleet ps`, `agent-fleet doctor` and the TUI present these as observations. A PID,
working directory or old process proof cannot establish ownership of an OpenCode session in a
shared server. A busy, unreadable or uncertain worktree must be kept and investigated; absence
of an observation does not prove that a process or session is gone.

## Stuck causes

The host may report `agent.stuck` with the current generation and a cause, and clear it when
the evidence no longer holds. Signals such as quota, permission, error or account state can
explain why progress stopped; a server failure, missing history or ambiguous ownership must not
be turned into a false down. The host can tell the agent or escalate to its lead; it does not
answer permission requests or resolve a human decision on the agent's behalf.

## Idle agents

Idle policy is based on Fleet activity, ownership, reporting relationships and configured
thresholds, not on a terminal screen. A completed task or `MERGED` report is not by itself
permission to remove uncommitted or unpushed work. A new tell can cancel a pending idle
decision. Root coordinators and domain leads are not automatically retired, and an agent with
live reports is not retired as idle. A `DONE` alone does not prove the whole job is finished;
the lead may receive an `IDLE` notice. The `[idle] exempt` names apply fleet-wide.

An agent outside the root coordinator's lead tree is unmanaged: unsolicited fleet-wide
notifications and automatic retirement do not apply to it. A specifically addressed tell can
still be delivered. Any retirement must pass the current session and worktree safety checks.

### Addressed worktree retirement

`agent-fleet retire --worktree <path>` asks the live host to retire exactly that path. It does
not create a second host or write as one. The hub accepts a request only with the shared operator
token and records the authenticated operator without impersonating an agent. The host writes a `worktree.retiring`
with `re` naming the request before any effect. Under the hub lock, only one request can move
from Requested to Running and acquire a canonical path. The matching result ends it; a Running
request left by a crash is never executed again. An unknown outcome requires inspection, not a
blind retry. Requests older than 15 minutes, unreachable hubs, old hosts and old hubs fail closed.
A marker alone is insufficient: a successful fresh, non-borrowed, non-in-place spawn must name
the same canonical path and the marker's agent. The CLI selects the creating server from that
proof and refuses an ambiguous server. The host rechecks the attempt, session locations,
processes, uncommitted changes and unpushed work. It does not stop processes, run repository
retire hooks, remove neighbouring trees, or release an agent's tasks for a path request.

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
- **Escalation.** A stop requiring a human decision can be surfaced to the root coordinator
  through an ask; it must be supported by current session or Fleet evidence. Do not infer
  a permission, account or quota state from an old terminal dialog.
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

The host synchronizes its replica and spool, reconciles OpenCode sessions and messages, and
runs configured health, idle and slow-work checks. A `sweep.requested` asks the targeted
host to perform its disk sweep and return a `sweep.result` with what was kept or removed and
why. Repository cleanup must honor its configured gates and worktree safety proofs. Unknown
ownership, live sessions, processes, uncommitted or unpushed work are reasons to keep a tree,
not to assume it is disposable.

## Signals

The OpenCode server plugin supplies session events to Fleet. It invokes
`agent-fleet --instance <instance> signal --session <id> --agent <id> --server <label>`
with a JSON object on standard input containing `signal` and optional `detail` and
`source_id`. The command resolves the current Fleet generation, and the fold rejects a
signal for a different incarnation. A source ID allows duplicate notifications to be
recognized. Signals include turn, prompt, compaction, permission and retry activity; consult
the `agent.signal` event rules above for which ones change stopped state. A signal is not a
replacement for durable history or proof that a particular input began a turn.

## Killing processes

V2 process findings are diagnostic. Neither a high-CPU group nor a suspected orphan proves
that the shared OpenCode server or another process may be terminated. Inspect processes and
their owners without stopping them; resolve an ambiguous finding with the operator. Session
interrupt and archive are distinct, narrowly addressed OpenCode operations and are not OS
process termination.

## Spawning

A `spawn.requested` is handled by the host for its server label and connected repository.
The host reads executable configuration from the connected checkout or machine configuration,
not from the request. Profile and routing settings select the worker, and host pins and caps
remain scheduling constraints. A fresh spawn creates a Git worktree and an ownership marker;
a borrowed worktree or `--in-place` checkout is not owned for cleanup. The ready hook runs
only for a fresh worktree under the repository's trust rules. Do not delete an existing tree or
branch merely because a spawn needs its name.

The host derives a stable `ses_` session ID from the spawn ULID and uses the stable
`msg_fleet-brief-<spawn>` input ID. It records `spawn.started` before beginning work. On a create conflict
or after a restart it reconciles that same session, directory, agent, permissions and Fleet
metadata rather than creating a second one. It replaces the session environment once with the
complete profile environment and Fleet identity, including the host's absolute machine
configuration directory when configured. `unset_env` and `browser = false` are
refused because V2 cannot guarantee their requested semantics. Permission rules pass through;
they do not by themselves isolate browser or shell access.

Model-role precedence is explicit `--role`, profile role, the Fleet level's `[roles]`
entry, the Roles plugin's `agentRoles` from `GET /api/config`, then `profile.model`.
The host selects the role with `POST /api/rpc/roles.settings/select?location[directory]=<dir>`
using the session ID and role, and verifies the response and current session model before the
brief. Cold plugin dispatch (`rpc.unavailable`) and catalog (`no_model`) rejections
may be retried before the selection runs. A busy session is waited on for up to 30 seconds
and retried once; an uncertain outcome is reconciled, never blindly retried.
If a named selection cannot be confirmed, the configured fallback model is used and
`role_fallback` is recorded in the result; without a fallback the launch fails. The host
must prove the brief's matching turn, not merely an accepted request, before success.

`agent-fleet coordinator` prints the coordinator prompt. `agent-fleet coordinator opencode`
requests a managed root-coordinator via this same spawn path: it accepts a profile, model role,
repository and user task. A root-coordinator has no reporting lead; the requester is not its lead. Specify `--repo` when several repositories are connected. It uses
the standard coordinator prompt and does not start a nested terminal. Rotation and handoff
use the same proven-session completion path: recheck both generations, transfer only eligible
open tasks against their current assignments, and interrupt and archive the predecessor only
after every transfer succeeds. A partial or uncertain transfer is reported to the lead and
leaves the predecessor open.

For an OpenCode spawn the host finishes each initial role and ordinary task assignment via
`spawn.followup` (`re` is the spawn request; data names the current `agent.up` generation and
the effect, `role` or `task`). The hub checks the confirmed result, exact live incarnation and
events since the request under its sequencer lock. A later role declaration or removal, task
assignment, release or state change prevents that effect from being replayed. The two effects
are independent; a replacement's tasks still use handoff. The hub writes the corresponding
ordinary `agent.role` or `task.assigned` with the command's ID, not the command itself, so
existing journal readers keep their semantics and retrying that ID is a duplicate. An agent
that has not yet published `agent.up` is not an error: the host retries after presence arrives.
The host never spools a followup when the hub cannot decide it. Upgrade the hub before the host: an older hub rejects this command rather than performing an unguarded write.

### Reviewer at READY

A profile's `review` selects an independent reviewer profile. A READY naming a PR and full
commit SHA becomes durable review evidence. The host checks that the PR remains open, creates
a reviewer spawn and a deterministic review task, and avoids duplicate attempts. A new SHA
starts a new attempt; an attempt that ended may be re-requested at the same SHA. A reviewer
cannot be the implementer or any replaced predecessor. Reordered READY, spawn and result events
are reconciled, not assumed causal.

A reviewer may borrow the author's worktree only when it actually contains the PR at the
expected commit, including a verified initialized submodule, and the reviewer is not pinned
elsewhere. Otherwise it uses a fresh worktree on an eligible host. The borrowed tree remains
the author's; retiring the reviewer must not remove it. The reviewer checks the commit, does not
modify a borrowed tree, posts its report and writes `review.posted` before closing its task.
The lead or an independent reviewer supplies the deciding verdict. The merge gate consumes
the PR lifecycle's accepted verdict and independent review evidence, not a comment alone.

The host reads the review profile and optional `review_brief` from the connected checkout's
base branch; if the working configuration does not know that profile, it cannot start the
reviewer. It names the attempt from the reviewer prefix, PR and abbreviated SHA, adding a
suffix for a subsequent same-SHA attempt. A failed PR lookup delays the decision; a PR
already closed or merged no longer owes a review. The request, review task and assignment are
separate durable writes: a missing task or assignment is retried without creating a second
reviewer. A host pin is strict, and a host without the required repository cannot accept it.

A borrowed submodule must be an initialized gitlink inside the author's worktree at the PR
commit, with the expected repository URL; otherwise the reviewer needs a fresh worktree.
Before review the borrowed form verifies HEAD matches the requested SHA. A mismatch is reported
as blocked, not reviewed. The fresh form fetches the PR head, reviews the specified commit,
and restores its branch and submodules afterward. The reviewer builds or tests only a clean
checkout, posts one review report, records `review.posted`, closes its review task and tells
the lead. A custom brief may use `@@TREE@@` for the appropriate worktree instructions; a
fresh-tree brief lacking it receives those instructions ahead of its own text. A borrowed
reviewer's open spawn and session hold the author's tree against retirement.

### Browser tools

Session permissions are passed to OpenCode, but Fleet cannot guarantee that
`browser = false` blocks every browser or MCP tool. Such a profile is refused rather than
silently weakening the restriction. Only use `browser = true` when that access is acceptable.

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
   `agent.down` the fold counts after explicit session absence or verified archival), its
   host's `host.health` is silent past the same window, its worker's host has no live
   `host.health` with which it could still write the spawn, or its task is terminal;
   when no reviewer spawn exists yet and no host may take its reviewer, merge computes the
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

`agent-fleet tui` displays Fleet agents, tasks, asks, host health and process findings.
Use its current help for available actions. Open a session through its displayed OpenCode/Rune
link rather than a terminal-pane focus operation. Process findings are for inspection; the TUI
does not authorize killing a shared server or processes in a worktree. Board answers and
approvals are explicit authenticated human actions.

## The board

`agent-fleet ui` opens the hub's page in the default browser, already signed in: the token rides
in the URL fragment, which a browser never sends to a server, and the page keeps it in local
storage and drops it from the address bar. `--url` prints the address without the token;
anyone else opening it pastes the token once. The page refreshes every 3 s. Its first tab is a
tree: each repository, its worktrees with unpushed and dirty work, what they run and their
findings, the agents in them with state, CPU and memory, and the tasks those agents hold with
their blockers; then agents outside a known worktree, and open tasks with no agent up, by project.

## Instances

A machine can host several fleets. Select one with `--instance <name>` or
`AGENT_FLEET_INSTANCE`, and explicitly configure each host's server label and OpenCode
endpoint. Each host locks its data directory, and its replica pins the endpoint for the
host/server/instance. Before changing endpoints, reconcile every active V2 session, including
archived sessions, against the new inventory. A different endpoint with missing metadata is
refused. The API has no persistent server UUID, so changing databases behind the same URL
cannot be detected reliably and must not be done silently.

For an existing installation follow [migration and rollback](MIGRATION-OPENCODE.md): stop the
old host first, back up configuration and data, verify the newer log is readable by the
intended binary, and reconcile before takeover. `--takeover` acknowledges old live
generations; it does not stop the old host or prove that its work is safe to discard.

## Files

Everything of an instance lives in one data directory: `AGENT_FLEET_HOME`, or the platform data
directory (`directories` crate) for the default instance and `instances/<name>` under it for
the others: `hub.db`, `replica.db`, `spool.jsonl`, `spool.rejected.jsonl`, `spool.verdicts.jsonl`, `token`,
`hub-tokens` (the hub's scoped tokens), `hub` (the
hub's URL), and the lock files `spool.lock` and `spool.flush`. `AGENT_FLEET_TOKEN_FILE` and `agent-fleet hub --db` move
the token and the hub database elsewhere.

## Compatibility boundaries

The event schema remains v1 while the execution backend is V2. Historical fields such as
`pane`, `session`, and `worktree.state.herdr` remain wire-compatible; they are not evidence
of a terminal pane or permission to kill a process. Upgrade the hub before hosts that write new
commands or events, and never overwrite a newer log with an older binary.
