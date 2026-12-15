# Contributing

Issues and pull requests are welcome. For a large change, open an issue first so we can agree on
the shape before you write it.

## Set up

You need stable Rust. To run the fleet itself you also need the tools in the guide's
[Prerequisites](docs/GUIDE.md#prerequisites); the default tests do not need a live OpenCode server, `gh` or a running hub.

```sh
git clone https://github.com/kirmalyshev/agent-fleet
cd agent-fleet
cargo build
```

## Build, test, lint

Run all three before every commit. CI runs all three on Linux, and clippy and tests on macOS.

```sh
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test
```

Each worktree builds into its own `target/` (cargo's default; retire removes it with the tree).
Never point two worktrees at one target dir (`build.target-dir`, `CARGO_TARGET_DIR`): the test
binary's name does not depend on the checkout and cargo judges it fresh by source mtimes, so
one tree's `cargo test` or clippy can run on another tree's build and report its result (#590).
A full `cargo test` then fails in `this_test_binary_was_built_from_this_tree`; a filtered run, a
`--test` target and clippy are not caught, so the rule is the fix and the test only a tripwire.
A fleet spawn gets this from `.agent-fleet/ready.sh` (`target-dir = "target"` in the tree's
`.cargo/config.toml`, which also keeps it small); `CARGO_TARGET_DIR` in the environment still wins.

Try a change against a throwaway fleet, never against one you depend on. `./dev` gives each
worktree its own, from `.agent-fleet/dev.toml` (details in [docs/DEV.md](docs/DEV.md#this-repositorys-own-devtoml)):

```sh
./dev up hub                          # builds this checkout, starts a hub on this worktree's port
set -a; eval "$(./dev env)"; set +a   # this shell's agent-fleet talks to it
./dev up host                         # optional, set OPENCODE_SERVER_URL to an isolated V2 server first
./dev down --release                  # stops them and deletes the throwaway data
```

Use `./dev down` only for this worktree's explicitly configured throwaway services. Do not
configure the shared OpenCode server or another session as a dev service. Process findings and
hog reports are diagnostic; they do not authorize stopping processes or the shared server.

## Worktrees

`./dev <cmd>` is `agent-fleet dev <cmd>`, built from your checkout, with `ls` and `clean` limited
to this repository (see the guide's [Clean up worktrees](docs/GUIDE.md#clean-up-worktrees);
`agent-fleet dev ls|clean` covers every connected repository). `./dev ls` lists its worktrees:
branch, PR, commits not in `origin/main`, uncommitted files, and what `clean` would do.
`./dev agents` and `./dev prs` show the agents in this repository and your open PRs with their
health.
`./dev clean` shows candidates and processes without stopping them. `--execute` requests
individual worktree removal from the owning host and keeps trees with services or processes;
it skips branch cleanup when any host response is unconfirmed. It needs `gh` for PR states.

## Code map

One crate, one binary. `docs/PROTOCOL.md` is the spec, `schema/` the generated JSON Schema.

| File | What |
|---|---|
| `src/main.rs` | The CLI. |
| `src/event.rs` | The envelope, the event types, strict validation, `api schema`. |
| `src/state.rs` | The pure reducer: `state = fold(events)`. |
| `src/pr_lifecycle.rs` | The canonical per-PR lifecycle and its transition table: READY evidence, independent review, verdict, merge, terminal end. |
| `src/proof.rs` | The process-attempt proof state machine: orphan proof, report-only visibility, keep and service claims, and process ownership history. |
| `src/store.rs` | The append-only SQLite log. |
| `src/tell.rs` | A tell's two state machines: in the fold, and on its recipient's host. |
| `src/hub.rs` | The hub: sequencer, HTTP, SSE, tokens, following a replaced binary. |
| `src/client.rs` | Hub client, spool, SSE follower, data directories. |
| `src/opencode.rs` | OpenCode V2 client, session identity, delivery evidence and Roles RPC. |
| `src/opencode_fake.rs` | Isolated V2 test server. |
| `src/host.rs` | The host agent: OpenCode presence, replica, doorbells. |
| `src/pane.rs` | The host's state of each managed session, its transition table, and the one ordered writer. |
| `src/presence.rs` | An agent's presence (up or away) and its transition table, and its incarnation's `Life` (the one liveness answer callers match on). |
| `src/scan.rs` | Processes and worktrees on this machine. |
| `src/broadcast.rs` | `broadcast`: audience resolution, the role gate, the forward to a lead, the same-text loop guard, lock-grant notices. |
| `src/hog.rs` | Process-group CPU hogs: sampling and diagnostic reporting; no automatic process stop. |
| `src/watch.rs` | The watch tick: classifies agent-started processes as working, waiting, idle, hung or orphan. |
| `src/adopt.rs` | `adopt`: re-register a live OpenCode session as a named agent (pure plan check; the host's tick that registers it). |
| `src/idle.rs` | `[idle]`: rings a lead about an idle, held or hand-started agent; retires a finished one. |
| `src/slow.rs` | `[slow]`: rings `SLOW` when an open task outlives its expected duration. |
| `src/chores.rs` | `[chores]`: nudges for a stuck agent, the spawn queue, the sweep command. |
| `src/stuck.rs` | Why a stuck agent is stuck, from session activity, and the once-per-episode actions. |
| `src/stall.rs` | One up agent's folded stall push/escalation ladder (`Classified -> Pushed -> Escalated`) and never-started lifecycle (`Waiting -> QuotaTold | RequesterTold | LeadTold -> Reported`, or `Started`), keyed by full agent id and session. |
| `src/cache.rs` | Legacy agent-named cache dirs under `~/.cache`: spawn-proof attribution, sizing and removal only when no process has one open. |
| `src/sweep.rs` | Disk cleanup inside the host: extra worktrees attributed per agent (`agent-trees.json` — a cwd sighting, or a linked tree named for the agent alone and made while it was up, which gets the spawn marker), the reap at retire, the orphan sweep under disk pressure and daily, per-agent cargo targets, stale `*-target` caches under disk pressure (`[sweep]`), a connected repo's own `[sweep] clean` from its committed fleet.toml, the retire of a dead agent's own worktree (`[sweep] dead_tree_after`), `uv cache prune`, and the floor pass (#577): under the disk floor, regenerable data goes oldest first with no grace, and one decision card names what is left. |
| `src/tree.rs` | A worktree's ownership as one explicit state: `Tree`, the transition table `next` (refuses unlisted moves and late results), pure. The host's dead-tree retire and `dev clean` consult it. |
| `src/tmpdir.rs` | The per-agent scratch dir outside any checkout (`<cache dir>/agent-fleet/tmp/<session>/<name>`): TMPDIR export line, removal, size. |
| `src/transcripts.rs` | Claude Code transcript leftovers (`[retire] transcripts`): path-to-folder-name encoding, config-dir resolution, the folders a retire takes and the sweep's dead-folder pass. |
| `src/signal.rs` | `hook signal`: harness hook events become `agent.signal`; `log` writes another hook's event as the hooked agent. |
| `src/quota.rs` | Each agent program's usage quota and `hook statusline`. |
| `src/queued.rs` | Spawns refused for host load or disk: the host's retries of `spawn.queued`. |
| `src/spawn.rs` | `fleet.toml` routing, briefs, the host's spawn executor. |
| `src/setup.rs` | `init` and `repo add`, `ls`, `rm`: the machine's `fleet.toml`, brief, coordinator and connected repos; `coordinator` prints the layered prompt; `coordinator opencode` routes a managed root-coordinator spawn. |
| `agents/coordinator.md` | The generic coordinator agent `init` installs. Public: no project, host or person names. |
| `src/dev.rs` | `agent-fleet dev`: per-worktree slots and services from `.agent-fleet/dev.toml`. |
| `src/kill.rs` | Legacy process guard and `limited` timed-command support; V2 process diagnostics do not authorize automatic stopping. |
| `src/idle_state.rs` | One up agent's idle episode: the ring (quiet / idle / held n), asked-once, unmanaged; its transition table and old wire shape |
| `src/retire_state.rs` | One `retire.requested` and its one outcome: the states, the only move, which outcomes mean retired. |
| `src/review.rs` | A profile's `review`: the reviewer the host spawns at a worker's `READY`. |
| `src/rotate.rs` | `coordinator rotate`: the handover, generation checks and proven replacement OpenCode session. |
| `src/run_mode.rs` | The host's run mode (serving, draining for a replaced binary, exiting): the states, the one transition table, and the work-in-flight list behind the same lock. |
| `src/tick.rs` | `coordinator tick`: the scheduler-run host/quota snapshot, probes, PR collection and change-only coordinator wake. |
| `src/merge.rs` | `agent-fleet merge`: the approved-sha merge, its gate or required checks, and the host's side of `merge.requested`. |
| `src/doctor.rs` | Findings read off the state. |
| `src/worktree.rs` | `dev ls` and `dev clean`: every connected repo's worktrees and finished branches. |
| `src/prs.rs` | `dev agents` and `dev prs`: open PRs, their health, and the agents on them. |
| `src/orphanpr.rs` | Open PRs no live agent owns, read off `gh`. |
| `src/update.rs` | `self-update`: the host pulls its clone, rebuilds and restarts. |
| `src/ui.rs`, `src/board.html` | Text views and the browser board. |
| `src/tui.rs` | The operator's screen. |
| `src/stats.rs`, `src/bench.rs` | Metrics read off the log, and the hub load test. |
| `src/scorecard.rs` | `stats`: the per-profile scorecard (speed, quality, predictability), pure over the event log. |
| `build.rs` | Embeds the commit the binary is built from. |
| `tests/` | Tests that run the built binary, the README diagram check, and the [state machine example](docs/STATE-MACHINES.md). |
| `docs/images/` | Screenshots, and the README's animated diagrams: `diagrams.html` is their source, `uv run docs/images/render-diagrams.py` re-renders the GIFs. |

## Conventions

- **A new event type** is a variant in `src/event.rs` (`Known`, `type_name`, `writers`), a case
  in `State::apply` (`src/state.rs`), a row in `docs/PROTOCOL.md`, and a regenerated schema:
  `cargo run -q -- api schema > schema/agent-fleet.schema.json`. The schema test fails until the
  last step is done.
- **The reducer is pure**: no I/O, no clock. Test it by folding events.
- **Tests live next to the code** they cover, in a `#[cfg(test)]` module. Tests that need the
  built binary, and standalone examples, go in `tests/`. Use temp directories, never a real data or config directory.
- **Docs change in the same commit as the code.** `docs/PROTOCOL.md` describes what the code
  does; a behaviour change without its PROTOCOL.md change is not done. If a command's `--help`
  changes, update the command table in
  [docs/GUIDE.md](docs/GUIDE.md#commands) from `agent-fleet --help`.
- **This repo is public.** No hostnames, user names, home paths, tokens, or private project names
  in code, docs, tests, commit messages or PR text. Use `owner/repo`, `/path/to/checkout`,
  `laptop`, `/Users/you`.

## Pull requests

Branch from `main` and open the PR against `main`. Keep it to one change. To catch up with
`main`, merge it into your branch. The PR body states:

- **What changed and why**, and the issue it closes.
- **Checks run**, with their results (`cargo fmt --check`, `clippy`, `cargo test`, any manual
  run).
- **What you did not verify**, for example macOS when you tested on Linux, or a multi-machine
  setup.

## CI

`.github/workflows/rust.yml` runs on every push to `main` and every PR against it. On Linux it
checks formatting, runs clippy with warnings as errors, builds and tests; on macOS it runs
clippy and tests on the Intel macOS runner image, with each of those steps bounded at fifteen
minutes and the whole job bounded at twenty-five. The macOS leg has no separate build step because
`cargo test` already compiles the crate; leaving one in would consume scarce macOS runner-minutes
without adding coverage. A newer run for
the same PR cancels the superseded one so stale runs do not compete for macOS runners; runs of
`main` are not cancelled, so a newer main push never erases the proof of an older one.
CI must be green before a PR merges.
