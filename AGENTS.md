# agent-fleet: notes for agents

- One crate, one binary. `src/` holds the code, `docs/PROTOCOL.md` the spec, `schema/` the
  generated JSON Schema.
- A new event type = a variant in `src/event.rs` (`Known`, `type_name`, `writers`) + a case in
  `State::apply` (`src/state.rs`) + a row in `docs/PROTOCOL.md` + `agent-fleet api schema >
  schema/agent-fleet.schema.json`. The schema test fails until the last step is done.
- The reducer is pure: no I/O, no clock. Test it by folding events.
- Explicit state machines. Applies when you add or reshape something with three or more states:
  one value with named states, one transition table, data of one state on that state. Every
  writer checks the table and refuses a move it does not list, and a late event of an older
  attempt. A transition has no side effects. Independent flags stay separate booleans. Falsified
  by: state spread over flags or `Option`s that allow an impossible combination, a write that
  skips the table, or an older attempt's event changing the state. Why and how:
  [docs/STATE-MACHINES.md](docs/STATE-MACHINES.md).
- Disk pressure is the fleet's job: never ask a person to delete regenerable data (build
  output, caches, a retired agent's scratch, a clean pushed worktree). Under the floor the host
  deletes it itself (`sweep::relieve`); a person decides only on unique work. Never make a
  second private build dir: build in the shared `CARGO_TARGET_DIR`.
- Before a commit: `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt`.
- This repo is public. No hostnames, user or home paths, tokens, or private project names in
  code, docs, tests or commit messages.
- [CONTRIBUTING.md](CONTRIBUTING.md) has the code map, the conventions, what a PR body states
  and how CI runs. The command table in docs/GUIDE.md comes from `agent-fleet --help`.
