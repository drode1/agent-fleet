# Agent Fleet guide

Agent Fleet coordinates OpenCode V2 sessions through a hub. The hub's journal records presence,
task ownership, messages and decisions; hosts connect a server and its local checkouts. A session
ID identifies an agent's OpenCode conversation. A worktree and a session are separate resources.

## What using it looks like

Connect a repository, start an agent on an issue, and inspect its state:

```sh
agent-fleet repo add owner/repo /path/to/checkout
agent-fleet spawn owner/repo#123 --role smol
agent-fleet ps
agent-fleet tui
```

A successful spawn means that the host found evidence connecting this request's brief to its
turn; merely creating a session or accepting a prompt is not enough. For an existing checkout,
`spawn --in-place --brief <file>` leaves that checkout in place.

## Prerequisites

You need Rust and Cargo to build, git for worktrees, and a running OpenCode V2 server accessible
to the host. `gh`, authenticated for the repository, supplies issue and pull-request data.
Configure the Roles plugin on the server if Fleet model roles are used.

## Install

Build from a source checkout; keep it if you plan to use `self-update`:

```sh
git clone https://github.com/kirmalyshev/agent-fleet
cd agent-fleet
cargo install --locked --path .
agent-fleet --version
agent-fleet init
```

Init writes machine configuration and prompts only when the files do not already exist. Review
the example profile's agent, model, role and permissions before starting work; its model is a
placeholder. A repository's own `.agent-fleet/fleet.toml` replaces the machine routing rules.

## Quick start

```sh
agent-fleet init
agent-fleet hub &
agent-fleet host --server local --opencode-url "$OPENCODE_SERVER_URL" &
agent-fleet repo add owner/repo /path/to/checkout
agent-fleet --as agent:host/local/operator coordinator opencode --repo owner/repo --profile impl --role slow --task "Coordinate this fleet"
agent-fleet ps
```

The identity is an example: use an agent ID authorized by your token and matching the host and
server labels. The configured profile and model role must exist. A session started by the host
receives its Fleet identity; outside such a session pass `--as` or set `AGENT_FLEET_AGENT`.

The server URL may also be supplied by `OPENCODE_SERVER_URL`. When neither is present, the host
uses `opencode-cli api GET /api/info` to discover a URL; `--opencode-cli` selects the
discovery executable. Discovery is not a CLI request transport: the resulting HTTP URL must be
accessible to the host.

## Connect a repository

Use `agent-fleet repo connect <path>` for a file or directory. A root coordinator can use
`agent-fleet project route <path> --task "Check the build"` to register the project and
start or reuse its domain lead. See [project routing](OPENCODE.md#project-routing).

`agent-fleet repo add <owner/repo> <checkout>` records a local checkout. `repo ls` lists it and
`repo rm` disconnects it without deleting the checkout. A repository's own
`.agent-fleet/fleet.toml` replaces the machine routing configuration for that repository.
The host re-reads the list for spawns and scans. To inspect routing without starting an agent,
use `agent-fleet spawn owner/repo#123 --dry-run`; issue lookup may still require `gh`.

### Clean up worktrees

`agent-fleet retire <agent>` requests retirement through the hub. Uncommitted or untransferred
work requires an explicit decision. Borrowed and in-place directories are not disposable Fleet
worktrees. A stopped or archived session is not, by itself, proof that its tree may be removed.
The host must verify ownership and hold the retirement claim before removing a Fleet-created tree.

```sh
agent-fleet dev ls
agent-fleet dev clean
agent-fleet dev clean --execute
agent-fleet dev prune
```

The first two commands inspect candidates; `clean --execute` requests each eligible worktree
from its owning host. Trees with services or processes are kept rather than automatically
stopping them. A missing or unconfirmed host response is not proof of removal. Review
uncommitted and unpushed work before any explicit cleanup.

## Per-worktree dev environments

`agent-fleet dev` manages project-specific development environments. See [DEV.md](DEV.md) for
the configuration, slot allocation and commands. Typical commands run from a worktree:

```sh
agent-fleet dev up --api --web
agent-fleet dev status
agent-fleet dev logs api
agent-fleet dev down
```

Services are project-defined. `dev down` stops that worktree's configured services; do not
configure a shared OpenCode server as a service it can stop.

## Run the hub and host as services

A service manager may start the hub and host with their explicit instance, server label and URL.
Protect the hub token and data directory. Restart only one host for a given host/server identity
at a time. For an existing deployment, follow [MIGRATION-OPENCODE.md](MIGRATION-OPENCODE.md);
`--takeover` is an acknowledgement of recorded old generations, not a replacement for stopping
the previous host or reconciling its work.

## Wire the agents

The host creates an independent OpenCode session and sets one environment containing profile
variables and Fleet identity. An agent can use the Fleet CLI to read and send messages and work
with tasks. The server-side Fleet plugin forwards supported session events through
`agent-fleet signal --session <id> --server <server> --agent <agent-id>`; the host also observes server events. The signal payload
is a JSON object with `signal` and optional `detail`. It is accepted only for the current
Fleet generation.

`PUT /environment` replaces the session environment. `unset_env` is not supported and a
profile requiring it is rejected. Do not put tokens or secrets in prompts, metadata, model
roles or profile environment values accessible to the agent.

### Coordinator and scheduled tick

`agent-fleet init` installs the generic coordinator prompt if it does not already exist.
`agent-fleet coordinator` prints it with connected repositories and their project rules; it
does not start a session. Start a managed coordinator through the same spawn machinery:

```sh
agent-fleet --as agent:host/local/operator coordinator opencode --repo owner/repo --profile impl --role slow --task "Coordinate this fleet"
```

Use a real authorized identity, profile and role. `--repo` is mandatory when more than one
repository is connected; with one it may be omitted. `--dry-run` prints the selection and
brief without writing; `--no-wait` returns after the request, not after successful startup.
No nested terminal is started. The profile is selected by the repository's Fleet configuration.

Run `agent-fleet coordinator tick` from an external scheduler for each instance. It compares
host and quota state, configured probes and optionally open PRs; only a change warrants a
`TICK` tell, and a pending tell prevents duplicate wakes. `coordinator tick --baseline`
writes a baseline without waking; `coordinator tick --dry-run` prints changes without writing.
Make probe output deterministic and give the scheduler access to the intended instance, token,
configuration and, when PR checks are enabled, authenticated `gh`. Schedule only after
verifying the command and its environment in the target deployment.

For a handover, the coordinator writes `coordinator-handover.md` in the config directory and
runs `agent-fleet coordinator rotate`. The host proves the replacement turn and transfers
tasks before archiving the old session. An uncertain or partial handover must be reconciled;
it is not a reason to stop the shared server.

## Watch and steer the fleet: `agent-fleet tui`

`agent-fleet ps`, `agent-fleet tui`, `agent-fleet doctor`, and `agent-fleet api state` expose
the hub projection. The API command prints JSON, not the token. Use `tell` to send a message
and `read` to read and acknowledge your own messages. Delivery and reading are separate facts.

`agent-fleet tui --all` switches between configured instances; `agent-fleet instances` lists
them. Within the TUI, `?` shows current keys, `q` quits, and `:` opens the command line.
`agent-fleet ui` opens the browser board. Use `doctor` to inspect findings before acting.

## Configuration

The machine configuration, prompt templates and instance data are separate. Set
`AGENT_FLEET_CONFIG_DIR` or `AGENT_FLEET_INSTANCE` when needed. The documented example is
[fleet.example.toml](fleet.example.toml); its example model must be replaced with a model
available on your server. `server = "local"` is an address label, not an authentication secret.
Legacy `session` is accepted as an alias with a warning.

| Variable | Flag | Purpose |
|---|---|---|
| `AGENT_FLEET_INSTANCE` | `--instance` | Fleet instance. |
| `AGENT_FLEET_HUB` | `--hub` | Hub URL. |
| `AGENT_FLEET_HOME` | | Instance data directory, including replica and spool. |
| `AGENT_FLEET_CONFIG_DIR` | | Machine configuration and prompt directory. |
| `AGENT_FLEET_TOKEN_FILE` | `--token-file` | Hub bearer-token file. |
| `AGENT_FLEET_AGENT` | `--as` | Writing agent ID. |
| `AGENT_FLEET_HOST` | `--host-name` | Host identity in Fleet IDs. |
| `OPENCODE_SERVER_URL` | `host --opencode-url` | OpenCode V2 server endpoint. |

Each instance has separate data and configuration by default; explicit directory overrides
select the given directory outright. Separate hubs on one machine require separate ports.
The hub uses plain HTTP: expose it only on a trusted network and protect the bearer token.

## How it works

The hub serializes an append-only journal; the state reducer folds the events in order. A host
reserves a spawn before creating resources and uses a stable OpenCode session ID and brief
message ID for reconciliation. A successful enqueue alone is not evidence of the agent's turn.
Transport errors with unknown outcomes require reconciliation before any retry.

The hub arbitrates exclusive task ownership. Ordinary writes may be spooled while the hub is
unreachable, but operations requiring an authoritative decision cannot be treated as successful
until the hub confirms them. A host keeps a local replica for reading; its cursor and spool
must be reconciled with the hub during migration.

## How a task is routed

The first matching rule chooses a profile and host. The explicit `spawn --role` overrides
`profile.role`; the profile role overrides the `[roles]` entry for the Fleet level. When no
Fleet role is selected, the Roles plugin's agent default may apply. If a requested role cannot
be confirmed, `profile.model` is used as fallback and the result includes `role_fallback`.
Without a configured fallback the launch fails.

## The life of a task

A task has one current assignment. A handoff only transfers unfinished tasks still held by the
old agent; the hub checks each assignment. The replacement's specific brief and both live
generations must be proved. If transfer is partial, the lead is told which tasks remain and the
old session remains open. Only after full transfer may the host interrupt and archive it.

## When an agent stops

OpenCode events and pending permission or form requests distinguish active work, a retry and
a block. A scheduled model retry is not a new spawn and is not proof that the agent is stuck.
A host reports findings to the lead; the shared OpenCode server and unrelated session processes
must not be automatically terminated because one agent stopped.

## Roles

Fleet responsibility levels and model roles are different. `agent-fleet role <agent> <level>`
declares the responsibility; `agent-fleet role <agent> --model-role <name>` selects a model
role without changing the existing level or lead. `root-coordinator` has no lead;
`domain-lead`, `implementation-lead` and `implementer` report through their lead chain.
Role selection requires the configured
OpenCode server and Roles plugin. See [OPENCODE.md](OPENCODE.md) for current limitations.

## Glossary

- **Hub:** event journal and task arbiter.
- **Host:** process that watches and controls one configured OpenCode server label.
- **Session:** OpenCode conversation; Fleet calls its ID the agent's pane in legacy event fields.
- **Generation:** the current `agent.up` record bound to that session.
- **Brief:** stable-ID input for one spawn.
- **Retire:** a separate, checked operation on an agent and its owned worktree.

## Commands

Run `agent-fleet --help` and `agent-fleet <command> --help` for the authoritative CLI.

| Command | Purpose |
|---|---|
| `init`, `hub`, `host`, `repo` | Configure and run a fleet, then connect checkouts. |
| `project route`, `repo connect` | Delegate by path or connect a project without launching an agent. |
| `coordinator`, `coordinator opencode` | Print the layered prompt, or request a managed coordinator session. |
| `coordinator tick`, `coordinator rotate` | Wake on a snapshot change, or queue a checked handover. |
| `spawn`, `handoff`, `retire` | Start, replace or retire an agent through the host. |
| `ps`, `tui`, `ui`, `doctor` | Inspect fleet state, the board and findings. |
| `task`, `role`, `tell`, `read` | Manage work, responsibilities and messages. |
| `dev` | Inspect worktrees and manage project-defined development services. |
| `signal`, `api` | Record a session event or inspect protocol metadata and state. |

These are a selection, not a substitute for each command's options and safety checks.

## Security

The hub token authorizes event access; store it outside shared repositories and treat backups as
sensitive. Fleet and OpenCode sessions running under one Unix user are not isolated from that
user's processes. A plain HTTP hub connection is not encrypted. See [SECURITY.md](../SECURITY.md).

## More

- [OPENCODE.md](OPENCODE.md): server integration, roles and session safety.
- [MIGRATION-OPENCODE.md](MIGRATION-OPENCODE.md): switching and rollback.
- [PROTOCOL.md](PROTOCOL.md): event schema and reducer rules.
- [STATE-MACHINES.md](STATE-MACHINES.md): state-machine conventions.
