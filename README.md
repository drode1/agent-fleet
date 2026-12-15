# agent-fleet

Agent Fleet coordinates coding agents running in OpenCode V2 sessions. A hub keeps the event
journal, hosts watch sessions and worktrees, and the CLI sends tasks and messages. Linux and
macOS are supported.

**Historical illustration:** this animation shows the former terminal backend, not OpenCode V2.

![Historical diagram of the hub and hosts watching agents in terminal panes](docs/images/hub-and-hosts.gif)

## Install

Build from the source checkout with Rust and Cargo. See [Prerequisites and installation](docs/GUIDE.md#install) for the steps and required tools.

## Quick start

Build the binary in the usual Rust environment, start an OpenCode V2 server and configure
`OPENCODE_SERVER_URL`. Then:

```sh
agent-fleet init
agent-fleet hub &
agent-fleet host --server local --opencode-url "$OPENCODE_SERVER_URL" &
agent-fleet repo add owner/repo /path/to/checkout
agent-fleet --as agent:host/local/operator coordinator opencode --repo owner/repo --profile impl --role slow --task "Coordinate this fleet"
agent-fleet ps
```

The `--as` identity is an example: use an agent identity authorized by your hub token and the
actual Fleet host and server labels. The coordinator runs as a managed root-coordinator session,
not an interactive terminal. With one connected repository `--repo` may be omitted; with more
than one it is required. Bare `agent-fleet coordinator` prints the layered prompt without
starting a session. After the coordinator is up, it can route work with `agent-fleet spawn
owner/repo#123 --role smol`.

Configure `[profiles]`, `[roles]` and routing rules in `fleet.toml`; see
[the example](docs/fleet.example.toml) and [the OpenCode guide](docs/OPENCODE.md). Model role precedence is explicit `--role`, profile
role, level role, then the Roles plugin's agent default. When an explicit role cannot be
confirmed, the profile's configured model is used as fallback and the spawn result records a
warning. `agent-fleet role <agent> --model-role <name>` selects a model role independently of
the agent's Fleet responsibility.

A successful spawn requires evidence that the particular brief began a corresponding turn;
creating a session or receiving an HTTP success is not enough. A session is archived rather
than deleted. Worktree ownership and incomplete task handoffs must be checked before cleanup.

## How it works

The hub serializes events and folds them into the current fleet state. These animations are
**historical illustrations**: their terminal panes, profile names and cleanup actions describe
the old backend, not OpenCode V2. The text below describes the current design.

![Historical animation of two task claims resolved by the hub](docs/images/claim.gif)

Task ownership is decided by the hub; competing claims cannot both succeed.

![Historical animation of task routing through fleet profile rules](docs/images/routing.gif)

Routing rules choose a configured profile and host. Use `spawn --dry-run` to inspect a decision.

![Historical animation of an issue moving through review and retirement](docs/images/task-life.gif)

Work moves from assignment through review and a merge gate; retirement is a separate checked
operation. Untransferred or uncommitted work must not be discarded.

![Historical animation of a message delivered to an agent terminal](docs/images/doorbell.gif)

A tell is delivered to the target OpenCode session; the host needs evidence tying that message
to its turn before recording delivery. Reading it is a separate acknowledgement.

![Historical animation of agent states and escalation to a lead](docs/images/agent-states.gif)

Session activity, retries and permission requests help distinguish active, waiting and blocked
work. The host reports findings to a lead.

![Historical animation of worktree and process cleanup on a host](docs/images/cleanup.gif)

V2 reports process findings without automatically stopping hogs or neighbouring sessions.
Worktree cleanup requires ownership and host confirmation; the old animation's process-stopping
actions do not apply.

## Migration and safety

Read [the migration and rollback procedure](docs/MIGRATION-OPENCODE.md) before switching an
existing fleet. Stop the old host first, preserve the journal and configuration, and reconcile
live work. `--takeover` is an explicit acknowledgement, not permission to delete work.

OpenCode session environment is a complete replacement; `unset_env` is unsupported. Do not
put secrets into prompts, metadata, event logs or profile configuration accessible to agents.
Sessions on a shared server are not a security boundary between same-user processes. Process
and CPU findings are diagnostic: Fleet does not automatically stop hogs or kill by pane. Never
stop the shared OpenCode server or a neighbouring session to resolve such a finding.

See [the protocol](docs/PROTOCOL.md), [security policy](SECURITY.md) and [contributing guide](CONTRIBUTING.md).

## More

- [Guide](docs/GUIDE.md): setup, operations, roles and commands.
- [OpenCode V2](docs/OPENCODE.md): session and model-role integration.
- [Migration and rollback](docs/MIGRATION-OPENCODE.md): checks before switching backends.

MIT licensed. See [LICENSE](LICENSE).
