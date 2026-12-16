# OpenCode V2 operation

The host connects one Fleet server label to one OpenCode server. Start the hub, then start a
host with `agent-fleet host --server local --opencode-url <url>`. `OPENCODE_SERVER_URL` can
provide the URL. Without it the host asks `opencode-cli api GET /api/info` for a server URL;
`--opencode-cli` selects the discovery executable. The CLI transport itself is not a substitute
for an accessible server URL in this build.

For password-protected Rune servers, set `AGENT_FLEET_OPENCODE_PASSWORD_FILE` for the
Fleet host and the operator's chat, role and adopt commands. The file must be private (mode 0600),
with just the server password. The client uses Basic authentication as `opencode` for
requests and streams. Use loopback HTTP or HTTPS. Never put credentials into the URL,
Fleet profile, session metadata or agent environment. Restart the host after a password change.

The host locks its data directory. Its replica remembers the server endpoint. A new
endpoint must account for every active V2 session assigned to the host and server label,
including archived sessions. A different port without matching metadata is refused. The
API does not expose a persistent server UUID: do not switch databases behind the same URL.

Register a checkout with `agent-fleet repo add <owner/repo> <checkout>`. `agent-fleet init`
creates a machine configuration only when no file is present. The example config contains an
OpenCode profile and routing rule. Review its model and roles before using it: the example model
is a placeholder, not a guaranteed provider or model.

## Manage existing chats

Set the host and server label to match the host process. As an authorized operator, run
`agent-fleet --as <operator> chat attach <session> --directory <directory> --level root-coordinator`
for an idle chat. Use `--level implementer` for a worker. Add `--role <role>` to override
the Roles plugin's agent default. Without a usable role the chat keeps its current model.
Attachment adds instructions and starts a model turn. To transfer coordination, add
`--transfer-from <old-session>` to the new coordinator's attach command. Both chats must
be idle. The former coordinator becomes an implementer. An already attached recipient
keeps its model role. Use `spawn --lead <live-agent>` to choose a new worker's lead.

Use `chat stop <session> --agent <agent>` to interrupt or `chat restart <session> --agent <agent>`
to request continuation in the same history. For idle manually attached chats, `chat detach
<session> --agent <agent>` removes membership without archiving. Managed spawns and rotated
sessions require their own retirement workflow. Manual attachment, recovery and detachment
leave the chat environment alone. Use the supplied CLI prefix with explicit `--as` when
the server does not export session identity to shell tools.

## Model roles

`agent-fleet spawn <owner/repo>#<issue> --role <name>` overrides `profile.role`, which in turn
overrides the `[roles]` entry for the Fleet responsibility level. If none is supplied, the
Roles plugin's agent default may select the model. If a named role cannot be confirmed, the
host switches to `profile.model` and records `role_fallback` in the spawn result. A missing
fallback model makes that launch fail. `agent-fleet role <agent> --model-role <name>` changes
the current model role without changing its Fleet level or reporting lead.
When no Fleet role is named, Fleet resolves the Roles server plugin's `agentRoles` for the
worktree via `GET /api/config` and selects that role before the first prompt. With no mapping,
`profile.model` takes precedence over a server default. If the configuration cannot be read,
Fleet records a warning when using the profile fallback.
The command verifies the selection and updates the session's Fleet role metadata. If that
update cannot be confirmed, it reports an error rather than silently claiming success.

## Session and worktree safety

New sessions are independent: their OpenCode ID is derived from the Fleet spawn request and
their brief has a stable message ID. The host does not declare success merely because the
session exists or a prompt was accepted. It checks that the brief corresponds to an actual
turn. A restart reconciles that same session and its directory, agent, permissions and Fleet
metadata. If a turn cannot be proved, the host does not transfer the predecessor's tasks or
archive it. It leaves uncertain resources for inspection.

`profile.env` and the Fleet identity are sent as one complete session environment replacement.
The host supplies its absolute Fleet data and machine configuration directories as well:
nested CLI commands must resolve the same repository registry, rules and brief even when
the Rune server was started separately. The host supplies a default session
`PATH` with its executable directory, absolute host search directories and standard system
directories. An explicit profile `PATH` takes precedence and must include the tools needed
by that agent, including Git and Fleet. The server plugin needs its own `fleetBin` or PATH.
Rune loses this environment when its server process exits. On startup and after an
event-stream reconnect, the host rebuilds it from the current local profile and the
confirmed spawn. A rotated coordinator also needs its local rotation journals. The host
checks the generation, directory, agent and permissions before applying the environment.
Until that succeeds, new mail stays queued. Manually attached sessions without a Fleet
spawn do not receive a profile. If the server password changes, update the private file
and restart the host. Do not submit work directly to Rune during recovery.

OpenCode cannot implement `unset_env` through this interface, so profiles using it are refused.
`browser = false` is also refused: the V2 permission schema does not specify an exhaustive
mapping of browser and MCP tools to permission actions, so Fleet cannot guarantee the requested
restriction. Remove the profile, or set `browser = true` only if browser access is acceptable.
Configured session permission rules are passed through unchanged and rotation preserves the old
session's rules. Rules alone must not be assumed to isolate browsers or shell access.
Never put secrets in metadata, prompts, role names, or environment values available to agents.
Sessions under one OS account are not an isolation boundary.

The host saves each synthetic mail intent in `unseen-rings.json` before sending. An
unconfirmed input is checked against inbox and message history. Do not delete this file to
retry: Rune can accept a cancelled ID again. On servers without event persistence, a rising
`log.synced` sequence is not evidence of delivery or of a successful compaction. A matching
turn proves delivery; only the recipient's `agent-fleet read` acknowledges reading.

`agent-fleet --instance <instance> signal --session <id> --agent <agent> --server <server>`
reads a JSON object with `signal` and optional `detail` and `source_id` from stdin. It resolves the current generation at the hub and discards a signal if that generation
has changed before the event is folded. `agent-fleet api state` prints the current hub state as
JSON; it does not print the hub token.

For a handoff, the host uses the shared completion path: it rechecks the replacement's proven
brief and both generations, transfers only tasks still owned by the old agent, and interrupts
and archives the old session only after the transfer is complete. A partial transfer is reported
to the lead and leaves the old session open. Automatically killing shared server processes is
not part of session cleanup.

Before switching an existing host, follow [migration and rollback](MIGRATION-OPENCODE.md).
`--takeover` acknowledges live generations from the previous backend; it does not delete their
work or verify that the old host was stopped.

## Quota accounts and stuck detection

`quota_account` is an optional, non-secret operator-assigned label in an OpenCode profile.
Use the same stable label for profiles that consume the same account quota, even if they use
different models; use different labels only for accounts that are actually independent:

```toml
[profiles.primary]
kind = "opencode"
quota_account = "account-a"
on_quota = "backup"

[profiles.backup]
kind = "opencode"
quota_account = "account-b"
```

An absent, empty, or whitespace-only label uses the shared `opencode` quota key. A labeled
account uses `opencode@<label>` after trimming surrounding whitespace; special characters in the label are percent-encoded. A quota
report for such an account must use that exact key (in host state, `<host>:opencode@<label>`).
Fleet will not hand off between matching accounts, or between OpenCode profiles when either
account is unlabeled: without two distinct labels there is no proof that the accounts differ.
This setting identifies an account; it does not select a model, log in, or provide credentials.

When Rune returns `log.synced` with a sequence but no event payloads, the watermark alone does
not prove inactivity. Fleet still processes a separately received signal bound to the current
agent generation while the session is stopped. It will not escalate an existing stall when the
live status cannot be reconciled, a permission or form is pending, or progress is unknown.

## Project routing

Use `agent-fleet repo connect <path>` to register a trusted directory or file without launching an agent. From the root coordinator use `agent-fleet project route <path> --task "assignment"` to register and start or reuse the project's domain lead. Pass `--role` to select a new lead's model role. Keep the coordinator's command prefix. Use `agent-fleet chat refresh <session>` after updating an idle coordinator's instructions.

GitHub uses owner/repo. GitLab, Forgejo and Gitea use host/group/.../repo (explicit ports use host_pPORT). Offline repositories and plain directories use a stable local identifier. A project's .agent-fleet/fleet.toml replaces the machine routing profile. For a directory without Git, spawn workers with --in-place. Use title tasks outside GitHub; gh issue and pull request operations are GitHub-only.
