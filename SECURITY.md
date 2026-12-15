# Security

## Report a vulnerability

Use GitHub's private vulnerability reporting for this repository: the **Security** tab, then
**Report a vulnerability**. Do not open a public issue for a vulnerability.

## Trust model

agent-fleet coordinates coding agents that run with your user's rights. Its checks help honest agents coordinate, and scoped tokens limit which actors other machines
can post as. It is not a sandbox for an agent that sets out to attack you: an agent can already
do everything your Unix user can do.

[docs/PROTOCOL.md](docs/PROTOCOL.md) has the exact rules. In short:

**Tokens.** Every hub endpoint needs `Authorization: Bearer <token>`. On first start the hub
writes a random shared token file (mode 0600). The shared token may post as any actor, except as
a host that has a token of its own. `agent-fleet mint-token` makes scoped tokens:

- `host:<name>` may post only as that host and its agents. Give it to that host with
  `agent-fleet host --token-file <file>`. Other machines can then no longer post as that host.
- `agent:<name>` may post only as the agents on that host. Make it the host's default `token`
  file, and its agents lose the shared token.

No actor, whatever its token, may post as a human or as the hub. The only way in for a human's
answer is the board, behind the shared token.

**Agents can read their host's token.** The host agent runs as the same Unix user as its agents,
so an agent can read every token file its host reads and post as that host. The host cannot run
as a separate user: `/proc` and `lsof` of the agents' processes, the agents'
git checkouts and quota files all need the agents' user, and root would write root-owned files
into their repositories. See
[Who can post as a host](docs/PROTOCOL.md#who-can-post-as-a-host).

Keep the hub out of the agents' reach: run it on a machine, or as a user, that no agent runs as,
from a binary and a data directory agents cannot write. The hub's data directory holds the shared
token and every scoped token, and the hub restarts into a replaced binary, so a binary an agent
can replace runs the agent's code as the hub.

**Process ownership.** OpenCode sessions can share a server process. Neither its PID nor a
working directory identifies a session's processes. CPU and hung-process reports are diagnostic
only. Never use them as permission to stop the server or a neighbouring session. Interrupt a
managed turn through its verified session ID. An interrupt does not release its worktree.

**Network.** The hub binds the addresses you give it (default `127.0.0.1:7710`) and refuses
`0.0.0.0` and `::`. It speaks plain HTTP: there is no TLS, so the token and every event cross
the network in clear text. Bind it to a non-loopback address only on a network you trust.

**`self-update`.** Anyone with the shared token can write `update.requested`, which makes every
host pull `main`, rebuild and restart. Treat the token as the right to restart the fleet, and
`main` of your clone as code every host will run.
