# Local Herdr App adapter

Use this optional adapter when you have Herdr App and herdr-core instead of the herdr TUI. It translates the subset of herdr protocol 22 used by Fleet into Core terminal operations. Do not point a Fleet host at the Core socket directly: the two protocols are different.

## Start an OMP research team

Use Python 3.13 or later (standard library only), `agent-fleet` from this checkout, `herdr-app`, and a signed-in `omp` on `PATH`. Open a **local** space in Herdr App and use a terminal with `HC_SOCKET` or `HC_TERMINAL_SOCKET` set to its local Core socket. From the Fleet source directory:

```sh
export PATH="$PWD/contrib/herdr-app:$PATH"
fleet-app init
fleet-app repo add owner/repo /absolute/path/to/checkout
fleet-app start
fleet-app coordinator omp 'Ask a domain lead to map the startup path. Summarize the evidence.'
fleet-app ps
```

Replace `owner/repo` and the path with a matching GitHub checkout. Set `FLEET_APP_REPO=owner/repo` if you registered more than one. If you already have a config, make sure it defines an `omp` profile with `kind = "omp"`. `init` does not replace existing files. A checkout's own Fleet configuration takes precedence.

The coordinator and its leads use real `spawn --in-place --no-queue` requests, not a terminal launch followed by a role change. Fleet records the spawn result, task and parent. A role alone does not make a manually opened terminal managed. The initial brief asks for read-only work and a report, not a branch or PR. **This is not a sandbox**: everyone shares the checkout and the user's permissions. Only run trusted agents and repositories.

For manual delegation, run the command **inside the named lead's session**, not in the operator terminal. For example, from `coordinator`:

```sh
fleet-app omp research domain-lead coordinator 'Trace the startup path and report file references.'
```

The brief describes the next level (`domain-lead`, `implementation-lead`, then `implementer`) and how to send reports back. Inside managed terminals use `agent-fleet read`, `agent-fleet tell` and `agent-fleet task done` as usual. From outside use `fleet-app` in place of `agent-fleet` to select this instance.

Fleet does not retire standing leads. To close them, finish their work and exit OMP in each terminal. To leave terminals open and stop just the service:

```sh
fleet-app stop
```

## Scope and troubleshooting

- `start` runs a Core service terminal with a loopback hub, host and user-only Unix socket. `stop` stops that service, **not** the agents or Core. `serve` runs the same service in the foreground. Keep `FLEET_APP_HOME` stable across commands (default `~/.local/state/agent-fleet-herdr-app`, mode 0700). Config is under `config/`. See `service.log` for host and hub errors. Use a short path for Unix sockets.
- The adapter only sees live local terminals with its instance label. A terminal inherits its own Core ID as `HERDR_PANE_ID`. Keep the same Core socket and local space available. After a Core disconnect, restart the service. The adapter does not provide remote hosts, the herdr UI or every herdr RPC.
- For an existing deployment, `FLEET_APP_CONFIG_DIR` selects a separate config directory and `FLEET_APP_INSTANCE` preserves an existing `fleet.instance` label. Otherwise the label is derived from the state directory. Never share a label between services on the same Core: it scopes terminal access, including close operations.
- The service limits Git transports to `file` to prevent network self-updates. Update the binary yourself. Agent terminals do not inherit that restriction. Regular Fleet housekeeping still applies. The research commands do not create worktrees. For ordinary branch spawns the adapter needs a main checkout that already ignores `.worktree/` and a locally available base. It tracks those worktrees only for the lifetime of this service. It never force-removes a dirty tree.
- To run the adapter tests without a live Core or model, use `python3 -m unittest discover -s contrib/herdr-app` from the source root.
