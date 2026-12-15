# Switching a host to OpenCode V2 and rolling back

> This is a runbook, not evidence that a particular build is ready. Rehearse it on an isolated
> fleet with copies of the actual journals and both binaries before changing a fleet in use.
> If any check fails or an operation has an uncertain outcome, stop and reconcile it; do not
> start both host versions on the same machine.

## Prepare a record

Record the instance, host name, server label, hub URL, binary versions, data and config paths,
backup locations and current supervisor commands. Run `agent-fleet --version` on both binaries.
`AGENT_FLEET_HOME`, when set, names the data directory outright; otherwise the selected instance
uses its platform data directory. `AGENT_FLEET_CONFIG_DIR` can similarly override the machine
configuration directory. The authoritative `hub.db` may be on another machine or at a custom
`hub --db` path; a host's `replica.db` is not the hub journal.

Preserve each relevant data directory and configuration, including `replica.db`, cursor and
rotation journals, `spool.jsonl` and its verdicts, token files, `hub-tokens`, and the
authoritative hub database. A live SQLite database can have uncheckpointed WAL data: use a
consistent, restorable SQLite backup or quiesce the database writer before copying its files.
Protect the copy and tokens, store it outside the repository, and verify that it can be opened.
Do not put tokens, prompts or private paths in a public incident report.

## Switch

1. Pause submissions and automation for the affected host. Stop the old host through its
   supervisor, disable automatic restart, and confirm it is no longer running. Do not stop
   the shared OpenCode server or unrelated sessions. Confirm no second old host can restart
   against the same machine and fleet.
2. Back up the old binary, its config, host data and the authoritative hub log as described
   above. Record the hub's last event ID and the host replica cursor, plus pending spool entries.
   Capture the values from a consistent snapshot; save the backup before starting V2.
3. Against the **existing authoritative hub**, with the intended instance and token, run:

   ```sh
   agent-fleet --instance <instance> doctor
   agent-fleet --instance <instance> ps
   agent-fleet --instance <instance> api state
   ```

   Record unresolved findings, live agent generations, pending work, tells and task ownership.
   Check worktrees and uncommitted or unpushed work separately. Do not use `doctor --apply`
   for this read-only inspection. A missing UI entry does not prove that work is disposable.
4. Review the OpenCode endpoint and the selected repository's Fleet configuration: profiles,
   agent, model role and fallback, permissions, environment and checkout. `unset_env` is not
   supported; resolve any isolation requirement instead of replacing it with empty values.
   Verify the endpoint and credentials without putting secrets into prompts or logs.
   Use a private password file as described in [OpenCode V2 operation](OPENCODE.md).
   Upgrade the hub before the host: a legacy hub cannot accept the guarded spawn follow-up
   and targeted worktree retirement requests. Preserve the existing hub journal and check
   that the upgraded hub can fold it before accepting writes.
5. Start the V2 host through the intended supervisor, using the actual host and server labels:

   ```sh
   agent-fleet --instance <instance> --host-name <host> host --server <server> --opencode-url <url>
   ```

   The host checks the hub before startup. If live legacy generations for this machine remain,
   it refuses without `--takeover`. Use that flag only after confirming the old host is stopped
   and reviewing each generation and its work. It acknowledges the recorded state; it does not
   stop the old host, transfer tasks, archive sessions or authorize deleting worktrees.
6. Check the supervisor log, `agent-fleet --instance <instance> ps` and `agent-fleet
   --instance <instance> doctor`. Compare agent identities, session generations, tasks,
   messages and outstanding operations with the record. A successful connection is not proof
   that a brief or handoff completed. Resume submissions only when every discrepancy is
   explained; otherwise keep automation paused.

Process and CPU findings are **diagnostic only**. Automatic hog termination and pane-based
killing are disabled. Notify the responsible lead and inspect session activity; do not stop
the shared server or a neighbouring session to clear a finding.

## Roll back

1. Pause new submissions and schedulers. While the V2 host is still available, finish or cancel
   every active spawn, handoff, rotation, retire and other host operation through its supported
   path. Verify outcomes against the hub and the affected OpenCode sessions; a timeout,
   pending result or unproven turn is not completion. If any outcome is uncertain, stop here
   and reconcile it. Preserve sessions and worktrees containing uncertain or unique work.
2. Stop the V2 host through its supervisor, disable restart and verify it is down. Quiesce all
   other writers for the compatibility snapshot, or otherwise establish a consistent journal
   boundary and ensure no writes can be lost during the switch. Save a **new** restorable copy
   of the authoritative current hub log, host replica, cursors, spool, configuration and tokens.
   Keep the original pre-switch backup separately.
3. Compare positions and pending writes at that boundary. In a read-only SQLite viewer on the
   consistent copies, the following queries identify the hub tail and host replica cursor:

   ```sql
   SELECT seq, id, type FROM events ORDER BY seq DESC LIMIT 1;
   SELECT key, value FROM meta WHERE key = 'cursor';
   ```

   Run the first query on the hub copy and the second on the host replica copy. The cursor is
   an event ID, not the replica's local sequence number; look that ID up in the hub copy.
   Compare the complete accepted event IDs on both sides, not just the last ID or local
   sequence numbers. Inspect replica `events.standing` and spool/verdict files for local,
   refused or pending events and reconcile each difference. Do not declare the logs aligned
   merely because their counts or tails match. If there is no cursor, it is unknown on the
   hub, or a pending write cannot be reconciled, do not roll back.
4. Test the **complete post-switch hub copy**, not the pre-switch backup, with the old binary.
   Set `ROLLBACK_COPY` to the protected copy containing `hub.db` and its `hub-tokens` table,
   and `OLD_BIN` to the saved binary:

   ```sh
   AGENT_FLEET_HOME="$ROLLBACK_COPY" "$OLD_BIN" hub --check --db "$ROLLBACK_COPY/hub.db"
   ```

   The expected result is exit status 0 and `ok: <n> events`, with the count matching the
   captured hub journal. This read-only check folds the copied log as a hub would; it is not a
   live-host or OpenCode compatibility test. If the old binary lacks `hub --check`, rejects
   any extended event or otherwise cannot read the complete log, **stop the rollback** until
   a compatible reader or separately reviewed migration is available. Optional fields do not
   guarantee backwards compatibility.
5. Only after operations, journal positions and the old-reader check are reconciled, start the
   old host according to its own deployment procedure. Check `doctor`, live generations,
   task ownership and outstanding work against the saved record before allowing writes and
   schedulers again. Retain both backups until rollback is verified.

Never overwrite a newer authoritative journal or replica with the pre-switch snapshot: that
would discard subsequent records. Recovering a backup is a separate, explicitly reviewed
reconciliation, not an ordinary rollback step.
