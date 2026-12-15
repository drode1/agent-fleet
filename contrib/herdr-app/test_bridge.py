"""Protocol boundary tests. No running Core, Fleet or model required."""

import asyncio
import json
import runpy
import tempfile
import unittest
from pathlib import Path

app = runpy.run_path(str(Path(__file__).with_name("fleet-app")))


def terminal(address="t1d", state="live", **labels):
    return {
        "address": address,
        "state": state,
        "cwd": "/checkout",
        "labels": {**app["LABELS"], "fleet.name": "research", **labels},
        "status": {"app": "omp", "state": "working"},
    }


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    def test_only_local_live_terminals_of_this_instance(self):
        bridge = app["Bridge"]()
        for record in (
            terminal(),
            terminal("remote/t1d"),
            terminal("t2", "finished"),
            terminal("t3", **{"fleet.instance": "another"}),
        ):
            bridge.update(record["address"], record)
        self.assertEqual(list(bridge.terms), ["t1d"])
        bridge.update("t1d", terminal(**{"fleet.instance": "another"}))
        self.assertEqual(bridge.terms, {})

    async def test_status_and_lifecycle_use_different_wire_names(self):
        bridge = app["Bridge"]()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.sock"
            async with await asyncio.start_unix_server(bridge.handle, path) as server:
                async with asyncio.timeout(2), app["connect"](path) as (reader, writer):
                    subscriptions = [
                        {"type": "pane." + event, "pane_id": "t1d"}
                        for event in ("agent_detected", "agent_status_changed", "closed")
                    ]
                    reply = await app["request"](
                        reader, writer, "events.subscribe", {"subscriptions": subscriptions}
                    )
                    self.assertTrue(reply["subscribed"])
                    bridge.update("t2", terminal("t2"))
                    record = terminal()
                    bridge.update("t1d", record)
                    bridge.update("t1d", record)
                    bridge.update("t1d", {**record, "status": {"app": "omp", "state": "idle"}})
                    bridge.update("t1d", None)
                    events = [json.loads(await reader.readline()) for _ in range(4)]
                    self.assertEqual(
                        [e["event"] for e in events],
                        [
                            "pane_agent_detected",
                            "pane.agent_status_changed",
                            "pane.agent_status_changed",
                            "pane_closed",
                        ],
                    )
                    self.assertEqual(events[0]["data"]["name"], "research")
                    self.assertEqual(events[2]["data"]["agent_status"], "idle")
                    self.assertEqual(events[3]["data"], {"pane_id": "t1d"})
                server.close_clients()

    async def test_rejects_shell_syntax_and_reserved_identities_before_launch(self):
        for name in ("operator", "t123", "-flag", "a; echo bad", "a\nb", "a/b"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                await app["check_name"](name)
