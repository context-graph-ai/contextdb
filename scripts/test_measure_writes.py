"""Run after building the measure example and contextdb shell in the debug profile."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


BIN = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug"


class MeasuredWrites(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.store = Path(folder.name) / "store"
        subprocess.run([BIN / "examples/measure", "statements", "build", cls.store], check=True)

    def rows(self, workload, sql):
        answer = subprocess.check_output(
            [BIN / "contextdb", "--json", self.store / workload], text=True, input=sql
        )
        return json.loads(answer)["result"]["rows"]

    def measure(self, workload):
        for n in (0, 200):
            subprocess.run(
                [BIN / "examples/measure", "statements", workload, self.store, str(n)],
                check=True,
            )
            self.assertEqual(self.rows(workload, "SELECT COUNT(*) FROM notes;"),
                             [{"count": 10000 + n}])

    def test_insert_one_commits_each_note_separately(self):
        self.measure("insert_one")
        commits = self.rows("insert_one", "SHOW EVENTS WHERE type = 'commit' LIMIT 200;")
        self.assertEqual([event["body"] for event in commits],
                         [{"tables": ["notes"], "rows": 1}] * 200)

    def test_event_delivered_saves_the_acknowledgment_of_every_insert(self):
        self.measure("event_delivered")
        events = self.rows("event_delivered", "SHOW EVENTS WHERE type = 'row.insert' LIMIT 201;")
        self.assertEqual(len(events), 200)
        sink, = self.rows("event_delivered", "SHOW SINKS;")
        self.assertIsNotNone(sink["last_delivered_at"])
        self.assertEqual(sink["waiting"], 0)
        self.assertEqual(sink["missed_deliveries"], 0)
        self.assertGreater(tuple(map(int, sink["next_event"].split("."))),
                           (events[0]["commit"], events[0]["index"]))


if __name__ == "__main__":
    unittest.main()
