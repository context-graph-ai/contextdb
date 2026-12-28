"""Do the measured writes of benches/instruction_count/statement_cost.rs really commit each row by itself and
deliver each event? Run with python3 scripts/test_statement_cost_writes.py."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


def built(kind, name):
    """Builds one program in the debug profile and gives its path."""
    said = subprocess.check_output(["cargo", "build", "--locked", "--workspace", kind, name,
                                    "--message-format=json"], cwd=ROOT, text=True)
    programs = [json.loads(line) for line in said.splitlines()]
    return next(p["executable"] for p in programs
                if p["reason"] == "compiler-artifact" and p["target"]["name"] == name and p["executable"])


class MeasuredWrites(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.store = Path(folder.name) / "store"
        cls.shell = built("--bin", "contextdb")
        cls.program = built("--bench", "statement_cost")
        subprocess.run([cls.program, "build", cls.store], check=True)

    def rows(self, workload, sql):
        answer = subprocess.check_output(
            [self.shell, "--json", self.store / workload], text=True, input=sql
        )
        return json.loads(answer)["result"]["rows"]

    def measure(self, workload, adds=1):
        for n in (0, 200):
            subprocess.run(
                [self.program, workload, self.store, str(n)],
                check=True,
            )
            self.assertEqual(self.rows(workload, "SELECT COUNT(*) FROM notes;"),
                             [{"count": 10000 + adds * n}])

    def test_insert_one_commits_each_note_separately(self):
        self.measure("insert_one")
        commits = self.rows("insert_one", "SHOW EVENTS WHERE type = 'commit' LIMIT 200;")
        self.assertEqual([event["body"] for event in commits],
                         [{"tables": ["notes"], "rows": 1}] * 200)

    def test_update_by_key_commits_each_changed_note_separately(self):
        self.measure("update_by_key", adds=0)
        changed = self.rows("update_by_key",
                            "SELECT COUNT(*) FROM notes WHERE body LIKE 'a changed note%';")
        self.assertEqual(changed, [{"count": 200}])
        commits = self.rows("update_by_key", "SHOW EVENTS WHERE type = 'commit' LIMIT 200;")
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
