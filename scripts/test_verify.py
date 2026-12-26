import json
import unittest
from pathlib import Path

from verify import verify


class TimelineTest(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "docs/results/failover-17.jsonl"
        self.events = [json.loads(line) for line in path.read_text().splitlines()]

    def test_lost_reply_is_not_a_confirmation(self):
        self.assertIn("12 verified writes | 1 unknown", verify(self.events))

    def test_engine_label(self):
        self.assertTrue(verify(self.events).startswith("memory seed"))
        self.events[0]["engine"] = "lsm"
        self.assertTrue(verify(self.events).startswith("lsm seed"))
        self.events[0]["engine"] = "typo"
        with self.assertRaisesRegex(ValueError, "storage engine"):
            verify(self.events)

    def test_two_cas_winners(self):
        self.events[2].update(code=0, reply="applied=true revision=2")
        with self.assertRaisesRegex(ValueError, "one successful CAS"):
            verify(self.events)

    def test_missing_write(self):
        del self.events[5]
        with self.assertRaisesRegex(ValueError, "missing or reordered"):
            verify(self.events)

    def test_stale_read(self):
        read = next(e for e in self.events if e.get("id") == "read-batch/0")
        read["reply"] = "value=stale revision=3"
        with self.assertRaisesRegex(ValueError, "readback"):
            verify(self.events)

    def test_false_timing(self):
        elected = next(e for e in self.events if "recovery_ms" in e)
        elected["recovery_ms"] = 1
        with self.assertRaisesRegex(ValueError, "recovery time"):
            verify(self.events)

    def test_equal_but_incorrect_hashes(self):
        self.events[-1]["digests"] = ["0" * 64] * 3
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            verify(self.events)

    def test_unaccounted_event(self):
        self.events.insert(6, dict(self.events[1]))
        with self.assertRaisesRegex(ValueError, "unexpected event"):
            verify(self.events)

    def test_cas_loser_precedes_winner(self):
        loser, winner = self.events[2:4]
        loser["return_ns"] = winner["call_ns"] - 1
        with self.assertRaisesRegex(ValueError, "CAS timing"):
            verify(self.events)

    def test_marker_predates_reads(self):
        self.events[-2]["call_ns"] = 0
        with self.assertRaisesRegex(ValueError, "marker timing"):
            verify(self.events)

    def test_impossible_marker_index(self):
        self.events[-1]["marker_index"] = 1
        with self.assertRaisesRegex(ValueError, "marker index"):
            verify(self.events)

    def test_misplaced_kill(self):
        kill = next(e for e in self.events if "kill" in e)
        self.events.remove(kill)
        self.events.insert(-2, kill)
        with self.assertRaisesRegex(ValueError, "kill"):
            verify(self.events)
