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
