import json
import tempfile
import unittest
from pathlib import Path

from bench import ENGINES, FLUSH_BYTES, cases, clone, completed
from nodes import Group


class MatrixTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "results.jsonl"
        self.trials = cases(ENGINES, 3)
        self.settings = dict(commit="abc", filesystem="btrfs", keys=10000)
        self.row = dict(self.settings, engine="lsm", nodes=3, clients=8, reads=95,
                        seed=42, flush_bytes=FLUSH_BYTES)

    def test_complete_schedule(self):
        self.assertEqual(len(self.trials), 108)
        self.assertEqual(len(set(self.trials)), 108)
        self.path.write_text(json.dumps(self.row) + "\n")
        self.assertEqual(completed(self.path, self.trials, self.settings), {("lsm", 3, 8, 95, 42)})

    def test_resume_rejects_bad_rows(self):
        line = json.dumps(self.row) + "\n"
        for data in (line * 2, line.rstrip(), line.replace("abc", "old"),
                     line.replace("10000", "32"), line.replace('"seed": 42', '"seed": 0')):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.path.write_text(data)
                completed(self.path, self.trials, self.settings)

    def test_fresh_copy_is_independent(self):
        base = self.root / "base"
        (base / "0").mkdir(parents=True)
        (base / "0/commands.wal").write_bytes(b"loaded")
        group = Group(base, 1)
        first = clone(group, self.root / "first")
        (first.root / "0/commands.wal").write_bytes(b"mutated")
        next_group = clone(group, self.root / "next")
        self.assertEqual((next_group.root / "0/commands.wal").read_bytes(), b"loaded")
        self.assertEqual(first.seeds, next_group.seeds)
        self.assertIsNot(first.nodes, next_group.nodes)
