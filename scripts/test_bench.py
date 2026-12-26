import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from bench import ENGINES, FLUSH_BYTES, cases, clone, completed, run_trial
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

    def test_slow_teardown_signals_every_node(self):
        group = Group(self.root)
        slow, fast = Mock(), Mock()
        slow.wait.side_effect = subprocess.TimeoutExpired("server", 30)
        group.nodes = {0: slow, 1: fast}
        with self.assertRaises(subprocess.TimeoutExpired):
            group.close()
        fast.kill.assert_called_once()
        fast.wait.assert_called_once()
        self.assertEqual(group.nodes, {0: slow})

    def test_cleanup_failure_keeps_measured_row(self):
        group = MagicMock()
        group.__exit__.side_effect = subprocess.TimeoutExpired("server", 30)
        with self.path.open("w") as output, patch("bench.measure", return_value=dict(self.row)):
            with self.assertRaises(subprocess.TimeoutExpired):
                run_trial(group, output, {"dirty": False})
        saved = json.loads(self.path.read_text())
        self.assertEqual(saved["seed"], 42)
        self.assertFalse(saved["dirty"])
