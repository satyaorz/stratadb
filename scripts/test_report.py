import datetime
import itertools
import unittest

from report import report, validate


class ReportTest(unittest.TestCase):
    def setUp(self):
        # Synthetic data for the checker only. The three rates have a
        # different median and mean, as do the per-trial read latencies.
        self.engines = ("memory", "lsm")
        self.rows = []
        start = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
        for engine, nodes, clients, mix, seed in itertools.product(
                self.engines, (1, 3), (1, 8, 32), (95, 50, 0), (41, 42, 43)):
            rate = {41: 100, 42: 500, 43: 200}[seed]
            gets = rate * 60 * mix // 100
            p95 = rate * 10 if gets else 0
            obs = dict(leader="local" if nodes == 1 else "n1", term=0, snapshots=[0] * nodes)
            self.rows.append(dict(
                engine=engine, nodes=nodes, clients=clients, reads=mix, seed=seed,
                keys=10000, value_bytes=256, flush_bytes=1048576 if engine == "lsm" else None,
                filesystem="btrfs", commit="a" * 40, dirty=False,
                started_at=start.isoformat(), seconds=60, duration_seconds=60, warmup_seconds=10,
                get=dict(Count=gets, P50us=p95 // 2, P95us=p95, P99us=p95),
                put=dict(Count=rate * 60 - gets, P50us=10, P95us=15, P99us=50),
                completed_per_second=rate, errors=0, unknown=0, warmup_errors=0, warmup_unknown=0,
                cpu_seconds=3.5, peak_rss_bytes=4096, log_growth_bytes=-256, before=obs, after=obs))
            start += datetime.timedelta(seconds=71)

    def test_report_preserves_errors(self):
        self.rows[1].update(errors=3, unknown=2, warmup_errors=1)
        text = report(self.rows, self.engines)
        self.assertIn("| memory | 1 | 1 | 95% | 200.0 | 2.000 | 0.015 | 3 | 2 |", text)
        self.assertIn("| Warm-up | 1 | 0 |", text)

    def test_missing_or_duplicate(self):
        for rows in (self.rows[:-1], self.rows[1:] + self.rows[1:2]):
            with self.assertRaises(ValueError):
                validate(rows, self.engines)

    def test_reject_misleading_trials(self):
        for changes in (dict(completed_per_second=2000), dict(unknown=1), dict(filesystem="tmpfs"),
                        dict(seconds=1), dict(commit="b" * 40), dict(dirty=True),
                        dict(started_at=self.rows[1]["started_at"]),
                        dict(get=dict(self.rows[0]["get"], P99us=0))):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate([dict(self.rows[0], **changes)] + self.rows[1:], self.engines)
