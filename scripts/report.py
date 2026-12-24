"""Validate a full StrataDB disk matrix and summarize matched repetitions."""
import argparse
import datetime
import itertools
import json
import math
import pathlib
import re
import statistics
import sys


def require(ok, message):
    if not ok:
        raise ValueError(message)


def natural(value):
    return type(value) is int and value >= 0


def check_latency(sample):
    count = sample["Count"]
    times = [sample[f"P{p}us"] for p in (50, 95, 99)]
    require(natural(count) and all(map(natural, times)) and times == sorted(times),
            "invalid sample count or unordered latency percentiles")
    require(count or not any(times), "latency for an empty sample")
    return count


def check_row(row):
    require(row["dirty"] is False and re.fullmatch("[0-9a-f]{40}", row["commit"]),
            "expected a clean source revision")
    require(row["filesystem"] and row["filesystem"] not in ("tmpfs", "ramfs"),
            "expected disk storage")
    require((row["keys"], row["value_bytes"], row["warmup_seconds"], row["duration_seconds"])
            == (10000, 256, 10, 60), "unexpected workload")
    require(row["flush_bytes"] == (1048576 if row["engine"] == "lsm" else None),
            "unexpected flush threshold")
    for prefix in ("", "warmup_"):
        errors, unknown = row[prefix + "errors"], row[prefix + "unknown"]
        require(natural(errors) and natural(unknown) and unknown <= errors, "invalid error counts")
    reads, writes = check_latency(row["get"]), check_latency(row["put"])
    require(reads + writes + row["errors"] > 0, "empty trial")
    require(row["reads"] or reads == 0, "read in write-only trial")
    seconds = row["seconds"]
    require(math.isfinite(seconds) and 60 <= seconds <= 90, "invalid measurement duration")
    require(math.isclose((reads + writes) / seconds, row["completed_per_second"], rel_tol=1e-9),
            "throughput disagrees with successful operation count")
    require(math.isfinite(row["cpu_seconds"]) and row["cpu_seconds"] >= 0 and
            natural(row["peak_rss_bytes"]) and row["peak_rss_bytes"] > 0 and
            type(row["log_growth_bytes"]) is int, "invalid resource samples")
    for phase in ("before", "after"):
        obs = row[phase]
        leaders = ("local",) if row["nodes"] == 1 else ("n0", "n1", "n2")
        require(obs["leader"] in leaders and natural(obs["term"]) and
                len(obs["snapshots"]) == row["nodes"] and all(map(natural, obs["snapshots"])),
                "invalid server observations")
    require(row["before"]["term"] <= row["after"]["term"], "term moved backwards")
    when = datetime.datetime.fromisoformat(row["started_at"])
    require(when.tzinfo is not None, "missing measurement timezone")
    return when


def validate(rows, engines):
    expected = set(itertools.product(engines, (1, 3), (1, 8, 32), (95, 50, 0), (41, 42, 43)))
    source = set()
    previous_end = None
    for i, row in enumerate(rows, 1):
        key = tuple(row[k] for k in ("engine", "nodes", "clients", "reads", "seed"))
        require(key in expected, f"row {i} duplicates a trial or has unexpected parameters {key}")
        expected.remove(key)
        source.add((row["commit"], row["filesystem"]))
        try:
            start = check_row(row)
        except ValueError as exc:
            raise ValueError(f"row {i} {key}: {exc}") from exc
        require(previous_end is None or start >= previous_end, f"overlapping windows at row {i}")
        previous_end = start + datetime.timedelta(seconds=row["seconds"])
    require(not expected, f"missing {len(expected)} trials")
    require(len(source) == 1, "mixed source revisions or filesystems")


def median_latency(group, op):
    if any(not r[op]["Count"] for r in group):
        return "—"
    return f'{statistics.median(r[op]["P95us"] for r in group) / 1000:.3f}'


def report(rows, engines):
    validate(rows, engines)
    total = sum(r["get"]["Count"] + r["put"]["Count"] for r in rows)
    errors = sum(r["errors"] for r in rows)
    unknown = sum(r["unknown"] for r in rows)
    warmup = sum(r["warmup_errors"] for r in rows)
    warmup_unknown = sum(r["warmup_unknown"] for r in rows)
    terms = sum(r["before"]["term"] != r["after"]["term"] for r in rows)
    snapshots = sum(r["before"]["snapshots"] != r["after"]["snapshots"] for r in rows)
    lines = [
        "# Full disk measurements", "",
        f'{len(rows)} trials on `{rows[0]["filesystem"]}` at commit `{rows[0]["commit"]}`.',
        f'{total:,} operations completed successfully during measurement.', "",
        "| Phase | Errors | Of which unknown |",
        "| --- | ---: | ---: |",
        f"| Warm-up | {warmup:,} | {warmup_unknown:,} |",
        f"| Measurement | {errors:,} | {unknown:,} |", "",
        f'The observed leader term changed in {terms} trials. At least one snapshot index '
        f'changed in {snapshots} trials. Observations bracket warm-up and measurement.', "",
        "Each row summarizes three seeds. Throughput and latency columns show the median "
        "of the three per-trial results. Error counts are sums. A dash indicates that at "
        "least one trial had no samples for that operation.", "",
        "| Engine | Nodes | Clients | Reads | Ops/s | Get p95 (ms) | Put p95 (ms) | Errors | Unknown |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for clients, reads, nodes, engine in itertools.product((1, 8, 32), (95, 50, 0), (1, 3), engines):
        group = [r for r in rows if (r["engine"], r["nodes"], r["clients"], r["reads"]) ==
                 (engine, nodes, clients, reads)]
        rate = statistics.median(r["completed_per_second"] for r in group)
        lines.append(f"| {engine} | {nodes} | {clients} | {reads}% | {rate:,.1f} | "
                     f"{median_latency(group, 'get')} | {median_latency(group, 'put')} | "
                     f"{sum(r['errors'] for r in group)} | {sum(r['unknown'] for r in group)} |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix", type=pathlib.Path)
    parser.add_argument("--engine", choices=("memory", "lsm", "both"), default="both")
    parser.add_argument("--check", type=pathlib.Path, help="check a saved report for drift")
    args = parser.parse_args()
    engines = ("memory", "lsm") if args.engine == "both" else (args.engine,)
    try:
        rows = [json.loads(line) for line in args.matrix.read_text().splitlines()]
        result = report(rows, engines)
        if args.check:
            require(args.check.read_text() == result, "saved report disagrees with measurements")
            print(f"Verified {len(rows)} trials and {args.check}")
        else:
            print(result, end="")
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        sys.exit(f"Invalid benchmark data: {exc}")
