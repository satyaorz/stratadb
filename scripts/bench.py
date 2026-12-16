"""Single-host matrix. Quick runs use temporary storage. Record filesystem type for every run."""
import argparse
import itertools
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import time

from nodes import Group


def resources(group):
    cpu, rss = 0, 0
    for proc in group.nodes.values():
        info = pathlib.Path(f"/proc/{proc.pid}/stat").read_text().split()
        cpu += int(info[13]) + int(info[14])
        rss += int(info[23])
    disk = sum(p.stat().st_size for p in group.root.glob("*/*")
               if p.name in ("raft.db", "commands.wal"))
    return cpu / os.sysconf("SC_CLK_TCK"), rss * os.sysconf("SC_PAGE_SIZE"), disk


def measure(group, seconds, warmup, clients, reads, seed, keys):
    args = ["bin/stratabench", "-addr", group.seeds, "-prefix", "trial/",
            "-clients", str(clients), "-keys", str(keys), "-reads", str(reads), "-seed", str(seed),
            "-warmup", f"{warmup}s", "-duration", f"{seconds}s"]
    with subprocess.Popen(args, text=True, stdout=subprocess.PIPE) as proc:
        try:
            if proc.stdout.readline().strip() != "ready":
                raise RuntimeError("preload or warmup failed")
            cpu, peak, disk = resources(group)
            while proc.poll() is None:
                peak = max(peak, resources(group)[1])
                time.sleep(0.05)
            end_cpu, rss, end_disk = resources(group)
            if proc.returncode:
                raise RuntimeError("load generator failed")
            row = json.load(proc.stdout)
            row.update(nodes=len(group.nodes), cpu_seconds=end_cpu-cpu,
                       peak_rss_bytes=max(peak, rss), log_growth_bytes=end_disk-disk,
                       warmup_seconds=warmup)
            return row
        finally:
            if proc.poll() is None:
                proc.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--full", action="store_true")
    modes.add_argument("--disk-probe", action="store_true")
    args = parser.parse_args()
    seconds, warmup, runs = (60, 10, 3) if args.full else (2, 1, 1)
    cases = itertools.product(range(runs), (1, 3), (1, 8, 32), (95, 50, 0))
    keys = 10000
    if args.disk_probe:
        seconds, keys = 5, 32
        cases = [(0, n, 1, 50) for n in (1, 3)]
    directory = pathlib.Path("artifacts")
    directory.mkdir(exist_ok=True)
    data = directory if args.full or args.disk_probe else pathlib.Path(tempfile.gettempdir())
    storage = subprocess.check_output(["stat", "-f", "-c", "%T", str(data)], text=True).strip()
    print("Storage filesystem", storage)
    result = directory / f"matrix-{time.time_ns()}.jsonl"
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    print("Saving measurements to", result, flush=True)
    with result.open("w") as out:
        for rep, nodes, clients, reads in cases:
            if shutil.disk_usage(data).free < 2 * 1024 ** 3:
                raise RuntimeError("less than 2 GiB free for next trial")
            with tempfile.TemporaryDirectory(dir=data) as root, Group(root, nodes) as g:
                row = measure(g, seconds, warmup, clients, reads, 41 + rep, keys)
                row["filesystem"] = storage
                row["commit"] = commit
                print(json.dumps(row), file=out, flush=True)
                print(f"{nodes} nodes {clients} workers {reads}% reads "
                      f"{row['completed_per_second']:.0f} ops/s "
                      f"{row['errors']} errors", flush=True)
