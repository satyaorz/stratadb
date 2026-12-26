"""Run one disposable database at a time. Only preload is shared between trials."""
import argparse
import copy
import datetime
import itertools
import json
import os
import pathlib
import select
import shutil
import subprocess
import tempfile
import time

from nodes import Group

FLUSH_BYTES = 1 << 20
MIN_FREE = 2 << 30
ENGINES = ("memory", "lsm")


def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")


def check_space(path):
    if shutil.disk_usage(path).free < MIN_FREE:
        raise RuntimeError(f"less than 2 GiB free on {path}")


def resources(group):
    cpu, rss = 0, 0
    for proc in group.nodes.values():
        if proc.poll() is not None:
            raise RuntimeError("server exited during measurement")
        info = pathlib.Path(f"/proc/{proc.pid}/stat").read_text().split()
        cpu += int(info[13]) + int(info[14])
        rss += int(info[23])
    disk = 0
    for p in group.root.glob("*/*"):
        if p.name == "raft.db" or p.suffix == ".wal":
            try:
                disk += p.stat().st_size
            except FileNotFoundError:
                pass  # a standalone LSM flush can retire a WAL during sampling
    return cpu / os.sysconf("SC_CLK_TCK"), rss * os.sysconf("SC_PAGE_SIZE"), disk


def progress(group):
    lines = group.cli("cluster", "status").splitlines()
    nodes = [dict(pair.split("=", 1) for pair in line.split()[1:]) for line in lines]
    leader, = [n for n in nodes if n["role"] in ("Standalone", "Leader")]
    return dict(leader=leader["id"], term=int(leader["term"]),
                snapshots=[int(n["snapshot"]) for n in nodes])


def command(group, keys):
    return ["bin/stratabench", "-addr", group.seeds, "-prefix", "trial/", "-keys", str(keys)]


def prepare(root, nodes, engine, keys):
    """Load once on temporary storage with normal RPCs, then stop every writer."""
    root.mkdir()
    with Group(root, nodes, engine=engine, flush_bytes=FLUSH_BYTES) as group:
        subprocess.run(command(group, keys) + ["-phase", "load"], check=True, timeout=300)
    return group


def clone(template, root):
    # Raft persists the exact peer addresses. Reuse them only after the
    # template's servers have exited and copy each voter's independent data.
    group = copy.copy(template)
    group.root, group.nodes = pathlib.Path(root), {}
    for i in range(len(template.rpc)):
        shutil.copytree(template.root / str(i), group.root / str(i))
    # Finish copying the preload to the target filesystem before startup.
    for directory, _, files in os.walk(root, topdown=False):
        for name in files:
            with open(os.path.join(directory, name), "rb") as f:
                os.fsync(f.fileno())
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return group


def measure(group, seconds, warmup, clients, reads, seed, keys, preloaded):
    before = progress(group)
    args = command(group, keys) + [
        "-clients", str(clients), "-reads", str(reads), "-seed", str(seed),
        "-warmup", f"{warmup}s", "-duration", f"{seconds}s",
        "-phase", "measure" if preloaded else "both"]
    with subprocess.Popen(args, text=True, stdout=subprocess.PIPE) as proc:
        try:
            if not select.select([proc.stdout], [], [], warmup + (60 if preloaded else 300))[0]:
                raise TimeoutError("preload or warmup timed out")
            if proc.stdout.readline().strip() != "ready":
                raise RuntimeError("preload or warmup failed")
            started = timestamp()
            deadline = time.monotonic() + seconds + 30
            cpu, peak, disk = resources(group)
            while proc.poll() is None:
                if time.monotonic() >= deadline:
                    raise TimeoutError("measurement timed out")
                check_space(group.root)
                peak = max(peak, resources(group)[1])
                time.sleep(0.05)
            end_cpu, rss, end_disk = resources(group)
            if proc.returncode:
                raise RuntimeError("load generator failed")
            row = json.load(proc.stdout)
            row.update(nodes=len(group.nodes), engine=group.engine, started_at=started,
                       cpu_seconds=round(end_cpu - cpu, 3), peak_rss_bytes=max(peak, rss),
                       log_growth_bytes=end_disk - disk, warmup_seconds=warmup,
                       duration_seconds=seconds, value_bytes=256,
                       flush_bytes=group.flush_bytes if group.engine == "lsm" else None,
                       before=before, after=progress(group))
            return row
        finally:
            if proc.poll() is None:
                proc.kill()


def run_trial(group, output, metadata, **workload):
    with group:
        row = measure(group, **workload)
        # Save a finished measurement even if process cleanup times out.
        row.update(metadata)
        print(json.dumps(row), file=output, flush=True)
        os.fsync(output.fileno())
        return row


def cases(engines, runs):
    return [(engine, nodes, clients, reads, seed)
            for seed, nodes, clients, reads, engine in
            itertools.product(range(41, 41 + runs), (1, 3), (1, 8, 32), (95, 50, 0), engines)]


def identity(row):
    return tuple(row[k] for k in ("engine", "nodes", "clients", "reads", "seed"))


def completed(path, expected, settings):
    seen = set()
    with path.open() as f:
        for line in f:
            row = json.loads(line)
            key = identity(row)
            if not line.endswith("\n") or key not in expected or key in seen:
                raise ValueError(f"incomplete, duplicate or unexpected trial {key}")
            flush = FLUSH_BYTES if row["engine"] == "lsm" else None
            if row["flush_bytes"] != flush or any(row.get(k) != v for k, v in settings.items()):
                raise ValueError(f"settings or revision changed for {key}")
            seen.add(key)
    return seen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--full", action="store_true")
    modes.add_argument("--disk-probe", action="store_true")
    modes.add_argument("--preview", action="store_true", help="exercise full preload with short disk trials")
    parser.add_argument("--engine", choices=(*ENGINES, "both"), default="memory")
    parser.add_argument("--resume", type=pathlib.Path, help="append missing full trials to this result")
    args = parser.parse_args()
    if args.resume and not args.full:
        parser.error("--resume requires --full")
    engines = ENGINES if args.engine == "both" else (args.engine,)
    seconds, warmup, runs = (60, 10, 3) if args.full else (2, 1, 1)
    trials = cases(engines, runs)
    keys = 10000
    preloaded = args.full or args.preview
    if args.disk_probe or args.preview:
        if args.disk_probe:
            seconds, keys = 5, 32
        trials = [(e, n, 1, 50, 41) for n in (1, 3) for e in engines]
    directory = pathlib.Path("artifacts")
    directory.mkdir(exist_ok=True)
    data = directory if preloaded or args.disk_probe else pathlib.Path(tempfile.gettempdir())
    storage = subprocess.check_output(["stat", "-f", "-c", "%T", str(data)], text=True).strip()
    if args.full and storage in ("ramfs", "tmpfs"):
        parser.error("full trials need a disk-backed artifacts directory")
    result = args.resume or directory / f"matrix-{time.time_ns()}.jsonl"
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain"]))
    metadata = dict(commit=commit, dirty=dirty, filesystem=storage)
    settings = dict(metadata, duration_seconds=seconds, warmup_seconds=warmup, keys=keys, value_bytes=256)
    done = completed(result, trials, settings) if args.resume else set()
    print("Storage filesystem", storage, "| saving to", result, flush=True)
    templates = {}
    with result.open("a" if args.resume else "x") as out, tempfile.TemporaryDirectory() as scratch:
        for i, key in enumerate(trials, 1):
            if key in done:
                continue
            engine, nodes, clients, reads, seed = key
            check_space(data)
            if preloaded and (engine, nodes) not in templates:
                root = pathlib.Path(scratch) / f"{engine}-{nodes}"
                templates[engine, nodes] = prepare(root, nodes, engine, keys)
            with tempfile.TemporaryDirectory(dir=data) as root:
                group = (clone(templates[engine, nodes], root) if preloaded else
                         Group(root, nodes, engine=engine, flush_bytes=FLUSH_BYTES))
                row = run_trial(group, out, metadata, seconds=seconds, warmup=warmup, clients=clients,
                                reads=reads, seed=seed, keys=keys, preloaded=preloaded)
            print(f"{i}/{len(trials)} {engine} {nodes} nodes {clients} workers {reads}% reads "
                  f"{row['completed_per_second']:.0f} ops/s {row['errors']} errors "
                  f"{row['unknown']} unknown, {row['warmup_errors']} warmup errors", flush=True)


if __name__ == "__main__":
    main()
