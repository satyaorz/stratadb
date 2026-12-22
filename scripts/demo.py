"""Exercise the compiled lab server with a real leader process kill."""
import argparse
import concurrent.futures
import json
import os
import pathlib
import random
import signal
import subprocess
import tempfile
import time

from nodes import Group, wait_for
from verify import verify


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def trial(seed, output, engine="memory"):
    rng = random.Random(seed)
    start = time.monotonic_ns()

    def now():
        return time.monotonic_ns() - start

    with tempfile.TemporaryDirectory() as root, Group(
            root, binary="bin/stratad-lab", engine=engine, flush_bytes=1) as g:
        def request(op_id, *args, timeout="4s"):
            event = dict(id=op_id, args=args, call_ns=now())
            p = subprocess.run(["bin/strata", "-addr", g.seeds, "-timeout", timeout, *args],
                               text=True, capture_output=True, timeout=7)
            event.update(return_ns=now(), code=p.returncode,
                         reply=p.stdout.strip(), error=p.stderr.strip())
            return event

        def checked(op_id, *args):
            event = request(op_id, *args)
            record(event)
            require(event["code"] == 0, event)
            return event["reply"]

        def record(event):
            output.write(json.dumps(event) + "\n")
            output.flush()

        leader = g.leader() - 1
        record(dict(seed=seed, engine=engine, leader=leader, time_ns=now()))
        print(g.cli("cluster", "status"))
        require(checked("initial", "set", "deploy/api", "v41") == "revision=1", "bad initial state")
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(request, v, "cas", "deploy/api", "--if-revision", "1",
                                "--value", v) for v in ("v42", "v40")]
            race = [f.result() for f in jobs]
            for result in race:
                record(result)
            require(sorted(r["code"] for r in race) == [0, 3], race)
            winner = next(r["id"] for r in race if r["code"] == 0)
            print(f"Two clients raced. {winner} won at revision 2.")
            acknowledged, unknown, rejected = {}, [], []
            kill_at = rng.randrange(3, 8)
            killed = resumed = None
            for i in range(60):
                key, value = f"batch/{i}", str(rng.getrandbits(32))
                future = pool.submit(request, i, "set", key, value, timeout="450ms")
                if i == kill_at:
                    time.sleep(rng.uniform(0, 0.009))
                    killed = now()
                    g.kill(leader)
                    record(dict(kill=leader, time_ns=killed))
                    print(f"Killed n{leader} during the write stream.")
                event = future.result()
                record(event)
                if event["code"] == 0:
                    acknowledged[key] = value
                    if killed and event["call_ns"] > killed and resumed is None:
                        resumed = (event["return_ns"] - killed) / 1e6
                elif "outcome unknown" in event["error"]:
                    unknown.append(i)
                elif "no reachable leader" in event["error"]:
                    rejected.append(i)
                else:
                    raise RuntimeError(event)
                if resumed and len(acknowledged) >= kill_at + 5:
                    break
            require(resumed is not None, "majority did not resume writes")
        new = wait_for(g.leader) - 1
        record(dict(leader=new, time_ns=now(), recovery_ms=resumed))
        print(f"n{new} elected. First post-kill write acknowledged after {resumed:.1f} ms.")
        require(checked("winner", "get", "deploy/api") == f"value={winner} revision=2", "lost CAS")
        for key, value in acknowledged.items():
            reply = checked("read-" + key, "get", key)
            require(reply.startswith(f"value={value} revision="), f"lost acknowledged key {key}")
        print(f"Verified {len(acknowledged)} acknowledged writes. "
              f"Unknown outcomes {len(unknown)}, unavailable {len(rejected)}.")
        g.start(leader)
        checked("marker", "set", "end", "done")
        def progress(i, field):
            line = g.cli("cluster", "status", seed=g.rpc[i])
            return int(line.split(field + "=")[1].split()[0])
        index = progress(new, "committed")
        wait_for(lambda: all(progress(i, "applied") >= index for i in g.nodes))
        for proc in g.nodes.values():
            proc.send_signal(signal.SIGUSR1)
        files = [g.root / str(i) / "digest" for i in g.nodes]
        wait_for(lambda: all(p.exists() for p in files))
        digests = [p.read_text() for p in files]
        require(len(set(digests)) == 1, digests)
        print(f"All three replicas agree at log index {index}. SHA-256 {digests[0]}")
        record(dict(marker_index=index, digests=digests, verified=len(acknowledged),
                    unknown=unknown, unavailable=rejected))
        return resumed


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["memory", "lsm"], default="memory")
    engine = parser.parse_args().engine
    directory = pathlib.Path("artifacts")
    directory.mkdir(exist_ok=True)
    seed = int(os.getenv("SEED", "41"))
    label = "lsm-" if engine == "lsm" else ""
    path = directory / f"failover-{label}{seed}-{time.time_ns()}.jsonl"
    print(f"Seed {seed}, timeline in {path}", flush=True)
    with path.open("w") as output:
        trial(seed, output, engine)
    with path.open() as trace:
        print(verify([json.loads(line) for line in trace]))
