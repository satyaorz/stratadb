"""Run compiled nodes on private loopback ports with independent data directories."""
import argparse
import contextlib
import pathlib
import socket
import subprocess
import tempfile
import time


def wait_for(probe, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.05)
    raise TimeoutError("condition did not become true")


class Group:
    def __init__(self, root, count=3, binary="bin/stratad", engine="memory", flush_bytes=None):
        self.engine = engine
        self.flush_bytes = flush_bytes
        self.binary = binary
        self.root = pathlib.Path(root)
        with contextlib.ExitStack() as stack:
            def address():
                sock = stack.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                return "127.0.0.1:%d" % sock.getsockname()[1]

            self.rpc = [address() for _ in range(count)]
            self.peers = ",".join(f"n{i}={a}@{address()}" for i, a in enumerate(self.rpc))
        self.nodes = {}
        self.seeds = ",".join(self.rpc)

    def start(self, i):
        args = [self.binary, "-addr", self.rpc[i], "-data", str(self.root / str(i))]
        args.extend(["-engine", self.engine])
        if self.engine == "lsm" and self.flush_bytes is not None:
            args.extend(["-flush-bytes", str(self.flush_bytes)])
        if len(self.rpc) > 1:
            args.extend(["-id", f"n{i}", "-peers", self.peers])
            if i == 0:
                args.append("-bootstrap")
        with open(self.root / f"{i}.log", "a") as log:
            p = self.nodes[i] = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=log, text=True)
        if p.stdout.readline().strip() != self.rpc[i]:
            raise RuntimeError(f"node {i} failed to start")
        p.stdout.close()

    def kill(self, i):
        p = self.nodes[i]
        p.kill()
        p.wait(timeout=5)
        del self.nodes[i]

    def cli(self, *args, seed=None, timeout="4s", success=True):
        p = subprocess.run(["bin/strata", "-addr", seed or self.seeds, "-timeout", timeout, *args],
                           text=True, capture_output=True, timeout=8)
        if (p.returncode == 0) != success:
            raise RuntimeError(f"{args}: unexpected exit {p.returncode} {p.stdout} {p.stderr}")
        return p.stdout.strip()

    def leader(self):
        for i in self.nodes:
            status = self.cli("cluster", "status", seed=self.rpc[i])
            if "role=Leader" in status or "role=Standalone" in status:
                return i + 1  # wait_for requires a truthy value
        return None

    def __enter__(self):
        try:
            for i in range(len(self.rpc)):
                self.start(i)
            wait_for(self.leader)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        # Signal every process before waiting. A server blocked on disk
        # teardown must not leave its peers running in a deleted directory.
        for p in self.nodes.values():
            p.kill()
        failure = None
        for i, p in list(self.nodes.items()):
            try:
                p.wait(timeout=30)
                del self.nodes[i]
            except subprocess.TimeoutExpired as exc:
                failure = exc
        if failure is not None:
            raise failure

    def __exit__(self, exc, *_):
        self.close()
        if exc:
            for path in self.root.glob("*.log"):
                print(path.read_text()[-3000:])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["memory", "lsm"], default="memory")
    with tempfile.TemporaryDirectory() as root, Group(root, engine=parser.parse_args().engine, flush_bytes=1) as g:
        print(g.cli("cluster", "status"))
        for i, a in enumerate(g.rpc):
            reply = g.cli("set", "config", str(i), seed=a)
            if reply != f"revision={i+1}":
                raise RuntimeError(f"incorrect write receipt: {reply}")
        leader = g.leader() - 1
        g.kill(leader)
        print("Stopped leader", leader)
        new = wait_for(g.leader) - 1
        reply = g.cli("get", "config", seed=g.rpc[new])
        if reply != "value=2 revision=3":
            raise RuntimeError(f"incorrect read after failover: {reply}")
        print("New leader", new, "returned confirmed value")
        g.kill(next(i for i in g.nodes if i != new))
        g.cli("set", "config", "bad", timeout="800ms", seed=g.rpc[new], success=False)
        g.cli("get", "config", timeout="800ms", seed=g.rpc[new], success=False)
        print("Minority denied fresh writes and reads")
