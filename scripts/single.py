"""Smoke test the compiled server and CLI on an OS-assigned loopback port."""
import argparse
import pathlib
import subprocess
import tempfile
from contextlib import contextmanager


@contextmanager
def server(directory, *options):
    proc = subprocess.Popen(
        ["bin/stratad", "-addr", "127.0.0.1:0", "-data", directory, *options],
        text=True, stdout=subprocess.PIPE,
    )
    try:
        address = proc.stdout.readline().strip()
        if not address:
            raise RuntimeError("server startup failed")
        yield ["bin/strata", "-addr", address]
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=6)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise


def check(cli, *args, expected, code=0):
    result = subprocess.run(cli + list(args), capture_output=True, text=True, timeout=8)
    line = (result.stdout + result.stderr).strip()
    print(*args, "=>", line)
    if result.returncode != code or expected not in line:
        raise RuntimeError(f"expected {expected!r} and exit {code}, got {result}")


def demo(data, lsm):
    # A one-byte threshold forces one table per successful mutation.
    options = ("-engine", "lsm", "-flush-bytes", "1") if lsm else ()
    with server(data, *options) as cli:
        check(cli, "cluster", "status", expected="role=Standalone")
        check(cli, "set", "deploy/api", "v41", expected="revision=1")
        racers = {
            value: subprocess.Popen(
                cli + ["cas", "deploy/api", "--if-revision", "1", "--value", value],
                stdout=subprocess.PIPE, text=True,
            ) for value in ("v42", "v40")
        }
        for value, process in racers.items():
            print("cas", value, "=>", process.communicate(timeout=8)[0].strip())
        if sorted(p.returncode for p in racers.values()) != [0, 3]:
            raise RuntimeError("expected exactly one successful CAS")
        winner = next(value for value, p in racers.items() if p.returncode == 0)
    print("Restarting with the same data directory")
    with server(data, *options) as cli:
        check(cli, "get", "deploy/api", expected=f"value={winner} revision=2")
        check(cli, "del", "deploy/api", expected="deleted=true revision=3")
        check(cli, "get", "deploy/api", expected="key missing", code=2)
        if not lsm:
            return
        check(cli, "set", "region", "west", expected="revision=4")
        tables = list(pathlib.Path(data).glob("*.sst"))
        if len(tables) != 4:
            raise RuntimeError(f"expected four tables, got {tables}")
        check(cli, "set", "environment", "testing", expected="revision=5")
        if len(list(pathlib.Path(data).glob("*.sst"))) != 1:
            raise RuntimeError("full compaction did not retire the older tables")
        print("Four tables and a fifth update compacted into one table.")

    # Resume with the default threshold so the next update stays in the WAL.
    with server(data, "-engine", "lsm") as cli:
        check(cli, "get", "deploy/api", expected="key missing", code=2)
        check(cli, "cas", "region", "--if-revision", "4", "--value", "east",
              expected="applied=true revision=6")
    print("Checking the compacted table and the new WAL after another restart")
    with server(data, "-engine", "lsm") as cli:
        check(cli, "get", "deploy/api", expected="key missing", code=2)
        check(cli, "get", "region", expected="value=east revision=6")
        check(cli, "get", "environment", expected="value=testing revision=5")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--lsm", action="store_true")
    with tempfile.TemporaryDirectory() as data:
        demo(data, parser.parse_args().lsm)
