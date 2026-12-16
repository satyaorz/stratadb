"""Smoke test the compiled server and CLI on an OS-assigned loopback port."""
import subprocess
import tempfile
from contextlib import contextmanager


@contextmanager
def server(directory):
    proc = subprocess.Popen(
        ["bin/stratad", "-addr", "127.0.0.1:0", "-data", directory],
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


with tempfile.TemporaryDirectory() as data:
    with server(data) as cli:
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
    with server(data) as cli:
        check(cli, "get", "deploy/api", expected=f"value={winner} revision=2")
        check(cli, "del", "deploy/api", expected="deleted=true revision=3")
        check(cli, "get", "deploy/api", expected="key missing", code=2)
