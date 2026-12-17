"""Independently check a StrataDB demo timeline using only Python's standard library."""
import argparse
import base64
import hashlib
import json
import pathlib
import re
import sys


def check(condition, message):
    if not condition:
        raise ValueError(message)


def revision(event):
    match = re.fullmatch(r"revision=([1-9][0-9]*)", event["reply"])
    check(event["code"] == 0 and match, f"invalid write receipt for {event['id']}")
    return int(match[1])


def state_digest(entries, final):
    """Mirror the v1 snapshot wire format in internal/kv/snapshot.go for ASCII demo data."""
    records = {
        key: {"Revision": rev, "Value": base64.b64encode(value.encode()).decode()}
        for key, (value, rev) in sorted(entries.items())
    }
    image = {"Version": 1, "Revision": final, "Entries": records}
    body = json.dumps(image, separators=(",", ":")).encode() + b"\n"
    return hashlib.sha256(body + hashlib.sha256(body).digest()).hexdigest()


def verify(events):
    start, initial, first, second, *rest, summary = events
    check(initial["args"] == ["set", "deploy/api", "v41"] and revision(initial) == 1,
          "unexpected initial deployment")
    check({first["id"], second["id"]} == {"v40", "v42"}, "expected both clients")
    winner, loser = sorted([first, second], key=lambda e: e["code"])
    for event in (winner, loser):
        check(event["args"] == ["cas", "deploy/api", "--if-revision", "1", "--value", event["id"]],
              "CAS did not use the same starting revision")
    check((winner["code"], winner["reply"]) == (0, "applied=true revision=2") and
          (loser["code"], loser["reply"]) == (3, "applied=false current_revision=2"),
          "expected exactly one successful CAS")

    # Calls straddling the kill may finish after it. Only fresh writes count for recovery.
    kill, = [e for e in rest if "kill" in e]
    elected, = [e for e in rest if "recovery_ms" in e]
    check(start["leader"] == kill["kill"] != elected["leader"], "leader did not change")
    check(start["time_ns"] < kill["time_ns"] < elected["time_ns"], "invalid election times")
    writes = [e for e in rest if type(e.get("id")) is int]
    check(len(writes) <= 60, "unexpected demo size")
    acknowledged, unknown, unavailable = {}, {}, []
    recovery = None
    previous = max(first["return_ns"], second["return_ns"])
    last_rev = 2
    for i, event in enumerate(writes):
        key = f"batch/{i}"
        op, actual, value = event["args"]
        check((event["id"], op, actual) == (i, "set", key), f"missing or reordered {key}")
        check(previous <= event["call_ns"] <= event["return_ns"], f"invalid timing for {key}")
        previous = event["return_ns"]
        if event["code"] == 0:
            rev = revision(event)
            check(last_rev < rev <= 3 + i, f"invalid revision for {key}")
            last_rev = rev
            acknowledged[key] = (value, rev)
            if recovery is None and event["call_ns"] > kill["time_ns"]:
                recovery = (event["return_ns"] - kill["time_ns"]) / 1e6
        elif "outcome unknown" in event["error"]:
            unknown[i] = value
        elif "no reachable leader" in event["error"]:
            unavailable.append(i)
        else:
            raise ValueError(f"unexpected error for {key}")
    check(recovery is not None and recovery == elected["recovery_ms"], "incorrect recovery time")
    check(previous <= elected["time_ns"], "election observation predates writes")
    check((list(unknown), unavailable, len(acknowledged)) ==
          (summary["unknown"], summary["unavailable"], summary["verified"]), "incorrect counts")

    entries = {"deploy/api": (winner["id"], 2), **acknowledged}
    reads = [e for e in rest if e.get("args", [])[:1] == ["get"]]
    check(len(reads) == len(entries), "incorrect number of verification reads")
    for event, (key, (value, rev)) in zip(reads, entries.items()):
        check(event["args"] == ["get", key] and event["code"] == 0 and
              event["reply"] == f"value={value} revision={rev}" and
              elected["time_ns"] <= event["call_ns"] <= event["return_ns"],
              f"missing or incorrect readback of {key}")

    marker = rest[-1]
    check(marker["args"] == ["set", "end", "done"], "missing final marker")
    final = revision(marker)
    check(last_rev < final <= 3 + len(writes), "invalid marker revision")
    entries["end"] = ("done", final)
    # Revision 1 was overwritten. A single lost reply may explain one gap.
    # Do not count that command as acknowledged, even when its bytes survived.
    gaps = set(range(2, final)) - {rev for _, rev in entries.values()}
    if gaps:
        check(len(gaps) == len(unknown) == 1, "cannot uniquely reconstruct missing revisions")
        index, value = next(iter(unknown.items()))
        entries[f"batch/{index}"] = (value, gaps.pop())
    check(summary["digests"] == [state_digest(entries, final)] * 3, "snapshot digest mismatch")
    return (f"seed {start['seed']} | {len(acknowledged)} verified writes | "
            f"{len(unknown)} unknown | {recovery:.1f} ms recovery | 3 matching replicas")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", nargs="+", type=pathlib.Path)
    failed = False
    for path in parser.parse_args().traces:
        try:
            with path.open() as stream:
                print(verify([json.loads(line) for line in stream]))
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
            print(f"{path}: verification failed: {exc}", file=sys.stderr)
            failed = True
    sys.exit(int(failed))
