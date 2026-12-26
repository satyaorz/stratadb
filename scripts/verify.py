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


def timed(event, after):
    call, end = event["call_ns"], event["return_ns"]
    return type(call) is int and type(end) is int and after <= call <= end


def verify(events):
    start, initial, first, second, *rest, summary = events
    engine = start.get("engine", "memory")  # original map-only timelines omit this field
    check(engine in ("memory", "lsm"), "unexpected storage engine")
    check(initial["id"] == "initial" and timed(initial, start["time_ns"]), "invalid initial timing")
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

    check(all(timed(e, initial["return_ns"]) for e in (winner, loser)) and
          winner["call_ns"] <= loser["return_ns"], "impossible CAS timing")

    # Calls straddling the kill may finish after it. Only fresh writes count for recovery.
    kill, = [e for e in rest if "kill" in e]
    elected, = [e for e in rest if "recovery_ms" in e]
    check(all(type(i) is int and 0 <= i < 3 for i in (start["leader"], kill["kill"], elected["leader"]))
          and start["leader"] == kill["kill"] != elected["leader"], "invalid leader change")
    check(all(type(e["time_ns"]) is int and e["time_ns"] >= 0 for e in (start, kill, elected)),
          "invalid timestamps")
    check(start["time_ns"] < kill["time_ns"] < elected["time_ns"], "invalid election times")
    # Account for every record, including the kill logged before the in-flight result.
    split = rest.index(elected)
    k = rest.index(kill)
    check(0 < k < split - 1, "misplaced kill")
    writes = rest[:k] + rest[k+1:split]
    reads, marker = rest[split+1:-1], rest[-1]
    check(len(writes) <= 60, "unexpected demo size")
    check(all(type(e.get("id")) is int for e in writes), "unexpected event in write stream")
    check(writes[k-1]["return_ns"] <= kill["time_ns"], "kill predates completed writes")
    acknowledged, unknown, unavailable = {}, {}, []
    recovery = None
    previous = max(first["return_ns"], second["return_ns"])
    last_rev = 2
    for i, event in enumerate(writes):
        key = f"batch/{i}"
        op, actual, value = event["args"]
        check((event["id"], op, actual) == (i, "set", key), f"missing or reordered {key}")
        check(timed(event, previous), f"invalid timing for {key}")
        previous = event["return_ns"]
        if event["code"] == 0:
            rev = revision(event)
            check(last_rev < rev <= 3 + len(acknowledged) + len(unknown), f"invalid revision for {key}")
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
    previous = elected["time_ns"]
    check(len(reads) == len(entries), "incorrect number of verification reads")
    for event, (key, (value, rev)) in zip(reads, entries.items()):
        expected_id = "winner" if key == "deploy/api" else "read-" + key
        check(event["id"] == expected_id and event["args"] == ["get", key] and event["code"] == 0 and
              event["reply"] == f"value={value} revision={rev}" and
              timed(event, previous),
              f"missing or incorrect readback of {key}")
        previous = event["return_ns"]

    check(marker["id"] == "marker" and marker["args"] == ["set", "end", "done"], "missing final marker")
    check(timed(marker, previous), "invalid marker timing")
    final = revision(marker)
    check(last_rev < final <= 3 + len(writes), "invalid marker revision")
    check(type(summary["marker_index"]) is int and summary["marker_index"] >= final,
          "invalid marker index")
    entries["end"] = ("done", final)
    # Revision 1 was overwritten. A single lost reply may explain one gap.
    # Do not count that command as acknowledged, even when its bytes survived.
    gaps = set(range(2, final)) - {rev for _, rev in entries.values()}
    if gaps:
        check(len(gaps) == len(unknown) == 1, "cannot uniquely reconstruct missing revisions")
        index, value = next(iter(unknown.items()))
        entries[f"batch/{index}"] = (value, gaps.pop())
    check(summary["digests"] == [state_digest(entries, final)] * 3, "snapshot digest mismatch")
    return (f"{engine} seed {start['seed']} | {len(acknowledged)} verified writes | "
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
