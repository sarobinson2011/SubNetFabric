"""Semantic mutations of a completed synthetic worker return. Called by test_integration."""
from copy import deepcopy
import json
import fabric_review as review


def encode(row):
    return review.canonical(row) + b"\n"


def stream(rows):
    return b"".join(map(encode, rows))


def output(row, **changes):
    data = json.loads(row["stdout"])
    row["stdout"] = encode(dict(data, **changes)).decode()


def lookup(rows, op, index=0):
    return [r for r in rows if r["op"] == op][index]


def test(job):
    files = review.decode((job / "index.json").read_bytes())["files"]
    upstream = {k: (job / k).read_bytes() for k in files
                if not k.startswith("fabric/") and k != "contract.json"}
    fabric = {k[7:]: (job / k).read_bytes() for k in files if k.startswith("fabric/")}
    replay = review.review(fabric, upstream)
    assert json.loads(encode(replay)) == replay
    initial, absent, replacement = replay["timeline"]
    assert initial["transactions"]["request"] != replacement["transactions"]["request"]
    assert set(absent["transactions"]) == {"gap"}
    assert len(replay["controls"]["swaps"]) == 6
    assert all(t["failed"] == ["case-01"] and t["score"] == 11
               for t in replay["controls"]["citations"].values())
    assert replay["survivor"]["gate"] == "06"
    raw = fabric["link.jsonl"]
    original = review.lines(raw)
    total = 0

    # Re-encode changes canonically without using the outer manifest. This
    # deliberately reaches the semantic verifier even if a digest is recomputed.
    def reject(label, rows=None, extra=None, base=None, data=None):
        nonlocal total
        if rows is not None:
            data = stream(rows)
        altered = dict(fabric) if data is None else {"link.jsonl": data}
        if extra:
            altered.update(extra)
        try:
            review.review(altered, base if base is not None else upstream)
        except ValueError as error:
            total += 1
            print("REFUSED", label, "-", str(error)[:140])
        else:
            raise AssertionError("Accepted " + label)

    reject("extra file", extra={"entry.json": b"{}"})
    reject("truncated line", data=raw[:-1])
    reject("duplicate key", data=b'{"seq":1,' + raw[1:])
    reject("missing completion", original[:-1])
    reject("extra completion", original + original[-1:])
    reject("reordered records", original[2:4]+original[:2]+original[4:])
    reject("malformed content", data=b'["event"]\n')
    for label, op, index, field, value in [
        ("mixed job", "receive", 1, "job_id", "different"),
        ("mixed contract", "deliver", 0, "contract_sha256", "0"*64),
        ("mixed plan", "enabled", 1, "plan_sha256", "0"*64),
        ("wrong anchor", "absent", 0, "action_id", "h000001"),
        ("wrong role", "issue", 0, "slot", "01"),
        ("wrong command", "issue", 0, "argv", []),
        ("invalid begin", "listen.begin", 0, "rc", 0),
        ("stderr", "timeout", 0, "stderr", "probe missing"),
        ("failed probe", "timeout", 0, "rc", 1),
        ("boolean status", "deliver", 1, "rc", False),
        ("wrong scope", "backend", 1, "state", "disabled"),
        ("stale generation", "receive", 1, "generation", 1),
        ("invalid timestamp", "receive", 1, "ended_ns", True),
        ("clock regression", "issue", 2, "ended_ns", 1),
        ("command timeout", "ready", 0, "ended_ns", lookup(original,"ready")["started_ns"]+46*10**9),
        ("wrong intent", "deliver.begin", 0, "tx", "a"*32),
        ("unknown field", "context", 0, "extra", False),
        ("reserved ID", "spawn.begin", 0, "tx", "0"*32),
        ("reused successful ID", "spawn.begin", 7, "tx", lookup(original,"deliver")["tx"]),
        ("stale record", "record", 1, "stdout", lookup(original,"record")["stdout"]),
        ("stale response", "receive", 1, "stdout", lookup(original,"receive")["stdout"]),
    ]:
        rows = deepcopy(original)
        lookup(rows, op, index)[field] = value
        reject(label, rows)
    for label, op, index, changes in [
        ("altered request", "issue", 2, {"request": "different item"}),
        ("altered response", "receive", 0, {"response": "not the item"}),
        ("wrong listener", "record", 1, {"actor": "a"*32}),
        ("wrong reply actor", "receive", 1, {"actor": "b"*32}),
        ("listener replaced", "ready", 1, {"actor": "c"*32}),
        ("survivor observer restarted", "context", 3, {"observer_start": 12345678}),
        ("changed context", "context", 0, {"observer": ""}),
        ("guest time regressed", "context", 0, {"guest_ns": 1}),
        ("backend setup failure", "backend", 1, {"error": 9}),
        ("early timeout", "timeout", 0, {"elapsed_ns": 1}),
        ("late timeout", "timeout", 1, {"elapsed_ns": 5*10**9}),
        ("reverse allowed", "timeout", 1, {"outcome": "received"}),
        ("bad absence", "timeout", 3, {"outcome": "setup failure"}),
        ("extra response field", "receive", 1, {"extra": "value"}),
        ("unclosed listener", "closed", 0, {"closed": False}),
        ("policy drift", "enabled", 1, {"wrong_direction": True}),
    ]:
        rows = deepcopy(original)
        output(lookup(rows, op, index), **changes)
        reject(label, rows)
    for i, label in ((0, "early"), (3, "late")):
        rows = deepcopy(original)
        timeout = lookup(rows, "timeout", i)
        start = json.loads(lookup(rows, "issue", i if i == 0 else 4)["stdout"])["guest_ns"]
        duration = (1 if i == 0 else 5)*10**9
        output(timeout, elapsed_ns=duration, guest_ns=start + duration)
        reject(label + " consistent timeout", rows)
    for key, path, value in [
        ("controls/results.json", ("swaps",), []),
        ("controls/results.json", ("citations", "03", "score"), 12),
        ("review.json", ("slots", "01", "score"), 11),
        ("review.json", ("slots", "02", "gates", "06", "resumed_get"), 1),
        ("review.json", ("slots", "02", "gates", "06", "action_id"), "wrong"),
        ("review.json", ("slots", "02", "verdicts", "case-01", "reason"), ""),
        ("host.json", ("peak",), 3),
        ("host.json", ("residuals",), ["03"]),
        ("host.json", ("boots", "03"), "wrong-boot"),
        ("host.json", ("gates", "02", "06", "samples", 3, "session"), "wrong-session"),
        ("inventories/after-removal.json", ("instances",), []),
        ("inventories/restored.json", ("instances",), [{"name": "changed"}]),
    ]:
        base = dict(upstream)
        data = current = review.decode(base[key])
        for name in path[:-1]:
            current = current[name]
        current[path[-1]] = value
        base[key] = encode(data)
        if key == "controls/results.json":
            base["review.json"] = encode(dict(review.decode(base["review.json"]), controls=data))
        reject("changed " + str(path), base=base)
    for field, value in (("workload_pid", 999999), ("capture_start", 88888), ("completed", 4)):
        base = dict(upstream)
        host, events = review.decode(base["host.json"]), review.lines(base["events.jsonl"])
        held = host["gates"]["02"]["06"]
        # Alter all case-06 process references together to test continuity
        # from case 01. For capture and progress, change only the turnover.
        targets = ([*held["samples"], held["ack"]] if field == "workload_pid" else [held["samples"][2]])
        for sample in targets:
            sample[field] = value
        for row in events:
            if row["event"] not in ("host.sample", "host.ack") or row["slot"] != "02" or row["gate"] != "06":
                continue
            if field == "workload_pid" or row.get("phase") == "after-removal":
                row["proof"][field] = value
        base["host.json"], base["events.jsonl"] = encode(host), stream(events)
        reject("paired survivor mutation " + field, base=base)
    print(f"PASS synthetic Fabric replay and {total} semantic mutations")
