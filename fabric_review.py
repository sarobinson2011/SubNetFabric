"""Offline cross-check of Fabric observations against a verified SubNetN return.

Call only after the original pinned SubNetN full-cohort review. Its host
replay, raw guest reconstruction and diagnostic grading are prerequisites.
This module reads bytes only. No command, path or script from a return is run.
"""
from hashlib import sha256
from itertools import permutations
import json
import re


SLOTS = ("01", "02", "03")
CASES = tuple(f"case-{i:02d}" for i in range(1, 13))
SECOND = 10**9


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    result = {}
    for k, v in pairs:
        require(k not in result, "Duplicate evidence key")
        result[k] = v
    return result


def invalid(_):
    raise ValueError("Invalid numeric representation")


def decode(data):
    return json.loads(data.decode("utf8"), object_pairs_hook=unique,
                      parse_float=invalid, parse_constant=invalid)


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def same(a, b):
    # JSON booleans cannot stand in for integer counters, statuses or timestamps.
    return canonical(a) == canonical(b)


def lines(data):
    require(data.endswith(b"\n"), "Unterminated evidence stream")
    return [decode(line) for line in data[:-1].split(b"\n")]


def controls(upstream, checked, host):
    """Bind the upstream replay result to the six swaps and three independent controls."""
    tests = decode(upstream["controls/results.json"])
    slots = checked["slots"]
    require(same(tests, checked["controls"]) and set(slots) == set(tests["citations"]) == set(SLOTS),
            "Different diagnostic control set")
    swaps = [dict(source=a, rejected_as=b, archive_sha256=slots[a]["archive_sha256"])
             for a, b in permutations(SLOTS, 2)]
    require(same(tests["swaps"], swaps), "Missing or altered substitution control")
    for slot in SLOTS:
        record = slots[slot]
        answers = record["verdicts"]
        digest = sha256(upstream[f"slots/{slot}/evidence.tar.gz"]).hexdigest()
        export = dict(archive_sha256=digest, cases=12, score=12, boot_id=host["boots"][slot])
        require(same(host["exports"][slot], export) and same({k: record[k] for k in export}, export)
                and set(answers) == set(CASES)
                and all(answer["verdict"] and answer["reason"] and answer["references"]
                        for answer in answers.values()), f"{slot}: incomplete diagnoses or wrong export")
        negative = tests["citations"][slot]
        original = answers["case-01"]
        addition = negative["citation"]
        expected = dict(original, references=original["references"] + [addition])
        require(negative["score"] == 11 and negative["failed"] == ["case-01"]
                and re.fullmatch(r"packet:[1-9][0-9]*", addition) and addition not in original["references"]
                and same(negative["changed_case"], expected), f"{slot}: invalid wrong-citation control")
    require(len({r["archive_sha256"] for r in slots.values()}) == 3,
            "Repeated graduation archive")
    return tests


class Graduation:
    """Cross-gate evidence. Use the host monotonic clock for relative ordering.

    Guest monotonic timestamps are comparable only within one boot. Binding
    them to bracketing guest samples avoids a clock-sync assumption.
    """
    def __init__(self, upstream):
        self.plan = decode(upstream["plan.json"])
        self.host = host = decode(upstream["host.json"])
        self.checked = checked = decode(upstream["review.json"])
        self.events = events = lines(upstream["events.jsonl"])
        self.identity = {k: self.plan[k] for k in ("job_id", "plan_sha256")}
        self.configs = {slot["slot"]: slot for slot in self.plan["slots"]}
        require(tuple(self.configs) == SLOTS and self.plan["request"]["mode"] == "graduation"
                and len(set(host["boots"].values())) == 3 and host["peak"] == 2
                and host["states"] == dict.fromkeys(SLOTS, "removed") and host["restored"] is True
                and not host["errors"] and not host["residuals"] and host["recovery"] is False,
                "Expected complete, restored two-resident graduation")
        require(all(all(item[k] == v for k, v in self.identity.items())
                    for item in [host, checked, *events]), "Mixed SubNetN job or plan")
        self.tests = controls(upstream, checked, host)
        last = 0
        for seq, row in enumerate(events, 1):
            now = row["monotonic_ns"]
            require(type(now) is int and type(row["observed_ns"]) is int
                    and last < now and last <= row["observed_ns"] <= now
                    and same(row["seq"], seq) and row["action_id"] == f"h{seq:06d}",
                    "Invalid host order")
            last = now

        live, self.peak, self.lifetimes = set(), 0, []
        for row in events:
            if row["event"] in ("host.launch", "host.removed"):
                slot = row["slot"]
                joining = row["event"] == "host.launch"
                require(slot in SLOTS and (slot in live) != joining, "Unmatched slot lifetime")
                if joining:
                    live.add(slot)
                else:
                    live.remove(slot)
                self.peak = max(self.peak, len(live))
                self.lifetimes.append(dict(evidence=f'events.jsonl:{row["seq"]}', live=sorted(live)))
        require(self.peak == 2 and not live and [r["live"] for r in self.lifetimes] ==
                [["01"], ["01", "02"], ["02"], ["02", "03"], ["02"], []],
                "Wrong admission, lifetime or cleanup order")

        self.gates = {}
        for slot, gates in (("01", ("01", "12")), ("02", ("01", "06")), ("03", ("01",))):
            process, previous = None, 0
            for gate in gates:
                samples = self.gate(slot, gate)
                for sample in samples:
                    identifier = (sample["workload_pid"], sample["workload_start"])
                    require(process in (None, identifier) and sample["guest_ns"] > previous,
                            f"{slot}: workload restarted or guest time regressed")
                    process, previous = identifier, sample["guest_ns"]
                self.gates[slot, gate] = samples

        self.inventories = {}
        for phase, resident in (("initial", ["01", "02"]), ("after-removal", ["02"]),
                                ("admit-03", ["02"]), ("replacement", ["02", "03"]),
                                ("restored", [])):
            row = self.event("inventory", phase=phase)
            path = f"inventories/{phase}.json"
            inv = decode(upstream[path])
            baseline = self.plan["inventory"]
            preserve = ("host", "networks", "interfaces", "routes", "docker")
            names = {self.configs[s]["vm_name"] for s in resident}
            guests = [vm for vm in inv["instances"] if vm["name"] in names]
            unrelated = [vm for vm in inv["instances"] if vm["name"] not in names]
            require(all(same(inv[k], baseline[k]) for k in preserve)
                    and same(unrelated, baseline["instances"]) and row["path"] == path
                    and row["resident"] == resident and len(guests) == len(names)
                    and {vm["name"] for vm in guests if vm["state"] == "Running"} == names,
                    f"{phase}: residency or preservation mismatch")
            self.inventories[phase] = row

        isolation = [row for row in events if row["event"] == "host.isolation"]
        require([(r["slot"], r["peer"]) for r in isolation] ==
                [("01", "02"), ("02", "01"), ("03", "02"), ("02", "03")],
                "Incomplete original isolation controls")
        for row in isolation:
            outcomes = row["proof"]["targets"]
            require(len(outcomes) == 2 and all(
                r["connected"] is False and re.fullmatch(
                    r"(?:\[Errno (?:101|110|113)\] [^\n]+|timed out)", r["error"])
                for r in outcomes), "Invalid original isolation probe outcome")

        self.bounds = {}
        # Intercept before the first release. For the gap, both neighbouring
        # inventories show only 02, and admission has not begun at the probe.
        for name, slot, gate in (("initial", "01", "01"), ("replacement", "03", "06")):
            self.window(name, self.event("sample", slot="02", phase=name + "-confirmed", gate=gate),
                        self.event("release", slot=slot, gate="01"))
        after = self.inventories["after-removal"]
        self.window("gap", after, self.event("inspect", phase="admit", slot="02"))
        milestones = [self.event("sample", slot="02", phase="hold"),
                      self.event("complete", slot="01"), self.event("export", slot="01"),
                      self.event("removed", slot="01"), after, self.inventories["admit-03"],
                      self.event("launch", slot="03"), self.inventories["replacement"],
                      self.event("release", slot="02", gate="06"), self.event("complete", slot="02"),
                      self.inventories["restored"]]
        require(all(a["seq"] < b["seq"] for a, b in zip(milestones, milestones[1:])),
                "Provider gap, survivor or teardown order changed")
        self.milestones = [f'events.jsonl:{row["seq"]}' for row in milestones]

    def event(self, kind, **fields):
        found = [row for row in self.events if row["event"] == "host." + kind
                 and all(row.get(k) == v for k, v in fields.items())]
        require(len(found) == 1, f"Missing or ambiguous host event {kind} {fields}")
        return found[0]

    def window(self, name, before, after):
        require(before["seq"] + 1 == after["seq"], "Unexpected event inside Fabric window")
        self.bounds[name] = (before["monotonic_ns"], after["observed_ns"])

    def gate(self, slot, gate):
        records = self.host["gates"][slot][gate]
        receipt = self.checked["slots"][slot]["gates"][gate]
        rows = [r for r in self.events if r["event"] == "host.sample"
                and r["slot"] == slot and r["gate"] == gate]
        release = self.event("release", slot=slot, gate=gate)
        ack = self.event("ack", slot=slot, gate=gate)
        samples = records["samples"]
        last = records["ack"]
        require(samples and same(samples, [r["proof"] for r in rows])
                and same(ack["proof"], last) and rows[-1]["seq"] < release["seq"] == ack["seq"] - 1
                and last["action_id"] == release["action_id"] == receipt["action_id"]
                and receipt["released_bytes"] == last["capture_bytes"] < receipt["final_bytes"]
                and receipt["packets"]["response"] < receipt["resumed_get"] < receipt["resumed_reply"],
                f"{slot}/{gate}: missing causal release or later captured activity")
        identity = ("session", "capture_pid", "capture_start", "held_since_ns")
        size = 0
        for proof in [*samples, last]:
            require(proof["boot_id"] == self.host["boots"][slot] and proof["gate"] == gate
                    and proof["slot"] == slot and same(proof["completed"], int(gate) - 1)
                    and proof["session"] == receipt["session"] and proof["capture_bytes"] >= size
                    and all(proof[k] == last[k] for k in identity), f"{slot}/{gate}: hold changed")
            size = proof["capture_bytes"]
        return [*samples, last]


# The expected order is fixed independently of the producer's step iterator.
# State on each record is the applicable transition or the last one applied.
PAIR = (
    ("disabled", "", "context context disabled listen ready"),
    ("disabled", "before", "spawn issue timeout"),
    ("enabled", "", "enabled"),
    ("enabled", "reverse", "spawn issue timeout"),
    ("enabled", "request", "spawn issue deliver record receive"),
    ("enabled", "backend", "backend"),
    ("revoked", "", "revoked"),
    ("revoked", "after", "spawn issue timeout"),
    ("revoked", "", "ready stop closed"),
)
GAP = (("absent", "", "context absent"), ("absent", "gap", "spawn issue timeout"))
ACTORS = {"ready", "deliver", "record", "stop", "issue", "receive", "timeout"}
EXTRA = {
    "context": {"guest_ns", "observer", "observer_pid", "observer_start"},
    "backend": {"guest_ns", "elapsed_ns", "error"},
    "closed": {"guest_ns"},
    **{name: {"guest_ns", "actor"} for name in ACTORS},
    **{name: {"guest_ns", "actor", "elapsed_ns"} for name in ("receive", "timeout")},
}


class Replay:
    """Replay each durable intent and completion against the frozen protocol."""
    def __init__(self, fabric, cohort):
        from fabric_config import RELATIONSHIP
        import fabric_link
        self.link = fabric_link
        self.cohort = cohort
        require(cohort.plan["fabric_id"] == cohort.plan["job_id"]
                and same(cohort.plan["relationship"], RELATIONSHIP), "Wrong Fabric job or contract")
        self.contract = sha256(canonical(RELATIONSHIP)).hexdigest()
        self.limits = RELATIONSHIP["timeouts_seconds"]
        require(set(fabric) == {"link.jsonl"}, "Expected just fabric/link.jsonl")
        raw = fabric["link.jsonl"]
        count = 2 * sum(len(ops.split()) for _, _, ops in (*PAIR, *GAP, *PAIR))
        require(raw.count(b"\n") == count, "Incomplete or extra Fabric observations")
        self.rows = lines(raw)
        require(b"".join(canonical(row) + b"\n" for row in self.rows) == raw, "Noncanonical link records")
        self.digest = sha256(raw).hexdigest()
        self.owners = {s: cohort.event("inspect", slot=s, phase="launched")["proof"]["owner_sha256"]
                       for s in SLOTS}
        self.anchors = {
            "initial": cohort.event("sample", slot="02", phase="initial-confirmed"),
            "gap": cohort.inventories["after-removal"],
            "replacement": cohort.event("sample", slot="02", phase="replacement-confirmed"),
        }
        self.index = 0
        self.ids = set()
        self.actors = {}
        self.contexts = {}
        self.last_guest = {}
        self.timeline = []

    def steps(self, generation, gap):
        expected = [(op, state, group) for state, group, ops in (GAP if gap else PAIR) for op in ops.split()]
        provider = "01" if generation == 1 else "03"
        for index, (op, state, group) in enumerate(expected):
            if op == state:
                slot = ""
            elif (op == "context" and index == 1) or group == "reverse" or op in (
                    "listen", "ready", "deliver", "record", "stop", "closed"):
                slot = provider
            else:
                slot = "02"
            yield op, state, slot, group

    def transaction(self, group, transactions):
        if not group:
            return ""
        if group not in transactions:
            value = self.rows[self.index]["tx"]
            require(re.fullmatch("[0-9a-f]{32}", value) and value != "0" * 32 and value not in self.ids,
                    "Missing, stale or reused transaction ID")
            self.ids.add(value)
            transactions[group] = value
        return transactions[group]

    def command(self, phase, generation, op, state, slot, tx, argv, previous):
        begin, end = self.rows[self.index:self.index + 2]
        start, stop = begin["started_ns"], end["ended_ns"]
        require(type(start) is type(stop) is int and previous < start < stop <= self.cohort.bounds[phase][1]
                and stop - start <= self.limits["command"] * SECOND,
                f"{phase}/{op}: command clock outside lifecycle or timeout")
        fixed = dict(**self.cohort.identity, action_id=self.anchors[phase]["action_id"],
                     contract_sha256=self.contract, generation=generation, slot=slot,
                     state=state, tx=tx, started_ns=start, argv=argv, stderr="")
        require(same(begin, dict(fixed, op=op + ".begin", seq=self.index+1, ended_ns=start, rc=None, stdout=""))
                and same(end, dict(fixed, op=op, seq=self.index+2, ended_ns=stop, rc=0, stdout=end["stdout"])),
                f"fabric/link.jsonl:{self.index+1}: invalid intent or command completion for {op}")
        self.index += 2
        return end

    def guest(self, phase, op, slot, group, tx, output, issue, elapsed):
        """Validate runtime-specific fields left after reconstructing the exact wire data."""
        if op not in EXTRA:
            return
        gate = "06" if slot == "02" and phase != "initial" else "01"
        gate_samples = self.cohort.gates[slot, gate]
        if phase == "gap":
            lower, upper = gate_samples[2:4]  # 'after-removal' then 'replacement'
        else:
            lower, upper = gate_samples[-2:]  # confirmed, then release acknowledgement
        guest_ns = output["guest_ns"]
        require(type(guest_ns) is int and lower["guest_ns"] < guest_ns < upper["guest_ns"]
                and guest_ns > self.last_guest.get(slot, 0), f"{phase}/{op}: guest time outside held case")
        self.last_guest[slot] = guest_ns
        if op == "context":
            context = {k: output[k] for k in EXTRA[op] - {"guest_ns"}}
            require(re.fullmatch("[0-9a-f]{64}", context["observer"]) and all(
                type(context[k]) is int and context[k] > 0 for k in ("observer_pid", "observer_start")),
                "Invalid observer identity")
            key = slot, gate
            if key not in self.contexts:
                require(context["observer"] not in {v["observer"] for v in self.contexts.values()}
                        and context["observer"] not in {s[0]["session"] for s in self.cohort.gates.values()},
                        "Reused observer or capture identity")
                self.contexts[key] = context
            require(same(context, self.contexts[key]), "Survivor observer changed")
        if op in ACTORS:
            key = (slot, "provider" if op in ("ready", "deliver", "record", "stop") else tx)
            actor = output["actor"]
            if key not in self.actors:
                require(re.fullmatch("[0-9a-f]{32}", actor) and actor not in self.actors.values(),
                        "Invalid or stale guest actor identity")
                self.actors[key] = actor
            require(actor == self.actors[key], "Guest actor changed during transaction")
        if "elapsed_ns" in EXTRA[op]:
            duration = output["elapsed_ns"]
            require(type(duration) is int and duration > 0, "Invalid probe duration")
            if op == "backend":
                require(type(output["error"]) is int and output["error"] in (101, 110, 111, 113)
                        and duration <= self.limits["negative_limit"] * SECOND,
                        "Invalid backend observation or setup error")
            else:
                require(duration == guest_ns - issue["guest_ns"], "Guest duration differs from its timestamps")
                if op == "timeout":
                    require(group in ("before", "reverse", "after", "gap")
                            and self.limits["negative"] * SECOND <= duration <= self.limits["negative_limit"] * SECOND
                            and elapsed >= self.limits["negative"] * SECOND, "Invalid negative observation window")
                else:
                    require(group == "request" and duration <= self.limits["transaction"] * SECOND,
                            "Invalid transaction duration")

    def run(self, generation, phase):
        gap = phase == "gap"
        spec = self.link.spec(self.cohort.plan, generation, gap, self.cohort.host["boots"],
                              self.owners, self.cohort.host["gates"])
        previous = self.cohort.bounds[phase][0]
        first = self.rows[self.index]["started_ns"]
        operations, transactions = [], {}
        issue, frame, issued = None, "", 0
        for op, state, slot, group in self.steps(generation, gap):
            tx = self.transaction(group, transactions)
            argv = self.link.command(spec, op, state, slot, tx, frame if op in ("deliver", "receive") else "")
            row = self.command(phase, generation, op, state, slot, tx, argv, previous)
            previous = row["ended_ns"]
            require(previous - first <= self.limits["window"] * SECOND, "Fabric window deadline exceeded")
            operations.append(dict(op=op, state=state, slot=slot, evidence=f"fabric/link.jsonl:{self.index}"))
            if op in ("listen", "spawn"):
                require(row["stdout"] == "", "Unexpected detached output")
                continue
            out = decode(row["stdout"].encode())
            require(canonical(out) + b"\n" == row["stdout"].encode(), "Noncanonical guest output")
            expected = self.link.expected(spec, op, state, slot, tx)
            extra = EXTRA.get(op, set())
            require(not extra.intersection(expected) and same({k: v for k, v in out.items() if k not in extra},
                    expected), f"fabric/link.jsonl:{self.index}: unexpected {op} output, policy or frame")
            self.guest(phase, op, slot, group, tx, out, issue, previous - issued)
            if op == "issue":
                issue, frame, issued = out, out["request"], row["started_ns"]
            if op == "deliver":
                frame = out["response"]
            if op in ("receive", "timeout"):
                issue, frame, issued = None, "", 0
        self.timeline.append(dict(phase=phase, generation=generation, transactions=transactions,
                                  anchor=f'events.jsonl:{self.anchors[phase]["seq"]}',
                                  started_ns=first, ended_ns=previous, operations=operations))

    def result(self):
        self.run(1, "initial")
        self.run(1, "gap")
        self.run(2, "replacement")
        require(self.index == len(self.rows), "Unexpected extra Fabric evidence")
        c = self.cohort
        held = c.gates["02", "06"][0]
        survivor = {k: held[k] for k in ("slot", "boot_id", "gate", "workload_pid", "workload_start",
                                         "capture_pid", "capture_start", "session", "completed")}
        survivor.update(self.contexts["02", "06"], release=c.checked["slots"]["02"]["gates"]["06"])
        return dict(schema_version=1, **c.identity, fabric_id=c.plan["fabric_id"],
                    contract_sha256=self.contract, link_sha256=self.digest, timeline=self.timeline,
                    controls=c.tests, survivor=survivor, lifecycle=c.milestones,
                    peak=c.peak, lifetimes=c.lifetimes,
                    inventory=[r["path"] for r in c.inventories.values()],
                    diagnoses=[f"review.json#/slots/{s}/verdicts" for s in SLOTS],
                    slots={s: dict(run_id=c.configs[s]["run_id"], boot_id=c.host["boots"][s]) for s in SLOTS})


def review(fabric, upstream):
    """Return a path-addressed Engineering replay or fail closed on incomplete input."""
    try:
        return Replay(fabric, Graduation(upstream)).result()
    except (AttributeError, IndexError, KeyError, TypeError, RecursionError, OverflowError) as exc:
        raise ValueError(f"Malformed Fabric evidence: {exc}") from exc
