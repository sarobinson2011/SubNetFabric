"""SubNetFabric v1 adapter for the pinned SubNetN graduation protocol.

The only transport binding is the worker's ephemeral Courier object. Observer
processes have no way to reach a peer without that exact frame exchange.
"""
from ipaddress import IPv4Network
import json
import os
import re
import secrets
import subprocess

import fabric_guest as guest
from fabric_config import RELATIONSHIP
import n_host as host
from paired_preflight import digest

LIMITS = RELATIONSHIP["timeouts_seconds"]
CONTRACT = digest(RELATIONSHIP)
require = host.require

# Every operation rechecks the guest ownership marker, current boot, held
# capture, original observer process and absence of Docker publications.
# No name, program, address or flag is taken from an operator-supplied frame.
WRAPPER = """import hashlib,json,os,subprocess,sys,time
from pathlib import Path
ctx, source, options = sys.argv[1:]
x = json.loads(ctx)
op = json.loads(options)["op"]
def check(v):
    if not v:
        raise ValueError("uncertain guest ownership, session or observer")
gate = x["gate"]
check(gate in ("01","06"))
root = Path.home() / "subnettwo-lab"
case = root / "output/diagnostic/private/raw/private" / ("case-" + gate)
held = json.loads((case/"held.json").read_bytes())
check(not (root/(".release-"+gate)).exists())
check(all(x[k] == held[k] for k in ("slot","gate","boot_id","session")))
check(x["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip())
check(x["owner_sha256"] == hashlib.sha256(Path("/etc/subnetn-owner").read_bytes()).hexdigest())
identity = json.loads((root/"identity.json").read_bytes())
check(identity["run_id"] == x["run_id"] and identity["job_id"] == x["job_id"])
observer, pid, start = json.loads((root/(".services-"+gate)).read_bytes())["observer"]
docker = ["sudo","-n","docker","--host","unix:///var/run/docker.sock"]
row, = json.loads(subprocess.check_output(docker + ["inspect",observer],timeout=8))
state, host, labels = row["State"], row["HostConfig"], row["Config"]["Labels"]
check(row["Id"] == observer and state["Running"] and not state["Paused"] and state["Pid"] == pid)
check(labels["com.docker.compose.project"] == "steve-vn" and labels["com.docker.compose.service"] == "observer")
check(not host["Privileged"] and not host["PublishAllPorts"] and not host["PortBindings"])
check(not any((row["NetworkSettings"]["Ports"] or {}).values()))
stat = Path("/proc/%d/stat"%pid).read_text().rsplit(")",1)[1].split()
check(stat[0] not in ("X","Z","T","t") and int(stat[19]) == start)
if op == "context":
    print(json.dumps(dict(x,observer=observer,observer_pid=pid,observer_start=start,
                          guest_ns=time.monotonic_ns(),published_ports=[]),sort_keys=True,separators=(",",":")))
else:
    detached = ["-d"] if op in ("listen","spawn") else []
    os.execvp("sudo",docker+["exec"]+detached+["--user","65534:65534",observer,"python3","-IB","-c",source,options])
"""


def spec(plan, generation, gap, boots, owners, gates):
    require(host.same(plan["relationship"], RELATIONSHIP) and plan["fabric_id"] == plan["job_id"]
            and generation in (1, 2) and (not gap or generation == 1), "Fabric plan drift")
    roles = RELATIONSHIP
    client = roles["client"]["slot"]
    provider = roles["provider"]["generations"][generation - 1]["slot"]
    configs = {row["slot"]: row for row in plan["slots"]}
    def endpoint(slot, gate, vn):
        return dict(slot=slot, gate=gate, vn=vn, boot_id=boots[slot], owner_sha256=owners[slot],
                    session=gates[slot][gate]["samples"][0]["session"], run_id=configs[slot]["run_id"],
                    job_id=plan["job_id"])
    return dict(job=plan["job_id"], generation=generation, gap=gap,
                client=endpoint(client, "06" if gap or generation == 2 else "01", roles["client"]["vn"]),
                provider=endpoint(provider, "01", roles["provider"]["vn"]),
                backend=[str(IPv4Network(configs[provider]["backend_cidr"])[20]), 5432])


def steps(generation, gap=False):
    client, provider = "02", "01" if generation == 1 else "03"
    def denial(state, group, role=client):
        for op in ("spawn", "issue", "timeout"):
            yield op, state, role, group
    yield "context", "absent" if gap else "disabled", client, ""
    if gap:
        yield "absent", "absent", "", ""
        yield from denial("absent", "gap")
        return
    yield "context", "disabled", provider, ""
    yield "disabled", "disabled", "", ""
    yield "listen", "disabled", provider, ""
    yield "ready", "disabled", provider, ""
    yield from denial("disabled", "before")
    yield "enabled", "enabled", "", ""
    yield from denial("enabled", "reverse", provider)
    for op in ("spawn", "issue", "deliver", "record", "receive"):
        yield op, "enabled", provider if op in ("deliver", "record") else client, "request"
    yield "backend", "enabled", client, "backend"
    yield "revoked", "revoked", "", ""
    yield from denial("revoked", "after")
    for op in ("ready", "stop", "closed"):
        yield op, "revoked", provider, ""


def command(pair, op, state, slot, tx, frame=""):
    if not slot:
        return []
    ctx = pair["client"] if slot == pair["client"]["slot"] else pair["provider"]
    require(ctx["slot"] == slot and (not pair["gap"] or ctx is pair["client"]), "unknown live endpoint")
    wait = LIMITS["transaction" if state == "enabled" and ctx is pair["client"] else "negative"]
    options = dict(pair=pair, limits=LIMITS, op=op, slot=slot, tx=tx, frame=frame, wait=wait)
    source = guest.__loader__.get_source(guest.__name__)
    return ["multipass", "exec", "snn-" + ctx["run_id"], "--", "python3", "-IB", "-c", WRAPPER,
            guest.wire(ctx), source, guest.wire(options)]


def expected(pair, op, state, slot, tx):
    """Fixed fields shared by admission and replay. No live observations here."""
    if not slot:
        return dict(state=state, client=pair["client"], provider=pair["provider"],
                    service=RELATIONSHIP["service"], bound=(state == "enabled"),
                    generation=pair["generation"], provider_present=not pair["gap"])
    if op == "context":
        ctx = pair["client"] if slot == pair["client"]["slot"] else pair["provider"]
        return dict(ctx, published_ports=[])
    if op == "issue":
        return dict(request=guest.request(pair, tx, slot == pair["provider"]["slot"]), tx=tx)
    if op in ("ready", "deliver", "record"):
        token = tx or "0" * 32
        return dict(tx=token, request=guest.request(pair, token), response=guest.response(pair, token))
    if op == "receive":
        return dict(response=guest.response(pair, tx), tx=tx)
    if op == "timeout":
        return dict(outcome="timeout", tx=tx)
    if op == "backend":
        return dict(connected=False, tx=tx, target=pair["backend"])
    if op in ("listen", "spawn"):
        return None
    return {"stop": dict(stopped=True), "closed": dict(closed=True)}[op]


class Courier:
    """One allowed application transaction. There is no network proxy."""
    def __init__(self, pair):
        self.pair = pair
        self.state = None
        self.used = False
        self.pending = None

    def transition(self, new):
        require((self.state, new) in ((None, "disabled"), (None, "absent"),
                                     ("disabled", "enabled"), ("enabled", "revoked"))
                and self.pair["gap"] == (new == "absent"), "invalid binding transition")
        self.state = new
        self.pending = None
        return expected(self.pair, new, self.state, "", "")

    def issue(self, slot, tx, frame):
        if (self.state != "enabled" or self.used or slot != self.pair["client"]["slot"]
                or frame != guest.request(self.pair, tx)):
            return None
        self.used = True
        self.pending = tx
        return frame

    def reply(self, slot, tx, frame):
        require(self.state == "enabled" and self.pending == tx and slot == self.pair["provider"]["slot"]
                and frame == guest.response(self.pair, tx), "unsolicited or stale reply")
        self.pending = None
        return frame


def invoke(protocol, argv):
    """Run only the fixed local Multipass command, supervising the controllers."""
    deadline = host.time.monotonic_ns() + LIMITS["command"] * host.SECOND
    protocol.guard()
    proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        while True:
            left = min(protocol.guard(), (deadline - host.time.monotonic_ns()) / host.SECOND)
            require(left > 0, "Fabric command deadline elapsed")
            try:
                out, err = proc.communicate(timeout=min(.5, left))
                break
            except subprocess.TimeoutExpired:
                continue
    except BaseException as exc:
        if proc.poll() is None:
            proc.kill()
        out, err = proc.communicate(timeout=2)
        exc.raw = (proc.returncode, out.decode(errors="replace"), err.decode(errors="replace"))
        raise
    return proc.returncode, out.decode(errors="replace"), err.decode(errors="replace")


def check_result(pair, op, state, slot, tx, stdout):
    fixed = expected(pair, op, state, slot, tx)
    if fixed is None:
        require(stdout == "", "unexpected output from detached guest")
        return
    row = host.decode(stdout)
    require(host.encoded(row).decode() == stdout and host.same({k: row[k] for k in fixed}, fixed),
            f"unexpected {op} witness")
    if op in ("timeout", "backend", "receive"):
        elapsed = row["elapsed_ns"]
        bound = LIMITS["transaction" if op == "receive" else "negative_limit"]
        require(type(elapsed) is int and 0 < elapsed <= bound * host.SECOND, "probe deadline exceeded")
        if op == "timeout":
            require(elapsed >= LIMITS["negative"] * host.SECOND, "premature timeout")
        if op == "backend":
            require(row["error"] in (101, 110, 111, 113), "unrecognized backend denial")
    return row


def run_window(protocol, generation, gap=False):
    """Append intent before every mutation. Releases and admissions stay upstream."""
    pair = spec(protocol.plan, generation, gap, protocol.boots, protocol.owners, protocol.gates)
    courier = Courier(pair)
    folder = protocol.job / "fabric"
    log = folder / "link.jsonl"
    first = generation == 1 and not gap
    if first:
        folder.mkdir(mode=0o700, exist_ok=False)
        log.touch(mode=0o600, exist_ok=False)
        protocol.fabric_seq = 0
        protocol.fabric_ids = set()
    require(folder.resolve() == folder and log.resolve() == log and log.is_file()
            and log.stat().st_nlink == 1 and log.stat().st_uid == os.getuid()
            and not (folder.stat().st_mode | log.stat().st_mode) & 0o077, "unsafe Fabric journal")
    clock = host.time.monotonic_ns
    origin = clock()
    protocol.limits["fabric"] = origin + LIMITS["window"] * host.SECOND
    identity = dict(action_id=f"{protocol.prefix}{protocol.serial:06d}", job_id=pair["job"],
                    plan_sha256=protocol.plan["plan_sha256"], contract_sha256=CONTRACT, generation=generation)
    def append(op, state, slot, tx, argv, start, end, rc, out, err):
        protocol.fabric_seq += 1
        host.append(log, dict(identity, seq=protocol.fabric_seq, started_ns=start, ended_ns=end, op=op,
                              state=state, slot=slot, tx=tx, argv=argv, rc=rc, stdout=out, stderr=err))
    groups = {}
    forward = None
    try:
        for op, state, slot, group in steps(generation, gap):
            protocol.guard()
            if group and group not in groups:
                token = secrets.token_hex(16)
                require(token != "0" * 32 and token not in protocol.fabric_ids, "transaction reused")
                protocol.fabric_ids.add(token)
                groups[group] = token
            tx = groups.get(group, "")
            if slot and op != "context":
                require(courier.state == state, "binding state differs from schedule")
            carrying = op in ("deliver", "receive")
            require(not carrying or forward, "no permitted frame")
            argv = command(pair, op, state, slot, tx, forward if carrying else "")
            start = clock()
            append(op + ".begin", state, slot, tx, argv, start, start, None, "", "")
            try:
                if argv:
                    rc, out, err = invoke(protocol, argv)
                else:
                    rc, out, err = 0, host.encoded(courier.transition(op)).decode(), ""
            except BaseException as exc:
                raw = getattr(exc, "raw", (-1, "", str(exc)))
                append(op + ".failed", state, slot, tx, argv, start, clock(), *raw)
                raise
            end = clock()
            append(op, state, slot, tx, argv, start, end, rc, out, err)
            require(rc == 0 and not err and 0 < end-start <= LIMITS["command"] * host.SECOND,
                    f"Fabric {slot}/{op} failed or exceeded deadline")
            row = check_result(pair, op, state, slot, tx, out)
            if op == "issue":
                forward = courier.issue(slot, tx, row["request"])
                require(bool(forward) == (group == "request"), "unexpected service route")
            elif op == "deliver":
                forward = courier.reply(slot, tx, row["response"])
            elif op == "receive":
                forward = None
            protocol.guard()
        require(courier.state in ("revoked", "absent") and not forward and not courier.pending,
                "outstanding Fabric binding")
    finally:
        # No persistent route exists. Fail closed even if the journal cannot
        # be written. Detached, bounded observers are inside the owned VMs
        # and die with them under SubNetN's reverse-order verified cleanup.
        try:
            if courier.state == "enabled":
                now = clock()
                try:
                    append("emergency.begin", "revoked", "", "", [], now, now, None, "", "")
                finally:
                    receipt = courier.transition("revoked")
                append("emergency", "revoked", "", "", [], now, clock(), 0, host.encoded(receipt).decode(), "")
        finally:
            del protocol.limits["fabric"]


def install():
    """Extend live execution only. Upstream replay still demands every original event."""
    if getattr(host.Protocol, "_fabric_v1", False):
        return
    original_release, original_inventory = host.Protocol.release, host.Protocol.inventory

    def release(self, slot, gate):
        if not self.replay and gate == "01" and slot in ("01", "03"):
            require(self.graduation and self.states["02"] == self.states[slot] == "held",
                    "missing Fabric overlap")
            run_window(self, 1 if slot == "01" else 2)
        return original_release(self, slot, gate)

    def inventory(self, stage, resident, adding=0):
        result = original_inventory(self, stage, resident, adding)
        if not self.replay and stage == "after-removal":
            require(self.graduation and resident == ["02"] and self.states ==
                    {"01": "removed", "02": "held", "03": "planned"}, "invalid Fabric gap")
            run_window(self, 1, gap=True)
        return result

    host.Protocol.release = release
    host.Protocol.inventory = inventory
    host.Protocol._fabric_v1 = True
