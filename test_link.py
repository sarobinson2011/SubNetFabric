"""Local endpoint and courier tests. No VM, IP traffic or publish operations."""
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sys
from unittest.mock import patch


if __name__ == "__main__":
    sys.path.insert(0, str(Path(sys.argv[1]).resolve()))

import fabric_link as link
import fabric_guest as guest
import n_host as host


@contextmanager
def mock_exchange():
    """Fake only the guest subprocesses for the synthetic graduation fixture."""
    issued, last = {}, {}

    def exchange(protocol, argv):
        ctx = json.loads(argv[-3])
        opt = json.loads(argv[-1])
        pair, op, slot, tx = (opt[k] for k in ("pair", "op", "slot", "tx"))
        base = link.expected(pair, op, "", slot, tx)
        if base is None:
            return 0, "", ""
        gate = ctx["gate"]
        lower = protocol.gates[slot][gate]["samples"][-1]["guest_ns"]
        now = max(lower, last.get(slot, 0)) + 1_000_000
        if op == "context":
            base.update(observer=sha256(("observer-"+slot+gate).encode()).hexdigest(),
                        observer_pid=3000+int(slot), observer_start=2500+int(gate))
        if op in ("ready", "deliver", "record", "stop", "issue", "receive", "timeout"):
            process = tx if op in ("issue", "receive", "timeout") else "provider-" + slot
            base["actor"] = sha256(process.encode()).hexdigest()[:32]
        if op == "issue":
            issued[tx] = now
        if op in ("timeout", "receive"):
            if op == "timeout":
                host.time.sleep(2)
                now = issued[tx] + 2 * host.SECOND
            base.update(elapsed_ns=now-issued[tx])
        if op == "backend":
            base.update(error=101, elapsed_ns=500_000)
        last[slot] = base["guest_ns"] = now
        return 0, host.encoded(base).decode(), ""

    with patch.object(link, "invoke", exchange):
        yield


def fixture(job):
    from types import SimpleNamespace
    from uuid import uuid4
    job_id = str(uuid4())
    slots = ["01", "02", "03"]
    plan = dict(job_id=job_id, fabric_id=job_id, relationship=link.RELATIONSHIP,
                plan_sha256="e"*64, slots=[dict(slot=s, run_id="fixture-"+s,
                backend_cidr=f"172.27.{224+2*int(s)}.0/24") for s in slots])
    return SimpleNamespace(job=job, plan=plan, boots={s: str(uuid4()) for s in slots},
            owners={s: sha256(s.encode()).hexdigest() for s in slots},
            gates={s: {g: {"samples": [dict(session=sha256((s+g).encode()).hexdigest(), guest_ns=100)]}
                        for g in ("01", "06")} for s in slots},
            serial=1, prefix="h", limits={}, guard=lambda: 200.)


def unit(job):
    from types import SimpleNamespace
    import time
    proto = fixture(job)
    pair = link.spec(proto.plan, 1, False, proto.boots, proto.owners, proto.gates)
    newer = link.spec(proto.plan, 2, False, proto.boots, proto.owners, proto.gates)
    tx = "3"*32
    frame = guest.request(pair, tx)
    route = link.Courier(pair)
    route.transition("disabled")
    assert route.issue("02", tx, frame) is None
    route.transition("enabled")
    for slot, packet in [("01", frame), ("02", guest.request(newer, tx)),
                         ("02", frame.replace("/item", "/other")), ("02", frame+"extra")]:
        assert route.issue(slot, tx, packet) is None
    assert route.issue("02", tx, frame) == frame
    assert route.issue("02", tx, frame) is None
    for slot, packet in [("03", guest.response(pair, tx)), ("01", guest.response(newer, tx))]:
        try:
            route.reply(slot, tx, packet)
        except ValueError:
            pass
        else:
            raise AssertionError("unexpected stale reply")
    assert route.reply("01", tx, guest.response(pair, tx)) == guest.response(pair, tx)
    route.transition("revoked")
    assert route.issue("02", tx, frame) is None
    print("PASS courier direction, one-shot scope, frame validation and stale-generation rejection")

    # Trigger cancellation in an enabled replacement, preserving partial
    # observations and ensuring the worker revokes before teardown.
    clock = SimpleNamespace(monotonic_ns=time.monotonic_ns, sleep=lambda seconds: None)
    with patch.object(host, "time", clock), mock_exchange():
        link.run_window(proto, 1)
        link.run_window(proto, 1, gap=True)
        exchange = link.invoke

        def interrupt(protocol, argv):
            if json.loads(argv[-1])["op"] == "deliver":
                raise KeyboardInterrupt()
            return exchange(protocol, argv)

        with patch.object(link, "invoke", interrupt):
            try:
                link.run_window(proto, 2)
            except KeyboardInterrupt:
                pass
            else:
                raise AssertionError("expected interrupted replacement")
    rows = host.lines(job/"fabric/link.jsonl")
    assert [r["op"] for r in rows[-4:]] == ["deliver.begin", "deliver.failed", "emergency.begin", "emergency"]
    assert json.loads(rows[-1]["stdout"])["bound"] is False and not proto.limits
    print("PASS interrupted replacement preserves failed action and revocation")


def simulated_channel():
    """AF_UNIX stand-in for hosts that explicitly forbid all socket creation."""
    from queue import Empty, Queue
    listeners = {}

    class Channel:
        def __init__(self):
            self.incoming = Queue()
            self.address = self.peer = None

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.close()

        def settimeout(self, seconds):
            self.limit = seconds

        def bind(self, address):
            assert address not in listeners
            self.address = address

        def listen(self, backlog):
            assert backlog == 1
            listeners[self.address] = self

        def connect(self, address):
            bound = listeners.get(address)
            if not bound:
                raise ConnectionRefusedError
            self.peer = Channel()
            self.peer.peer = self
            bound.incoming.put(self.peer)

        def accept(self):
            return self.recv(None), None

        def send(self, data):
            self.peer.incoming.put(data)
            return len(data)

        def recv(self, size):
            try:
                return self.incoming.get(timeout=self.limit)
            except Empty:
                raise TimeoutError from None

        def close(self):
            if self.address:
                del listeners[self.address]

    return Channel


def local(job):
    """Exercise the packaged guest processes over real AF_UNIX, with no IP network."""
    import errno
    import socket
    import subprocess

    class NoRoute:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def settimeout(self, value):
            assert value == 2

        def connect(self, address):
            assert address[1] == 5432
            raise OSError(errno.ENETUNREACH, "fixture denial")

    proto = fixture(job)
    children = []
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import nullcontext
    offline = sys.argv[2:] == ["--offline"]
    executor = ThreadPoolExecutor(max_workers=4)
    futures = []
    channels = patch.object(guest, "channel", simulated_channel()) if offline else nullcontext()

    def execute(protocol, argv):
        opt = json.loads(argv[-1])
        op = opt["op"]
        if op == "backend":
            with patch.object(socket, "socket", return_value=NoRoute()):
                return 0, host.encoded(guest.run(**opt)).decode(), ""
        if op == "context":
            # Synthetic observation for the absent VM/Docker layer only.
            out = dict(json.loads(argv[-3]), published_ports=[], observer="a"*64,
                       observer_pid=42, observer_start=1234, guest_ns=host.time.monotonic_ns())
            return 0, host.encoded(out).decode(), ""
        if offline:
            if op in ("spawn", "listen"):
                futures.append(executor.submit(guest.run, **opt))
                return 0, "", ""
            return 0, host.encoded(guest.run(**opt)).decode(), ""
        args = [sys.executable, "-IB", "-c", argv[-2], argv[-1]]
        if op in ("spawn", "listen"):
            children.append(subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                             stderr=subprocess.PIPE))
            return 0, "", ""
        proc = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, timeout=15)
        assert proc.returncode == 0, (op, proc.stderr)
        return proc.returncode, proc.stdout.decode(), proc.stderr.decode()

    try:
        with channels, patch.object(link, "invoke", execute):
            link.run_window(proto, 1)
            link.run_window(proto, 1, gap=True)
            link.run_window(proto, 2)
        for future in futures:
            assert future.result(timeout=5) is None
        for child in children:
            out, err = child.communicate(timeout=5)
            assert (child.returncode, out, err) == (0, b"", b""), (out, err)
        rows = host.lines(job/"fabric/link.jsonl")
        records = [json.loads(r["stdout"]) for r in rows if r["op"] == "record"]
        received = [json.loads(r["stdout"]) for r in rows if r["op"] == "receive"]
        assert len(records) == len(received) == 2 and records[0]["tx"] != records[1]["tx"]
        for record, receipt in zip(records, received):
            assert record["response"] == receipt["response"] and record["tx"] == receipt["tx"]
            assert record["actor"] != receipt["actor"]
        assert sum(r["op"] == "timeout" for r in rows) == 7
        label = "offline queue fixture" if offline else "local AF_UNIX"
        print("PASS", label, "packaged endpoints, 2 generations, 7 receive timeouts, 2 matched HTTP exchanges")
    finally:
        executor.shutdown(wait=False)
        for child in children:
            if child.poll() is None:
                child.kill()
                child.communicate()


if __name__ == "__main__":
    from tempfile import TemporaryDirectory
    for function in (unit, local):
        with TemporaryDirectory() as folder:
            function(Path(folder).resolve())
