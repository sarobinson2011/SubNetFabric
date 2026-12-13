"""Bounded Fabric v1 endpoints. Executed only inside an owned observer.

Linux abstract Unix addresses belong to this container's network namespace.
No host listener, file, service registration, or IP route is created.
"""
import errno
import json
import secrets
import socket
import sys
import time

NS = 10**9
MAX = 4096


def check(ok):
    if not ok:
        raise ValueError("invalid Fabric frame or session")


def wire(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def request(pair, tx, reverse=False):
    src, dst = ("provider", "client") if reverse else ("client", "provider")
    return ("GET /item HTTP/1.1\r\nHost: " + pair[dst]["vn"] + "\r\n"
            "X-Fabric: " + pair["job"] + "\r\nX-Source: " + pair[src]["boot_id"] +
            "\r\nX-Target: " + pair[dst]["boot_id"] + "\r\nX-Generation: " +
            str(pair["generation"]) + "\r\nX-Transaction: " + tx +
            "\r\nConnection: close\r\n\r\n")


def response(pair, tx):
    body = wire(dict(item="blue-pebble", generation=pair["generation"], transaction=tx,
                     provider=pair["provider"]["boot_id"]))
    return ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " +
            str(len(body)) + "\r\nConnection: close\r\n\r\n" + body)


def address(pair, tx=""):
    return "\0snf." + pair["job"] + "." + str(pair["generation"]) + "." + (tx or "item")


def read(stream):
    data = stream.recv(MAX + 1)
    check(0 < len(data) <= MAX)
    return data.decode("ascii")


def put(stream, value):
    data = value.encode("ascii")
    check(0 < len(data) <= MAX and stream.send(data) == len(data))


def channel():
    # A single bounded packet carries exactly one frame, even on short reads.
    return socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)


def connect(address, limits):
    end = time.monotonic() + limits["startup"]
    while True:
        try:
            sock = channel()
            sock.settimeout(limits["socket"])
            sock.connect(address)
            return sock
        except ConnectionRefusedError:
            sock.close()
            if time.monotonic() >= end:
                raise
            time.sleep(.05)


def exchange(addr, msg, limits):
    with connect(addr, limits) as sock:
        put(sock, msg)
        return read(sock)


def accept(server, limits):
    stream, _ = server.accept()
    stream.settimeout(limits["socket"])
    return stream


def serve(pair, limits):
    """Only one nonlocal GET. Retain its independent receipt until explicit close."""
    actor, record = secrets.token_hex(16), None
    with channel() as server:
        server.settimeout(limits["idle"])
        server.bind(address(pair))
        server.listen(1)
        for _ in range(5):  # local, remote, receipt, local, close
            with accept(server, limits) as conn:
                message = read(conn)
                if message == "stop" and record:
                    put(conn, wire(dict(actor=actor, guest_ns=time.monotonic_ns(), stopped=True)))
                    return
                if message == "record" and record:
                    put(conn, wire(dict(record, guest_ns=time.monotonic_ns())))
                    continue
                # Readiness uses the same parser, item and listener. Zero is
                # reserved for this local check and cannot become a receipt.
                tx = message.partition("X-Transaction: ")[2].split("\r", 1)[0]
                check(len(tx) == 32 and all(c in "0123456789abcdef" for c in tx))
                check(message == request(pair, tx))
                reply = response(pair, tx)
                if tx != "0" * 32:
                    check(record is None)
                    record = dict(actor=actor, request=message, response=reply, tx=tx)
                put(conn, wire(dict(actor=actor, guest_ns=time.monotonic_ns(),
                                    response=reply, request=message, tx=tx)))
        raise ValueError("missing listener stop")


def send(pair, limits, tx, reverse, wait):
    """Issue from the VN and listen only for the reply to this transaction.

    The egress frame goes to the courier. If the courier drops it, an
    actual receive deadline in the VN expires. The expired result becomes
    readable on a separate address only after this deadline.
    """
    actor = secrets.token_hex(16)
    addr = address(pair, tx)
    with channel() as server:
        server.settimeout(limits["idle"])
        server.bind(addr)
        server.listen(1)
        with accept(server, limits) as conn:
            check(read(conn) == "issue")
            packet = request(pair, tx, reverse)
            started = time.monotonic_ns()
            put(conn, wire(dict(actor=actor, request=packet, tx=tx, guest_ns=started)))
        server.settimeout(wait)
        try:
            conn = accept(server, limits)
        except TimeoutError:
            now = time.monotonic_ns()
            result = dict(actor=actor, tx=tx, guest_ns=now, elapsed_ns=now-started, outcome="timeout")
        else:
            with conn:
                reply = read(conn)
                check(not reverse and reply == response(pair, tx))
                now = time.monotonic_ns()
                put(conn, wire(dict(actor=actor, tx=tx, guest_ns=now, elapsed_ns=now-started,
                                    response=reply)))
            return
    with channel() as reports:
        reports.settimeout(limits["idle"])
        reports.bind(addr + ".result")
        reports.listen(1)
        with accept(reports, limits) as conn:
            check(read(conn) == "timeout")
            put(conn, wire(result))


def denied_backend(pair, limits, tx):
    # Only the peer's allocated PostgreSQL address in the isolated fixture.
    target = pair["backend"]
    start = time.monotonic_ns()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(limits["negative"])
        try:
            sock.connect(tuple(target))
        except OSError as exc:
            code = errno.ETIMEDOUT if isinstance(exc, TimeoutError) else exc.errno
            check(code in {errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ETIMEDOUT, errno.ECONNREFUSED})
        else:
            raise ValueError("unexpected backend access")
    now = time.monotonic_ns()
    return dict(guest_ns=now, elapsed_ns=now-start, tx=tx, error=code, target=target, connected=False)


def run(pair, limits, op, slot, tx, frame, wait):
    if op == "listen":
        return serve(pair, limits)
    if op == "spawn":
        return send(pair, limits, tx, slot == pair["provider"]["slot"], wait)
    if op == "backend":
        return denied_backend(pair, limits, tx)
    if op == "closed":
        with channel() as probe:
            probe.settimeout(limits["socket"])
            try:
                probe.connect(address(pair))
            except ConnectionRefusedError:
                return dict(guest_ns=time.monotonic_ns(), closed=True)
            raise ValueError("listener still present")
    msg = request(pair, "0" * 32) if op == "ready" else frame or op
    addr = address(pair, tx if op in ("issue", "receive", "timeout") else "")
    if op == "timeout":
        addr += ".result"
    return json.loads(exchange(addr, msg, limits))


if __name__ == "__main__":
    result = run(**json.loads(sys.argv[1]))
    if result is not None:
        print(wire(result))
