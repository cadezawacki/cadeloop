"""Hold a loop to the transport/protocol contract under random traffic.

The differential scenarios (tests/unit/test_differential.py) compare a
loop with asyncio one step at a time, with the loop left to settle
between steps. What they cannot reach is what happens *inside* one loop
iteration: a write made by data_received while a resume_writing for the
same transport is queued, a close() landing between a send completing
and the protocol being told. Two flow-control bugs lived exactly there.

This runs a server whose protocol misbehaves on purpose -- answers
incoming data with bursts of up to megabytes whether or not it has been
paused, pauses and resumes reading from timers, writes from
resume_writing, closes and aborts mid-stream -- against clients on
threads that stall, flood, half-close and reset at random. It compares
nothing with another loop. It checks what every loop owes a protocol:

* connection_made first, connection_lost last and exactly once;
* pause_writing and resume_writing strictly alternate, pause first;
* no data_received after pause_reading() has returned, after close()
  or abort(), after eof_received, or after connection_lost;
* eof_received at most once;
* nothing reported to the loop's exception handler (asyncio's own
  streams and TLS layers assert on a broken sequence, and that is where
  the assertion lands);
* every connection is lost once its client is gone.

    python tests/stress/contract_stress.py --loop cadeloop --tls native --seconds 60

exits non-zero and prints the violations if there are any. Running it
with --loop asyncio checks the checker, and asyncio does report failures
of its own under this traffic: from its selector transport, a second
_call_connection_lost after the socket has been let go; and over TLS,
sslproto's two around an EOF that arrives while reading is paused --
connections never told their client had gone (a close() it does not act
on), and "cannot switch state from ...UNWRAPPED to ...SHUTDOWN" after an
abort(). This loop's TLS has neither: tcp._SSLProtocol, and the port.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import socket
import ssl
import struct
import sys
import threading
import time

BURST = memoryview(bytes(6 << 20))


class Checked(asyncio.Protocol):
    """The server side of one connection: traffic and bookkeeping."""

    def __init__(self, loop, rng, report, tls):
        self.loop, self.rng, self.report, self.tls = loop, rng, report, tls
        self.state = "new"
        self.paused = False
        self.reading_paused = False
        self.closed = False
        self.eof = False
        self.transport = None

    def check(self, ok, what):
        if not ok:
            self.report(f"{what} (state {self.state}, paused {self.paused}, closed {self.closed})")

    # -- the contract -----------------------------------------------------

    def connection_made(self, transport):
        self.check(self.state == "new", "connection_made twice")
        self.state, self.transport = "open", transport
        self.report.opened(self)

    def connection_lost(self, exc):
        self.check(self.state == "open", "connection_lost without a connection, or twice")
        self.state = "lost"
        self.report.lost(self)

    def pause_writing(self):
        self.check(self.state == "open", "pause_writing outside a connection")
        self.check(not self.paused, "pause_writing twice in a row")
        self.paused = True

    def resume_writing(self):
        self.check(self.state == "open", "resume_writing outside a connection")
        self.check(self.paused, "resume_writing without a pause before it")
        self.paused = False
        # What a TLS layer does here: there is something it held back.
        if self.rng.random() < 0.3 and not self.transport.is_closing():
            self.transport.write(b"r" * self.rng.randrange(1, 4000))

    def eof_received(self):
        self.check(self.state == "open", "eof_received outside a connection")
        self.check(not self.eof, "eof_received twice")
        self.eof = True
        # Keep the write side open half the time (not an option over TLS),
        # as a server with a response still to finish would, and then
        # finish: a transport kept open has no way to learn the client left.
        if (not self.tls) and self.rng.random() < 0.5:
            self.loop.call_later(self.rng.uniform(0, 0.05), self.finish)
            return True
        return False

    def data_received(self, data):
        self.check(self.state == "open", "data_received outside a connection")
        self.check(not self.eof, "data_received after eof_received")
        self.check(not self.closed, "data_received after close() or abort()")
        self.check(not self.reading_paused, "data_received after pause_reading() returned")
        self.report.bytes_in += len(data)
        rng, transport = self.rng, self.transport
        # Answer with a burst, paused or not, and whatever the size of
        # what came in: a few bytes can be answered with megabytes.
        burst = rng.choice((0, len(data), len(data), 4096, 65536, 1 << 20, len(BURST)))
        if burst:
            transport.write(BURST[:burst])
        roll = rng.random()
        if roll < 0.06:
            transport.pause_reading()
            self.reading_paused = True
            if rng.random() < 0.2:
                # Leave without reading the rest, as a client done with a
                # response does. Over TLS, with the peer's EOF already in,
                # this is the close() asyncio's sslproto never acts on.
                self.loop.call_later(rng.uniform(0, 0.05), self.finish)
            else:
                self.loop.call_later(rng.uniform(0, 0.02), self.resume)
        elif roll < 0.08:
            self.closed = True
            transport.close()
        elif roll < 0.085:
            self.closed = True
            transport.abort()
        elif roll < 0.10:
            low = rng.choice((0, 1024, 16384))
            transport.set_write_buffer_limits(high=low + rng.choice((0, 4096, 65536, 1 << 20)), low=low)

    def resume(self):
        if self.state == "open" and not self.closed:
            self.reading_paused = False
            self.transport.resume_reading()

    def finish(self):
        if self.state == "open" and not self.closed:
            self.closed = True
            self.transport.close()


class Report:
    def __init__(self):
        self.violations = []
        self.open = set()
        self.connections = 0
        self.bytes_in = 0

    def __call__(self, what):
        if len(self.violations) < 50:
            self.violations.append(what)

    def opened(self, proto):
        self.connections += 1
        self.open.add(proto)

    def lost(self, proto):
        self.open.discard(proto)


def client(port, seed, stop, tls_ctx, errors):
    """A peer on its own thread: floods, stalls, half-closes, resets."""
    rng = random.Random(seed)
    blob = os.urandom(1 << 18)
    while not stop.is_set():
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=5)
            if tls_ctx is not None:
                sock = tls_ctx.wrap_socket(sock, server_hostname="localhost")
            sock.settimeout(0.05)
            for _ in range(rng.randrange(1, 60)):
                if stop.is_set():
                    break
                act = rng.random()
                if act < 0.40:
                    n = rng.choice((1, 100, 1000, 16384, 65536, 1 << 18))
                    try:
                        sock.sendall(blob[:n])
                    except (TimeoutError, ssl.SSLWantWriteError):
                        pass  # the server is not reading: leave it
                elif act < 0.60:
                    # A few bytes, then everything the server has queued, at
                    # once: its socket turns readable and writable in the
                    # same instant, with a burst of its own to write.
                    try:
                        sock.send(blob[: rng.choice((1, 10, 100))])
                        sock.settimeout(rng.choice((0.001, 0.003)))
                        while sock.recv(1 << 20):
                            pass
                    except (TimeoutError, ssl.SSLWantReadError, ssl.SSLWantWriteError):
                        pass
                    finally:
                        sock.settimeout(0.05)
                elif act < 0.85:
                    try:
                        for _ in range(rng.randrange(1, 40)):
                            if not sock.recv(rng.choice((1, 4096, 1 << 16, 1 << 20))):
                                break
                    except (TimeoutError, ssl.SSLWantReadError):
                        pass
                elif act < 0.93:
                    time.sleep(rng.uniform(0, 0.03))  # a reader that stalls
                elif act < 0.96 and tls_ctx is None:
                    sock.shutdown(socket.SHUT_WR)
                else:
                    break
            if rng.random() < 0.3:  # leave with a reset
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
        except (ConnectionError, TimeoutError, ssl.SSLError, OSError):
            pass  # the server closing or aborting on its side is part of the traffic
        except Exception as exc:  # noqa: BLE001 -- anything else is a finding about this script
            errors.append(repr(exc))
            return


def make_loop(kind, tls):
    if kind == "asyncio":
        return asyncio.new_event_loop()
    from cadeloop.loop import Loop

    return Loop(native_tls=(tls == "native"))


def run(kind="cadeloop", tls="off", seconds=10.0, clients=8, seed=1) -> list[str]:
    """Run the stress; returns what went wrong (empty if nothing did)."""
    report = Report()
    rng = random.Random(seed)
    loop = make_loop(kind, tls)
    handled = []
    loop.set_exception_handler(lambda lp, context: handled.append(context))
    server_ctx = client_ctx = None
    if tls != "off":
        import trustme

        ca = trustme.CA()
        server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ca.issue_cert("localhost", "127.0.0.1").configure_cert(server_ctx)
        client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(client_ctx)
    stop = threading.Event()
    errors: list[str] = []

    async def main():
        # A TLS close() waits for the peer's close_notify, and a peer that
        # is gone sends none: two seconds of that, not sslproto's thirty,
        # so the wait is over before the count of what is left is taken.
        patience = {} if server_ctx is None else {"ssl_shutdown_timeout": 2.0}
        server = await loop.create_server(
            lambda: Checked(loop, rng, report, tls != "off"), "127.0.0.1", 0, ssl=server_ctx, **patience
        )
        port = server.sockets[0].getsockname()[1]
        threads = [
            threading.Thread(
                target=client, args=(port, seed * 1000 + i, stop, client_ctx, errors), daemon=True
            )
            for i in range(clients)
        ]
        for t in threads:
            t.start()
        await asyncio.sleep(seconds)
        stop.set()
        for t in threads:
            await loop.run_in_executor(None, t.join, 10)
        # Every client is gone: every connection must be told so.
        for _ in range(500):
            if not report.open:
                break
            await asyncio.sleep(0.01)
        leftover = len(report.open)
        for proto in list(report.open):
            proto.transport.abort()
        server.close()
        await server.wait_closed()
        await asyncio.sleep(0.05)
        return leftover

    try:
        leftover = loop.run_until_complete(main())
    finally:
        loop.close()
    problems = list(dict.fromkeys(report.violations))
    for context in handled[:10]:
        problems.append(f"exception handler: {context.get('message')}: {context.get('exception')!r}")
    if leftover:
        problems.append(f"{leftover} connection(s) never told their client had gone")
    problems += [f"client thread: {e}" for e in errors[:5]]
    if report.connections < 5:
        problems.append(f"only {report.connections} connections were made: nothing was tested")
    run.last = (report.connections, report.bytes_in)
    return problems


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--loop", default="cadeloop", choices=("cadeloop", "asyncio"))
    ap.add_argument("--tls", default="off", choices=("off", "stdlib", "native"))
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    problems = run(a.loop, a.tls, a.seconds, a.clients, a.seed)
    connections, received = run.last
    print(
        f"{a.loop}, tls {a.tls}, seed {a.seed}: {connections} connections, "
        f"{received >> 20} MiB received in {a.seconds:.0f} s"
    )
    for p in problems:
        print("  PROBLEM:", p)
    print("ok" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
