"""Benchmark runner: native load (bench/loadgen) against real servers.

  python bench/suite/run_suite.py --suite http,echo,ws,tls,idle \
      --pkg baseline=PATH --pkg candidate=PATH --reps 3 --out DIR

Runs on Windows and Linux. The contenders follow the platform: winloop on
Windows is uvloop on Linux, and Linux adds granian and uvicorn's standard
stack (httptools + websockets on uvloop), which do not run on Windows.

Each (contender, rep) gets a FRESH server process. A server is used only
once a real request through it succeeds (no startup sleeps). While the
load runs, the server's whole process tree is sampled: a venv python.exe
is a launcher whose CHILD is the interpreter, and spawn-model workers are
grandchildren. Contender order rotates every rep. Every run is one JSON
line in DIR/runs.jsonl, kept whole (histograms included): nothing is
averaged away here; report.py aggregates.

Suites: http, ws, tls, echo (the bare ASGI app and a bare protocol), app
(the FastAPI app: JSON, a sync handler, file responses), log (plaintext
with each server's access log on), tlsecho (TLS at the loop level), idle,
overload.

How much the numbers can be trusted is measured, not assumed:

* `--pkg control=DIR --pkg candidate=DIR` with the SAME directory runs
  one build under two names. Whatever separates the two is the suite's
  own resolution on this machine, and report.py prints it.
* `--reps` is the number of fresh-process runs per cell; report.py turns
  them into a confidence interval for the median. `--rep-offset` continues
  the numbering and the rotation when a session is run in several pieces.
* Every run records the time the hypervisor took from this VM while it
  ran (`steal`), and the load generator's own CPU time, so a run that was
  disturbed, or one limited by the load generator and not by the server,
  can be told apart from a slow server.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import platform
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
if os.name == "nt":
    import winproc as procstat  # noqa: E402
else:
    import linproc as procstat  # noqa: E402

WINDOWS = os.name == "nt"
# The compiled third-party loop that uvicorn is usually paired with.
ALT_LOOP = "winloop" if WINDOWS else "uvloop"

PY = sys.executable
SERVERS = os.path.join(HERE, "servers.py")
_ports = itertools.count(20000 + os.getpid() % 2000 * 10)


def free_port() -> int:
    while True:
        p = next(_ports)
        s = socket.socket()
        try:
            s.bind(("127.0.0.1", p))
            return p
        except OSError:
            continue
        finally:
            s.close()


# ---- contenders ------------------------------------------------------------

CADELOOP_ONLY = False


ONLY: set[str] = set()


def only(cons):
    """Drop the third-party contenders (an A/B of two cadeloop builds), or
    keep just the ones named by --only."""
    if ONLY:
        return [c for c in cons if c[0] in ONLY]
    return [c for c in cons if c[0].startswith("cadeloop[")] if CADELOOP_ONLY else cons


def http_contenders(pkgs):
    out = []
    for name, path in pkgs.items():
        out.append((f"cadeloop[{name}]", ["--impl", "cadeloop"], path))
    if CADELOOP_ONLY and not ONLY:
        return out
    any_pkg = next(iter(pkgs.values()))
    cand = pkgs.get("candidate", any_pkg)
    out += [
        ("uvicorn+asyncio", ["--impl", "uvicorn", "--loop", "asyncio"], any_pkg),
        (f"uvicorn+{ALT_LOOP}", ["--impl", "uvicorn", "--loop", ALT_LOOP], any_pkg),
        ("uvicorn+cadeloop", ["--impl", "uvicorn", "--loop", "cadeloop"], cand),
        ("hypercorn+asyncio", ["--impl", "hypercorn", "--loop", "asyncio"], any_pkg),
    ]
    out += linux_extras(any_pkg)
    return only(out)


def linux_extras(pkg):
    """Servers that only run on Linux: uvicorn as `uvicorn[standard]`
    installs it (httptools and websockets on uvloop), and granian."""
    if WINDOWS:
        return []
    return [
        ("uvicorn[standard]", ["--impl", "uvicorn", "--loop", "uvloop", "--http", "httptools",
                               "--ws", "websockets"], pkg),
        ("granian", ["--impl", "granian"], pkg),
    ]


HTTP_WORKLOADS = [
    # name, loadgen args
    ("plaintext-c64", ["-path", "/", "-c", "64", "-expect-body", "Hello, World!"]),
    ("plaintext-c1", ["-path", "/", "-c", "1", "-expect-body", "Hello, World!"]),
    ("pipelined16-c64", ["-path", "/", "-c", "64", "-pipeline", "16", "-expect-len", "13"]),
    ("json-c64", ["-path", "/json", "-c", "64"]),
    ("large64k-c64", ["-path", "/large", "-c", "64", "-expect-len", "65536"]),
    ("stream1m-c16", ["-path", "/stream", "-c", "16", "-expect-len", "1048576"]),
    ("upload16k-c64", ["-path", "/upload", "-c", "64", "-body", "16384", "-expect-body", "16384"]),
    ("sleep1ms-c64", ["-path", "/sleep", "-c", "64", "-expect-len", "13"]),
    ("churn-c16", ["-path", "/", "-c", "16", "-churn", "-expect-len", "13"]),
]


# The FastAPI app (fapp.py), on every HTTP contender.
APP_WORKLOADS = [
    ("fastapi-json-c64", ["-path", "/model", "-c", "64"]),
    ("fastapi-sync-c64", ["-path", "/sync", "-c", "64"]),
    ("fastapi-file64k-c64", ["-path", "/file64k", "-c", "64", "-expect-len", "65536"]),
    ("fastapi-file1m-c16", ["-path", "/file1m", "-c", "16", "-expect-len", "1048576"]),
]


def host_steal() -> float | None:
    """Seconds of CPU the hypervisor has withheld from this machine since
    boot (Linux guests; None elsewhere)."""
    try:
        with open("/proc/stat") as f:
            fields = f.readline().split()
        return int(fields[8]) / os.sysconf("SC_CLK_TCK")
    except (OSError, IndexError, ValueError, AttributeError):
        return None


# ---- server lifecycle ------------------------------------------------------

class Server:
    def __init__(self, label, args, pkg, kind="http", probe="http", tls=None):
        self.label = label
        self.port = free_port()
        env = dict(os.environ)
        # The child starts in HERE. Resolve the caller's paths first or
        # a relative --pkg may silently benchmark a site-installed build.
        env["PYTHONPATH"] = os.pathsep.join([os.path.abspath(pkg), HERE]) if pkg else HERE
        env.pop("CADELOOP_COARSE_TIMERS", None)
        cmd = [PY, SERVERS, kind, "--port", str(self.port), *args]
        if tls:
            cmd += ["--tls", *map(os.path.abspath, tls)]
        self.cmd = cmd
        self.log = open(os.path.join(OUT, f"server-{label.replace('[', '_').replace(']', '')}-{self.port}.log"), "w")
        self.proc = subprocess.Popen(cmd, env=env, cwd=HERE, stdout=self.log, stderr=subprocess.STDOUT)
        self.sampler = procstat.TreeSampler(self.proc.pid)
        self.probe = probe
        self.tls = bool(tls)

    def wait_ready(self, timeout=30.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.label} exited with {self.proc.returncode} before ready")
            try:
                if self._probe_once():
                    return
            except OSError as e:
                last = e
            time.sleep(0.05)
        raise RuntimeError(f"{self.label} not ready in {timeout}s ({last})")

    def _probe_once(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
            if self.probe == "echo":
                s.sendall(b"ping")
                return s.recv(16) == b"ping"
            if self.probe == "tlsecho":
                import ssl

                ctx = ssl.create_default_context()
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
                with ctx.wrap_socket(s) as tls:
                    tls.sendall(b"ping")
                    return tls.recv(16) == b"ping"
            if self.tls:
                import ssl

                ctx = ssl.create_default_context()
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
                s = ctx.wrap_socket(s)
            s.sendall(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            data = b""
            while b"Hello, World!" not in data:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
            return data.startswith(b"HTTP/1.1 200") and b"Hello, World!" in data

    def alive(self):
        return self.proc.poll() is None

    def stop(self):
        code = self.proc.poll()
        if code is None:
            procstat.kill_tree(self.proc.pid)
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                pass
        self.sampler.close()
        self.log.close()
        return code


# ---- one measured run ------------------------------------------------------

LOADGEN = None
# Extra loadgen flags for every run (--loadgen-procs).
LOADGEN_ARGS: list[str] = []
LOADGEN_PROCS = 0
# Added to every rep number: the numbering and the rotation continue
# across the invocations of one session (--rep-offset).
REP_OFFSET = 0
OUT = None


def run_load(server: Server, args, duration, warmup, extra_meta):
    samples = []
    stop = threading.Event()

    def sample():
        while not stop.is_set():
            try:
                samples.append(server.sampler.sample())
            except Exception:  # a sampler failure must not kill the run
                pass
            stop.wait(0.5)

    tcp0 = procstat.tcp_stats()
    th = threading.Thread(target=sample, daemon=True)
    cmd = [LOADGEN, "-port", str(server.port), "-d", str(duration), "-warmup", str(warmup), *LOADGEN_ARGS, *args]
    steal0 = host_steal()
    t0 = time.perf_counter()
    th.start()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=duration + warmup + 60)
    finally:
        # Even a failed launch or timeout must retire the sampler before
        # with_server closes it and moves on to the next contender.
        stop.set()
        th.join()
    wall = time.perf_counter() - t0
    steal1 = host_steal()
    tcp1 = procstat.tcp_stats()
    res = None
    if "RESULT " in proc.stdout:
        res = json.loads(proc.stdout.split("RESULT ", 1)[1])
    rec = {
        **extra_meta,
        "server": server.label,
        "server_cmd": server.cmd,
        "loadgen_cmd": cmd,
        "loadgen_exit": proc.returncode,
        "loadgen_stderr": proc.stderr[-2000:],
        "server_alive_after": server.alive(),
        "wall_s": wall,
        # Share of the machine's CPU time the hypervisor withheld while
        # this run was going: a disturbed run announces itself here.
        "steal_pct": (steal1 - steal0) / (wall * (os.cpu_count() or 1)) * 100
        if steal0 is not None and steal1 is not None and wall > 0 else None,
        "loadgen_procs": LOADGEN_PROCS or None,
        "tcp_delta": {k: tcp1[k] - tcp0[k] for k in ("InSegs", "OutSegs", "RetransSegs", "EstabResets", "AttemptFails")},
        "tcp_after": {k: tcp1[k] for k in ("CurrEstab", "NumConns")},
        "samples": samples,
        "result": res,
    }
    # Server cost over the measured window only (samples after warmup).
    if res and samples:
        t_start = samples[0]["t"] + warmup
        win = [s for s in samples if s["t"] >= t_start] or samples
        a, b = win[0], win[-1]
        dt = b["t"] - a["t"]
        if dt > 0:
            measured = duration or res.get("measured_s") or dt
            ok_in_win = res["ok"] * min(1.0, dt / measured)
            rec["server_cpu"] = {
                "user_pct": (b["cpu_user"] - a["cpu_user"]) / dt * 100,
                "kernel_pct": (b["cpu_kernel"] - a["cpu_kernel"]) / dt * 100,
                "us_per_op": ((b["cpu_user"] - a["cpu_user"]) + (b["cpu_kernel"] - a["cpu_kernel"]))
                / max(ok_in_win, 1) * 1e6,
                "ctx_switches_per_op": (b["ctx_switches"] - a["ctx_switches"]) / max(ok_in_win, 1),
            }
        rec["server_mem_peak"] = {
            "private": max(s["private"] for s in samples),
            "ws": max(s["ws"] for s in samples),
            "handles": max(s["handles"] for s in samples),
            "threads": max(s["threads"] for s in samples),
        }
        rec["server_mem_end"] = {k: samples[-1][k] for k in ("private", "ws", "handles", "threads")}
    with open(os.path.join(OUT, "runs.jsonl"), "a") as f:
        f.write(json.dumps(rec) + "\n")
    lu = (res or {}).get("latency_us", {})
    cpu = rec.get("server_cpu", {})
    print(f"  {extra_meta.get('workload', ''):<18} {server.label:<22} "
          f"{(res or {}).get('rate', 0):>10.0f}/s  p50 {lu.get('p50', 0):>8.0f}us p99 {lu.get('p99', 0):>9.0f}us "
          f"err {(res or {}).get('error_total', '?')} cpu/op {cpu.get('us_per_op', 0):.1f}us "
          f"{'' if server.alive() else 'SERVER DIED'}", flush=True)
    return rec


def with_server(label, args, pkg, kind, probe, tls, fn, meta=None):
    """`meta` (suite, rep, workloads) goes into the error row of a server
    that failed, so the report counts the runs it never made as failed
    instead of not counting them at all."""
    s = Server(label, args, pkg, kind=kind, probe=probe, tls=tls)
    try:
        s.wait_ready()
        mem0 = s.sampler.sample()
        fn(s, mem0)
    except Exception as e:
        print(f"  !! {label}: {e}", flush=True)
        with open(os.path.join(OUT, "runs.jsonl"), "a") as f:
            f.write(json.dumps({**(meta or {}), "server": label, "error": str(e), "args": args}) + "\n")
    finally:
        code = s.stop()
        if code is not None:
            print(f"  !! {label} had exited with {code}", flush=True)


# ---- suites ----------------------------------------------------------------

def run_matrix(suite, cons, workloads, reps, dur, warm, *, mode, kind="http", probe="http", tls=None):
    """Every workload against every contender, `reps` times: a fresh
    server per (contender, rep), its workloads back to back, and the
    order of contenders rotated one place each rep."""
    if not cons or not workloads:
        return
    for rep in range(REP_OFFSET, REP_OFFSET + reps):
        order = cons[rep % len(cons):] + cons[:rep % len(cons)]
        print(f"[{suite} rep {rep}]", flush=True)
        for label, args, pkg in order:
            def body(s, mem0, rep=rep, label=label):
                for name, la in workloads:
                    if not s.alive():
                        # Recorded, not skipped: the report counts it as a
                        # failed run of this cell.
                        with open(os.path.join(OUT, "runs.jsonl"), "a") as f:
                            f.write(json.dumps({"suite": suite, "workload": name, "rep": rep, "server": label,
                                                "result": None, "error": "server died earlier"}) + "\n")
                        continue
                    run_load(s, ["-mode", mode, *la], dur, warm,
                             {"suite": suite, "workload": name, "rep": rep, "mem_idle": mem0})
            with_server(label, args, pkg, kind, probe, tls, body,
                        {"suite": suite, "rep": rep, "workloads": [name for name, _ in workloads]})


def suite_http(pkgs, reps, dur, warm, workloads=None):
    wl = [w for w in HTTP_WORKLOADS if not workloads or w[0] in workloads]
    run_matrix("http", http_contenders(pkgs), wl, reps, dur, warm, mode="http")


def suite_app(pkgs, reps, dur, warm, workloads=None):
    """The FastAPI app on every HTTP contender."""
    cons = [(label, [*args, "--app", "fapp"], pkg) for label, args, pkg in http_contenders(pkgs)]
    wl = [w for w in APP_WORKLOADS if not workloads or w[0] in workloads]
    run_matrix("app", cons, wl, reps, dur, warm, mode="http")


def suite_log(pkgs, reps, dur, warm):
    """Plaintext with the access log on: each server's own, written the
    way it writes it by default (stdout, which the runner sends to a
    file), and cadeloop's two -- the native one to a file, and the one
    through Python's `logging`."""
    # OUT can hold logs from other runs. Keep the disposable native
    # access logs in a private directory, even when a run fails.
    with tempfile.TemporaryDirectory(dir=OUT, prefix="access-") as log_dir:
        cons = []
        for label, args, pkg in http_contenders(pkgs):
            if label.startswith("cadeloop["):
                path = os.path.join(log_dir, f"access-{len(cons)}.log")
                cons.append((label, [*args, "--access-log", path], pkg))
            else:
                cons.append((label, [*args, "--access-log", "stdout"], pkg))
        if not CADELOOP_ONLY or ONLY:
            cand = pkgs.get("candidate", next(iter(pkgs.values())))
            cons.insert(len(pkgs), ("cadeloop+logging", ["--impl", "cadeloop", "--pylog"], cand))
            cons = only(cons)
        wl = [("log-plaintext-c64", ["-path", "/", "-c", "64", "-expect-body", "Hello, World!"])]
        run_matrix("log", cons, wl, reps, dur, warm, mode="http")


def tls_contenders(pkgs):
    cand = pkgs.get("candidate", next(iter(pkgs.values())))
    cons = [(f"cadeloop[{n}]", ["--impl", "cadeloop"], p) for n, p in pkgs.items()]
    cons += [("uvicorn+asyncio", ["--impl", "uvicorn", "--loop", "asyncio"], cand),
             (f"uvicorn+{ALT_LOOP}", ["--impl", "uvicorn", "--loop", ALT_LOOP], cand)]
    return only(cons + linux_extras(cand))


def suite_tls(pkgs, reps, dur, warm, cert):
    wl = [("tls-plaintext-c64", ["-path", "/", "-c", "64", "-tls", "-expect-len", "13"]),
          ("tls-churn-c16", ["-path", "/", "-c", "16", "-tls", "-churn", "-expect-len", "13"])]
    run_matrix("tls", tls_contenders(pkgs), wl, reps, dur, warm, mode="http", tls=cert)


def suite_tls_rsa(pkgs, reps, dur, warm, cert):
    """The handshake-per-request workload again, under a second
    certificate (--cert-rsa). What a full handshake costs the server is
    mostly its signature, and an RSA 2048 signature costs many times an
    ECDSA P-256 one: with an RSA key the handshake is nearly all of a
    request's CPU on every server, with an ECDSA key what each server
    does around the handshake shows. Keep-alive traffic does not depend
    on the key, so only this workload is repeated."""
    wl = [("tls-churn-rsa-c16", ["-path", "/", "-c", "16", "-tls", "-churn", "-expect-len", "13"])]
    run_matrix("tls", tls_contenders(pkgs), wl, reps, dur, warm, mode="http", tls=cert)


def suite_ws(pkgs, reps, dur, warm):
    cand = pkgs.get("candidate", next(iter(pkgs.values())))
    cons = [(f"cadeloop[{n}]", ["--impl", "cadeloop"], p) for n, p in pkgs.items()]
    cons += [("uvicorn+asyncio", ["--impl", "uvicorn", "--loop", "asyncio"], cand),
             (f"uvicorn+{ALT_LOOP}", ["--impl", "uvicorn", "--loop", ALT_LOOP], cand),
             ("hypercorn+asyncio", ["--impl", "hypercorn", "--loop", "asyncio"], cand)]
    cons += linux_extras(cand)
    wl = [("ws-64b-c1", ["-path", "/ws", "-c", "1", "-size", "64"]),
          ("ws-64b-c64", ["-path", "/ws", "-c", "64", "-size", "64"]),
          ("ws-16k-c16", ["-path", "/ws", "-c", "16", "-size", "16384"]),
          ("ws-256k-c8", ["-path", "/ws", "-c", "8", "-size", "262144"]),
          ("ws-stream-1k-w32-c16", ["-path", "/ws", "-c", "16", "-size", "1024", "-window", "32"])]
    run_matrix("ws", only(cons), wl, reps, dur, warm, mode="ws")


def echo_contenders(pkgs):
    cons = [(f"cadeloop[{n}]", ["--loop", "cadeloop"], p) for n, p in pkgs.items()]
    anyp = next(iter(pkgs.values()))
    loops = ("asyncio", "winloop", "rsloop") if WINDOWS else ("asyncio", "uvloop", "rloop", "rsloop")
    return cons + [(f"{l}", ["--loop", l], anyp) for l in loops]


def suite_echo(pkgs, reps, dur, warm):
    wl = [("echo-1k-c1", ["-c", "1", "-size", "1024"]),
          ("echo-1k-c64", ["-c", "64", "-size", "1024"]),
          ("echo-1k-w16-c64", ["-c", "64", "-size", "1024", "-window", "16"]),
          ("echo-64k-c8", ["-c", "8", "-size", "65536"])]
    run_matrix("echo", only(echo_contenders(pkgs)), wl, reps, dur, warm, mode="echo", kind="echo", probe="echo")


def suite_tlsecho(pkgs, reps, dur, warm, cert):
    """TLS at the loop level: the same echo protocol behind
    `create_server(ssl=...)` on every loop -- what a database driver's or
    an HTTP client's TLS connections ride on. cadeloop twice: the standard
    library's sslproto on its transports (`native_tls=False`), and its
    native port of it (`native_tls=True`)."""
    # rloop is left out: its create_server() does not take ssl=.
    cons = [c for c in echo_contenders(pkgs) if c[0] != "rloop"]
    cand = pkgs.get("candidate", next(iter(pkgs.values())))
    cons.insert(len(pkgs), ("cadeloop+native-tls", ["--loop", "cadeloop", "--native-tls"], cand))
    wl = [("tlsecho-1k-c64", ["-c", "64", "-size", "1024", "-tls"]),
          ("tlsecho-16k-c16", ["-c", "16", "-size", "16384", "-tls"])]
    run_matrix("tlsecho", only(cons), wl, reps, dur, warm, mode="echo", kind="echo", probe="tlsecho", tls=cert)


def suite_idle(pkgs, counts):
    """Memory per idle keep-alive connection, and recovery after load."""
    cons = http_contenders(pkgs)
    for label, args, pkg in cons:
        print(f"[idle {label}]", flush=True)

        def body(s, mem0, label=label):
            for n in counts:
                before = s.sampler.sample()
                p = subprocess.Popen([LOADGEN, "-mode", "hold", "-port", str(s.port), "-c", str(n), "-d", "6",
                                      "-hold-request", "-timeout", "20", *LOADGEN_ARGS],
                                     stdout=subprocess.PIPE, text=True)
                try:
                    line = p.stdout.readline().strip()  # HOLDING n
                    time.sleep(2)
                    held = s.sampler.sample()
                    out = p.communicate(timeout=60)[0]
                finally:
                    # A timeout or a failed sample left the load generator
                    # running, holding its n connections into the next run.
                    if p.poll() is None:
                        p.kill()
                        p.wait()
                res = json.loads(out.split("RESULT ", 1)[1]) if "RESULT " in out else None
                time.sleep(2)
                after = s.sampler.sample()
                up = int(line.split()[1]) if line.startswith("HOLDING") else 0
                rec = {"suite": "idle", "workload": f"idle-{n}", "server": label, "requested": n, "held": up,
                       "alive_at_end": (res or {}).get("ok"), "errors": (res or {}).get("errors"),
                       "mem_idle": mem0, "before": before, "held_sample": held, "after_close": after,
                       "per_conn_private": (held["private"] - before["private"]) / max(up, 1),
                       "per_conn_ws": (held["ws"] - before["ws"]) / max(up, 1),
                       "per_conn_handles": (held["handles"] - before["handles"]) / max(up, 1)}
                with open(os.path.join(OUT, "runs.jsonl"), "a") as f:
                    f.write(json.dumps(rec) + "\n")
                print(f"  idle-{n:<6} {label:<22} held {up:>6} private +{rec['per_conn_private']/1024:7.1f} KiB/conn "
                      f"ws +{rec['per_conn_ws']/1024:7.1f} KiB/conn handles +{rec['per_conn_handles']:.2f}/conn "
                      f"| after close private {(after['private']-before['private'])/2**20:+.1f} MiB", flush=True)
        with_server(label, args, pkg, "http", "http", None, body)


def suite_overload(pkgs, contenders, conns=256):
    """Open-loop load at 50% -> 150% -> 50% of each server's own measured
    capacity: does goodput hold through overload, and how fast does
    latency come back once it ends?"""
    cons = [c for c in http_contenders(pkgs) if c[0] in contenders]
    for label, args, pkg in cons:
        def body(s, mem0, label=label):
            probe = run_load(s, ["-mode", "http", "-path", "/", "-c", "64", "-expect-len", "13"], 3, 1,
                             {"suite": "overload-probe", "workload": "capacity", "rep": 0, "mem_idle": mem0})
            cap = (probe.get("result") or {}).get("rate", 0)
            if cap <= 0:
                return
            lo, hi = int(cap * 0.5), int(cap * 1.5)
            phases = f"{lo}:5s,{hi}:10s,{lo}:15s"
            run_load(s, ["-mode", "http", "-path", "/", "-c", str(conns), "-phases", phases, "-timeout", "30",
                         "-expect-len", "13"], 0, 0,
                     {"suite": "overload", "workload": "overload 50%:5s,150%:10s,50%:15s of capacity",
                      "phases": phases, "capacity": cap, "rep": 0, "mem_idle": mem0})
        with_server(label, args, pkg, "http", "http", None, body)


def contender_versions() -> dict:
    """Installed versions of every third-party server and loop measured."""
    from importlib import metadata

    out = {}
    for dist in ("uvicorn", "h11", "httptools", "wsproto", "websockets", "hypercorn", "granian",
                 "uvloop", "winloop", "rloop", "rsloop"):
        try:
            out[dist] = metadata.version(dist)
        except metadata.PackageNotFoundError:
            pass
    return out


def main():
    global LOADGEN, OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("--suite", default="http")
    ap.add_argument("--pkg", action="append", required=True, help="name=path to a dir holding cadeloop/")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--duration", type=float, default=5)
    ap.add_argument("--warmup", type=float, default=1.5)
    ap.add_argument("--loadgen", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--workloads", default="")
    ap.add_argument("--cert", nargs=2)
    ap.add_argument("--cert-rsa", nargs=2, help="certificate and key for the tlsrsa suite")
    ap.add_argument("--idle-counts", default="1000,5000")
    ap.add_argument("--overload-contenders", default="")
    ap.add_argument("--cadeloop-only", action="store_true", help="skip third-party contenders")
    ap.add_argument("--only", default="", help="comma-separated contender labels to run")
    ap.add_argument("--loadgen-procs", type=int, default=0,
                    help="cap the load generator's OS threads (GOMAXPROCS); 0 leaves Go's default. "
                         "On a small machine this keeps it from taking the server's cores.")
    ap.add_argument("--rep-offset", type=int, default=0,
                    help="number the reps from here: continues a session run in several pieces "
                         "(same --out), rotation included")
    a = ap.parse_args()
    global CADELOOP_ONLY, LOADGEN_PROCS, REP_OFFSET
    LOADGEN = a.loadgen
    REP_OFFSET = a.rep_offset
    if a.loadgen_procs:
        LOADGEN_PROCS = a.loadgen_procs
        LOADGEN_ARGS.extend(["-procs", str(a.loadgen_procs)])
    OUT = os.path.abspath(a.out)  # access-log paths go to the server subprocess too
    CADELOOP_ONLY = a.cadeloop_only
    ONLY.update(x for x in a.only.split(",") if x)
    os.makedirs(OUT, exist_ok=True)
    pkgs = dict(p.split("=", 1) for p in a.pkg)
    meta = {"started": time.strftime("%Y-%m-%dT%H:%M:%S"), "argv": sys.argv, "python": sys.version,
            "executable": sys.executable, "platform": platform.platform(), "machine": platform.machine(),
            "cpu_count": os.cpu_count(), "pkgs": {}}
    for n, p in pkgs.items():
        ident = os.path.join(os.path.dirname(p.rstrip("\\/")), n, "IDENTITY.txt")
        ident = os.path.join(p, "IDENTITY.txt")
        meta["pkgs"][n] = {"path": p, "identity": open(ident).read() if os.path.exists(ident) else None}
    meta["versions"] = contender_versions()
    # One meta.json per session: a later piece of it (the same --out and
    # the same builds, whatever suites and rep numbers it runs) adds its
    # command line and leaves the rest as the first piece wrote it.
    meta_path = os.path.join(OUT, "meta.json")
    if os.path.exists(meta_path):
        with open(meta_path) as f:
            first = json.load(f)
        if first.get("pkgs") == meta["pkgs"]:
            first.setdefault("argv_continued", []).append(sys.argv)
            meta = first
    with open(meta_path, "w") as f:
        json.dump(meta, f, indent=1)
    wl = [w for w in a.workloads.split(",") if w]
    for suite in a.suite.split(","):
        if suite == "http":
            suite_http(pkgs, a.reps, a.duration, a.warmup, wl)
        elif suite == "echo":
            suite_echo(pkgs, a.reps, a.duration, a.warmup)
        elif suite == "ws":
            suite_ws(pkgs, a.reps, a.duration, a.warmup)
        elif suite == "tls":
            suite_tls(pkgs, a.reps, a.duration, a.warmup, a.cert)
        elif suite == "tlsrsa":
            suite_tls_rsa(pkgs, a.reps, a.duration, a.warmup, a.cert_rsa)
        elif suite == "app":
            suite_app(pkgs, a.reps, a.duration, a.warmup, wl)
        elif suite == "log":
            suite_log(pkgs, a.reps, a.duration, a.warmup)
        elif suite == "tlsecho":
            suite_tlsecho(pkgs, a.reps, a.duration, a.warmup, a.cert)
        elif suite == "idle":
            suite_idle(pkgs, [int(x) for x in a.idle_counts.split(",")])
        elif suite == "overload":
            suite_overload(pkgs, a.overload_contenders.split(","))
        else:
            raise SystemExit(f"unknown suite {suite!r}")


if __name__ == "__main__":
    main()
