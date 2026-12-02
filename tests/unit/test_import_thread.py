"""cadeloop first imported on a thread that has since exited.

The extension's allocator binds its process-wide state to whichever thread
makes the first allocation, which is the thread that imports cadeloop.
mimalloc v3 (the mimalloc crate's default) leaves that state pointing into
the thread once it exits: the next thread to allocate -- creating a loop,
or scheduling a callback from a fresh thread -- crashed in mi_thread_init.
A library that imports cadeloop lazily on a worker thread hits this as
soon as a second thread uses it. The extension pins mimalloc v2 (ADR-53).

Each case runs in a fresh interpreter: which thread imports first is
decided once per process.
"""

import os
import subprocess
import sys
import textwrap

import cadeloop

_PACKAGE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(cadeloop.__file__)))

_FIRST_IMPORT_ON_A_THREAD_THAT_EXITS = """
import asyncio
import threading

def first_import():
    import cadeloop  # the first import in this process

t = threading.Thread(target=first_import)
t.start()
t.join()  # that thread is gone

import cadeloop
"""


def _run(body):
    code = _FIRST_IMPORT_ON_A_THREAD_THAT_EXITS + textwrap.dedent(body) + "\nprint('ok')\n"
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (_PACKAGE_ROOT, env.get("PYTHONPATH")) if p)
    proc = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0 and proc.stdout.strip().endswith("ok"), (
        f"exit {proc.returncode} (negative: killed by signal)\nstdout: {proc.stdout}\nstderr: {proc.stderr}"
    )


def test_a_new_loop_on_another_thread():
    _run(
        """
        def make_loop():
            loop = cadeloop.new_event_loop()
            loop.run_until_complete(asyncio.sleep(0))
            loop.close()

        for _ in range(3):
            w = threading.Thread(target=make_loop)
            w.start()
            w.join()
        """
    )


def test_a_new_loop_on_the_main_thread():
    _run(
        """
        loop = cadeloop.new_event_loop()
        loop.run_until_complete(asyncio.sleep(0))
        loop.close()
        """
    )


def test_call_soon_threadsafe_from_fresh_threads_while_the_loop_finishes():
    _run(
        """
        loop = cadeloop.new_event_loop()
        stop = threading.Event()

        def poster():
            while not stop.is_set():
                try:
                    loop.call_soon_threadsafe(lambda: None)
                except RuntimeError:
                    return  # closed

        async def main():
            await asyncio.sleep(0.05)

        for _ in range(3):
            threads = [threading.Thread(target=poster) for _ in range(2)]
            for t in threads:
                t.start()
            loop.run_until_complete(main())
            stop.set()
            for t in threads:
                t.join()
            stop.clear()
        loop.close()
        """
    )
