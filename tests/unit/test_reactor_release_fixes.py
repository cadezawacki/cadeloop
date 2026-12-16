"""Lifetime of a callback whose readiness watch was refused."""

import gc
import weakref

import cadeloop
import pytest


@pytest.mark.parametrize("method", ["add_reader", "add_writer"])
def test_rejected_watch_releases_callback_without_another_loop_turn(tmp_path, method):
    # Regular files cannot be watched on epoll or on the Windows backends.
    # The failed registration must not keep the callback (and through it
    # the loop) alive until some later network operation or loop.close().
    loop = cadeloop.new_event_loop()
    try:
        with (tmp_path / "regular").open("w+b") as file:
            def callback():
                loop.stop()

            ref = weakref.ref(callback)
            with pytest.raises(PermissionError):
                getattr(loop, method)(file, callback)
            del callback
            gc.collect()
            assert ref() is None
    finally:
        loop.close()
