"""A short run of tests/stress/contract_stress.py with the unit suite.

The stress holds the loop to the transport/protocol contract (callbacks
in order, pause and resume in pairs, nothing delivered after it may not
be) under random traffic, where the differential scenarios hold it to
asyncio one settled step at a time. A few seconds per mode here; the
slow workflow runs it for minutes.
"""

from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "stress"))

import contract_stress  # noqa: E402

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the stress clients use Unix socket options")


@pytest.mark.parametrize("tls", ["off", "stdlib", "native"])
def test_the_protocol_contract_holds_under_random_traffic(tls):
    problems = contract_stress.run("cadeloop", tls, seconds=4.0, clients=6, seed=20261129)
    assert problems == []
