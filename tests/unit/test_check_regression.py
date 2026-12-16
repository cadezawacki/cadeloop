"""The benchmark regression gate (bench/harness/check_regression.py).

It is what slow.yml's benchmark job runs, and a gate is only worth what
it refuses: a run whose benchmarks all crashed passed it, a NaN median
passed it, and a zero baseline crashed it with a traceback.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

SCRIPT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "bench",
    "harness",
    "check_regression.py",
)


def _gate(tmp_path, current, baseline=None, *extra):
    cur = tmp_path / "current.json"
    cur.write_text(json.dumps({"results": current}))
    base = tmp_path / "baseline.json"
    if baseline is not None:
        base.write_text(json.dumps({"results": baseline}))
    proc = subprocess.run(
        [sys.executable, SCRIPT, str(cur), str(base), *extra],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert "Traceback" not in proc.stderr, proc.stderr
    return proc.returncode, proc.stdout


def _cell(rate):
    return {"median_ops_per_sec": rate}


def test_a_run_whose_benchmarks_all_crashed_fails_without_a_baseline(tmp_path):
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": None}, "timers": {"cadeloop": None}})
    assert code == 1, out
    assert "failed to produce a result" in out


def test_a_valid_run_passes_without_a_baseline_unless_one_is_required(tmp_path):
    current = {"call_soon": {"cadeloop": _cell(1e6)}}
    assert _gate(tmp_path, current)[0] == 0
    assert _gate(tmp_path, current, None, "--require-baseline")[0] == 1


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), 0, -5, "fast"])
def test_an_unusable_current_median_fails(tmp_path, bad):
    # json.dumps writes NaN/Infinity, which json.loads reads back.
    base = {"call_soon": {"cadeloop": _cell(1e6)}}
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(bad)}}, base)
    assert code == 1, out


def test_a_zero_baseline_is_reported_not_crashed_on(tmp_path):
    base = {"call_soon": {"cadeloop": _cell(0)}}
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(1e6)}}, base)
    assert code == 1
    assert "baseline" in out


def test_regressions_past_the_threshold_fail_and_others_pass(tmp_path):
    base = {"call_soon": {"cadeloop": _cell(100.0)}}
    assert _gate(tmp_path, {"call_soon": {"cadeloop": _cell(97.0)}}, base)[0] == 0
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(90.0)}}, base)
    assert code == 1 and "REGRESSION" in out


def test_a_baseline_with_nothing_in_common_compares_nothing_and_fails(tmp_path):
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(1e6)}}, {"echo": {"cadeloop": _cell(1e6)}})
    assert code == 1
    assert "nothing was compared" in out


def test_loops_the_run_did_not_measure_are_skipped_not_failed(tmp_path):
    base = {"call_soon": {"cadeloop": _cell(100.0), "uvloop": _cell(120.0)}}
    code, out = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(100.0)}}, base)
    assert code == 0, out
    assert "call_soon/uvloop" in out


def test_empty_loop_map_fails_even_without_a_baseline(tmp_path):
    code, out = _gate(tmp_path, {"call_soon": {}, "timers": {"cadeloop": _cell(100)}})
    assert code == 1 and "call_soon" in out


@pytest.mark.parametrize("threshold", ["nan", "inf", "-1"])
def test_invalid_threshold_is_a_usage_error(tmp_path, threshold):
    base = {"call_soon": {"cadeloop": _cell(100)}}
    code, _ = _gate(tmp_path, {"call_soon": {"cadeloop": _cell(1)}}, base, "--threshold", threshold)
    assert code == 2


def test_malformed_loop_map_is_reported_even_with_a_baseline(tmp_path):
    base = {"call_soon": {"cadeloop": _cell(100)}}
    code, out = _gate(tmp_path, {"call_soon": None}, base)
    assert code == 1 and "call_soon" in out
