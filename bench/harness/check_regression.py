#!/usr/bin/env python3
"""Benchmark regression gate (R-113): fail when any benchmark's median
regresses more than --threshold vs the stored baseline JSON.

Every cell of this run must have produced a valid result -- a finite,
positive median -- whether or not there is a baseline to compare it
with. A run whose benchmarks all crashed used to pass: with no baseline
the check returned before it had looked at the results at all.

If the baseline file does not exist yet, the comparison is skipped with
a notice (the harness output is uploaded as an artifact to seed it),
unless --require-baseline says a baseline is expected by now.
"""

import argparse
import json
import math
import pathlib
import sys

_KEY = "median_ops_per_sec"


def _rate(entry):
    """The entry's median if it is a usable rate, else None."""
    if not isinstance(entry, dict):
        return None
    value = entry.get(_KEY)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return float(value)


def _invalid_cells(results):
    """`bench/loop` names of the cells in a harness `results` mapping that
    hold no usable rate: a null (the benchmark crashed or timed out), a
    missing median, NaN, infinity, zero or a negative."""
    bad = []
    for bench, per_loop in results.items():
        if not isinstance(per_loop, dict):
            bad.append(f"{bench}: not a mapping of loops to results")
            continue
        if not per_loop:
            bad.append(f"{bench}: no loops produced a result")
        for loop, entry in per_loop.items():
            if _rate(entry) is None:
                what = "failed to produce a result" if entry is None else f"invalid {_KEY}"
                bad.append(f"{bench}/{loop}: {what}")
    return bad


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("current")
    parser.add_argument("baseline")
    parser.add_argument("--threshold", type=float, default=0.05)
    parser.add_argument(
        "--require-baseline",
        action="store_true",
        help="fail when the baseline file does not exist (once one has been seeded)",
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.threshold) or args.threshold < 0:
        parser.error("--threshold must be finite and nonnegative")

    current = json.loads(pathlib.Path(args.current).read_text())["results"]
    if not isinstance(current, dict):
        parser.error("current results must be a mapping of benchmarks")
    failures = _invalid_cells(current)
    if not current:
        failures.append("the run produced no results at all")

    baseline_path = pathlib.Path(args.baseline)
    if not baseline_path.exists():
        print(f"NOTICE: no baseline at {args.baseline}; seed it from this run's artifact.")
        if args.require_baseline:
            failures.append(f"no baseline at {args.baseline} (--require-baseline)")
        return _report(failures, [], args.threshold, compared=None)
    baseline = json.loads(baseline_path.read_text())["results"]

    if not isinstance(baseline, dict):
        parser.error("baseline results must be a mapping of benchmarks")
    skipped = []
    compared = 0
    for bench, per_loop in baseline.items():
        if not isinstance(per_loop, dict):
            failures.append(f"{bench}: baseline is not a mapping of loops to results")
            continue
        cur_bench = current.get(bench, {})
        if not isinstance(cur_bench, dict):
            continue  # already reported by _invalid_cells
        for loop, base_entry in per_loop.items():
            if base_entry is None:
                continue
            if loop in cur_bench and _rate(cur_bench[loop]) is None:
                continue  # already a failure: see _invalid_cells
            cur_entry = cur_bench.get(loop)
            if cur_entry is None:
                # A loop the baseline measured but this run did not is NOT a
                # regression — the run simply covered a narrower --loops set
                # (CI gates on `--loops cadeloop` against a baseline recorded
                # with the full contender field). Reported, never fatal:
                # silently dropping it would read as "compared everything".
                skipped.append(f"{bench}/{loop}")
                continue
            base = _rate(base_entry)
            if base is None:
                # A baseline that cannot be divided by is the baseline's
                # fault, and said as such -- not a ZeroDivisionError.
                failures.append(f"{bench}/{loop}: the baseline's {_KEY} is not a positive number")
                continue
            cur = _rate(cur_entry)
            compared += 1
            delta = (cur - base) / base
            marker = "REGRESSION" if delta < -args.threshold else "ok"
            print(f"{bench:24s} {loop:10s} {delta * 100:+7.2f}%  {marker}")
            if delta < -args.threshold:
                failures.append(f"{bench}/{loop}: {delta * 100:.2f}%")
    if compared == 0:
        # A baseline with nothing in common with this run (the wrong
        # --suite, renamed benchmarks) compares nothing; that is not a pass.
        failures.append("no benchmark in this run matches the baseline: nothing was compared")
    return _report(failures, skipped, args.threshold, compared=compared)


def _report(failures, skipped, threshold, compared) -> int:
    if skipped:
        print(f"\nNOTICE: {len(skipped)} baseline entr(ies) not measured in this run (not compared):")
        for s in skipped:
            print(f"  {s}")
    if failures:
        print(f"\nFAIL: {len(failures)} problem(s) (regression threshold {threshold * 100:.0f}%):")
        for f in failures:
            print(f"  {f}")
        return 1
    if compared is None:
        print("\nPASS: every benchmark produced a result (no baseline to compare with)")
    else:
        print(f"\nPASS: {compared} benchmark(s) compared, no regressions beyond threshold")
    return 0


if __name__ == "__main__":
    sys.exit(main())
