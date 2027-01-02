#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A long Series kernel runs without the GIL, so two Python threads run two
kernels at once."""

import os
import threading
import time

import numpy as np
import pytest

import dftracer.utils as dft

# 512 KiB stays in cache, so two threads do not share memory bandwidth. More
# rows would go to the pool, which both threads share.
ROWS = 65_536
# Two calls one after the other give 2.
LIMIT = 1.8


def _run(fn, threads, reps):
    workers = [threading.Thread(target=lambda: [fn() for _ in range(reps)]) for _ in range(threads)]
    start = time.perf_counter()
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    return time.perf_counter() - start


def _min_times(fn, reps, rounds=30):
    min_one = min_two = None
    for done in range(1, rounds + 1):
        one = _run(fn, 1, reps)
        two = _run(fn, 2, reps)
        min_one = one if min_one is None else min(min_one, one)
        min_two = two if min_two is None else min(min_two, two)
        # One slow first run of a single thread must not decide.
        if done >= 5 and min_two <= LIMIT * min_one:
            break
    return min_one, min_two, done


@pytest.mark.serial
@pytest.mark.skipif((os.cpu_count() or 1) < 2, reason="needs two cores")
@pytest.mark.skipif(
    bool(os.environ.get("DFTRACER_UTILS_VALGRIND")),
    reason="valgrind runs one thread at a time, so two threads cannot beat one",
)
@pytest.mark.skipif(
    bool(os.environ.get("DFTRACER_UTILS_COVERAGE")),
    reason="coverage counters are shared memory written on every loop step, so two threads contend",
)
def test_two_threads_run_sum_in_parallel():
    # A sum of floats takes long beside the two switches of the GIL per call; a
    # sum of integers does not.
    values = np.arange(ROWS, dtype=np.float64)
    s = dft.Series(values)
    expected = values.sum()
    assert s.sum() == expected
    t0 = time.perf_counter()
    s.sum()
    reps = max(10, int(0.3 / max(time.perf_counter() - t0, 1e-6)))
    min_one, min_two, rounds = _min_times(s.sum, reps)
    assert min_two <= LIMIT * min_one, (
        f"min one thread {min_one:.3f}s, min two threads {min_two:.3f}s, "
        f"ratio {min_two / min_one:.2f} over {rounds} rounds"
    )
