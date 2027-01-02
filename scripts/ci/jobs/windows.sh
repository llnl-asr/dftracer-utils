#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# windows.sh <build|run> <cpp|python> <clang-cl|cl>
# Runs in Git Bash with the environment of visual_studio.ps1.
source "$(dirname "$0")/common.sh"

suite="${2:-}"
compiler="${3:-}"
one_of "$suite" cpp python
one_of "$compiler" clang-cl cl

build() {
  if [[ "$suite" == cpp ]]; then
    local flags=(-DDFTRACER_UTILS_BUILD_PYTHON=OFF -DDFTRACER_UTILS_WARNINGS_AS_ERRORS=ON)
    # As on a machine with no clang-cl, where cl builds Vectorscan too.
    if [[ "$compiler" == cl ]]; then flags+=(-DDFTRACER_UTILS_CLANG_CL=); fi
    cmake --preset tests-windows "${flags[@]}"
    cmake --build --preset tests-windows
  else
    # Without the plugins the Python tests that load one skip.
    cmake --preset tests-windows
    build_targets build/build-tests-windows '(tests|examples)/plugins/[^/:]+\.dll'
    python -m pip install -v ".[dev]"
  fi
}

run() {
  if [[ "$suite" == cpp ]]; then
    ctest --preset tests-windows -j "$NUMBER_OF_PROCESSORS"
  else
    python scripts/run_python_tests.py tests/python -q
  fi
}

run_step "${1:-}" build run
