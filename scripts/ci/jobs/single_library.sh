#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# single_library.sh <install|run>
source "$(dirname "$0")/common.sh"
use_gcc

install() {
  apt_install "${build_packages[@]}"
}

run() {
  ulimit -c unlimited || true
  # Each file compiles as in the other builds, so run the tests that the link can break.
  make test-single CTEST_ARGS='-E "^(naming$$|dataframe/)"' PYTEST_ARGS='-k "plugin or jit or udf or udaf or op_run or exit or parity or host_ops"'
  ctest --preset tests-single -R '^dataframe/test_(op_parity|op_registry|node_registry)$' --no-tests=error
}

run_step "${1:-}" install run
