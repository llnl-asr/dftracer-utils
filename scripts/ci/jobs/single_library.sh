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
  make test-single CTEST_ARGS='-E "^naming$$"'
}

run_step "${1:-}" install run
