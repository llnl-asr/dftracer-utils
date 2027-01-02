#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# test.sh <install|build|run> <cpp|python> [coverage] [clang-mpi] [mixed]
# `clang-mpi` changes only the C++ tests, `mixed` only the Python tests.
source "$(dirname "$0")/common.sh"

suite="${2:-}"
one_of "$suite" cpp python
coverage='' clang_mpi='' mixed=''
for option in "${@:3}"; do
  case "$option" in
    coverage) coverage=1 ;;
    clang-mpi) if [[ "$suite" == cpp ]]; then clang_mpi=1; fi ;;
    mixed) mixed=1 ;;
    *) one_of "$option" coverage clang-mpi mixed ;;
  esac
done

if [[ -n "$clang_mpi" ]]; then
  # Open MPI refuses more ranks than cores without the last one.
  export CC=clang-18 CXX=clang++-18 OMPI_MCA_rmaps_base_oversubscribe=1
else
  use_gcc
fi

install() {
  local packages=(lcov)
  if [[ -n "$clang_mpi" ]]; then packages+=(clang-18 libopenmpi-dev openmpi-bin); fi
  install_build_tools "${packages[@]}"
}

build() {
  if [[ -n "$coverage" ]]; then
    scripts/coverage.sh --build-only
  elif [[ "$suite" == cpp ]]; then
    local flags=(-DDFTRACER_UTILS_WARNINGS_AS_ERRORS="$([[ "$(uname)" == Linux ]] && echo ON || echo OFF)")
    if [[ -n "$clang_mpi" ]]; then flags+=(-DDFTRACER_UTILS_ENABLE_MPI=ON); fi
    cmake --preset tests "${flags[@]}"
    cmake --build --preset tests
  else
    # Without the plugins the Python tests that load one skip.
    cmake --preset tests
    build_targets build/build-tests '(tests|examples)/plugins/[^/:]+\.so'
  fi
}

run() {
  local cores=/tmp/cores
  if [[ "$(uname)" == Darwin ]]; then cores=/cores; fi
  ulimit -c unlimited || true
  scripts/ci/core_watch.sh "$cores" /tmp/backtraces &
  watch_pid=$!
  trap 'kill "$watch_pid" 2>/dev/null || true' EXIT

  if [[ -n "$coverage" ]]; then
    COVERAGE_SUITE="$suite" scripts/coverage.sh --test-only
  elif [[ "$suite" == cpp ]]; then
    # The job `naming` checks all headers on Linux.
    if [[ "$(uname)" == Darwin ]]; then scripts/check_naming.sh . build/build-tests --mac; fi
    ctest --preset tests -j "$(getconf _NPROCESSORS_ONLN)" --no-tests=error \
      -E "^naming\$${CI_SKIP_TESTS:+|$CI_SKIP_TESTS}"
  else
    make test-py RUN_TY=1 PYTEST_ARGS="${mixed:+--mixed}"
  fi
}

run_step "${1:-}" install build run
