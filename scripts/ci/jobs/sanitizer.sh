#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# sanitizer.sh <install|build|run> <asan-ubsan|tsan|ubsan> [<all|risky> <shard> <shards>]
# `ubsan` runs the dataframe and coroutine tests and has no shards.
# `risky` takes the memory, coroutine, storage, sort and spill tests.
source "$(dirname "$0")/common.sh"

preset="${2:-}"
set_name="${3:-risky}"
one_of "$preset" asan-ubsan tsan ubsan
one_of "$set_name" all risky
shard="${4:-1}"
shards="${5:-1}"
risky='(memory|coro|runtime|store|fileio)/([a-z_]+/)*test_[a-z0-9_]+|(common|dataframe)/test_[a-z0-9_]*(spill|memory|cap_gaps|query_run)[a-z0-9_]*|dataframe/test_order|trace/[a-z]+/test_[a-z0-9_]*memory[a-z0-9_]*'

install() {
  apt_install "${build_packages[@]}"
}

build() {
  local flags=(-DDFTRACER_UTILS_WARNINGS_AS_ERRORS=ON)
  if [[ "$preset" != tsan ]]; then
    flags+=(-DCMAKE_C_FLAGS=-fno-sanitize-recover=all -DCMAKE_CXX_FLAGS=-fno-sanitize-recover=all)
  fi
  if [[ "$preset" == ubsan ]]; then
    cmake --preset ubsan "${flags[@]}"
    build_targets build/build-ubsan 'tests/(dataframe|coro)/test_[a-z0-9_]+'
  elif [[ "$set_name" == all ]]; then
    cmake --preset "$preset" "${flags[@]}" -DDFTRACER_UTILS_PACKAGE_TESTS=OFF
    cmake --build --preset "$preset"
  else
    cmake --preset "$preset" "${flags[@]}"
    build_targets "build/build-$preset" "tests/($risky)"
  fi
}

# The peak-memory bounds hold for an optimized build, not this one.
run() {
  if [[ "$preset" == ubsan ]]; then
    UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 DFTRACER_UTILS_MEMORY_EXIT_CHECK=1 \
      ctest --test-dir build/build-ubsan -R '^(dataframe|coro)/' \
      -E test_op_peak_memory --no-tests=error -j 4 --output-on-failure --timeout 900
    return
  fi
  local tests=(-R "^($risky|memory_asan_|dataframe/sort_)" -E test_op_peak_memory)
  if [[ "$set_name" == all ]]; then tests=(-E 'test_op_peak_memory|test_group_kept'); fi
  ctest --preset "$preset" "${tests[@]}" --no-tests=error -I "$shard,,$shards" --timeout 3600
}

run_step "${1:-}" install build run
