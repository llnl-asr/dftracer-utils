#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# repeat.sh <install|build|run> <preset> <count> <ctest name>...
# Run each test <count> times while other work holds its processors.
source "$(dirname "$0")/../jobs/common.sh"
use_gcc

preset="${2:?a CMake preset, such as tests or tsan}"
count="${3:?how often}"
tests=("${@:4}")
regex="$(IFS='|' && echo "${tests[*]:?a ctest name}")"

install() {
  apt_install "${build_packages[@]}"
}

build() {
  cmake --preset "$preset"
  build_targets "build/build-$preset" "tests/($regex)"
}

run() {
  local test
  for test in "${tests[@]}"; do
    if ! ctest --preset "$preset" -N -R "^$test\$" | grep "Total Tests: [1-9]" >/dev/null; then
      echo "repeat.sh: no test $test" >&2
      return 2
    fi
  done
  busy=()
  trap 'kill "${busy[@]}" 2>/dev/null || true' EXIT
  for _ in $(seq $((2 * $(nproc)))); do
    while :; do :; done &
    busy+=($!)
  done
  ctest --preset "$preset" -R "^($regex)\$" --repeat "until-fail:$count" --no-tests=error
}

run_step "$1" install build run
