#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# wasm.sh <install|build|run|browser>
# WASM_SPILL_ONLY=1 builds and runs only the tests of the spill code.
source "$(dirname "$0")/common.sh"

emsdk="${RUNNER_TEMP:-/tmp}/emsdk"
spill_tests="[a-z0-9_]*spill[a-z0-9_]*|group_memory|query_run|spool_gather"

install() {
  apt_install ninja-build
  scripts/ci/install_emsdk.sh "$emsdk"
}

# It reads variables that may be unset.
use_emsdk() {
  set +u
  # shellcheck disable=SC1091
  source "$emsdk/emsdk_env.sh"
  set -u
}

build() {
  use_emsdk
  cmake --preset wasm-tests
  if [[ -n "${WASM_SPILL_ONLY:-}" ]]; then
    build_targets build/build-wasm-tests "(common|dataframe|trace_index)_test_($spill_tests)"
  else
    cmake --build --preset wasm-tests
  fi
}

run() {
  if [[ -n "${WASM_SPILL_ONLY:-}" ]]; then
    ctest --preset wasm-tests --no-tests=error -R "^(common|dataframe|trace/index)/test_($spill_tests)"
  else
    ctest --preset wasm-tests --no-tests=error
  fi
}

browser() {
  use_emsdk
  npm --prefix tests/wasm ci
  (cd tests/wasm && npx playwright install --with-deps --only-shell chromium)
  cmake --build --preset wasm-tests --target browser_tests
  ctest --preset wasm-browser-tests --no-tests=error
  js_package
}

# The package in js/, with the engine of this build.
js_package() {
  cmake --build --preset wasm-tests --target dftracer_utils_js
  export DFTRACER_UTILS_JS_ENGINE="$PWD/build/build-wasm-tests/js"
  cd js
  # Node passes when it finds no test.
  ls test/*.test.ts test/browser/*.test.ts
  npm ci
  npm run typecheck
  npm run lint
  npm run format:check
  npm test
  npm run test:browser
}

run_step "${1:-}" install build run browser
