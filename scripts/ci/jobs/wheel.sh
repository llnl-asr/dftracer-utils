#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# wheel.sh <install|split|check_files|check_pair|run> [<python tag, such as 312> [<all|wheel>]]
# cibuildwheel builds the wheel between `install` and `split`.
source "$(dirname "$0")/common.sh"

python="${2:-}"
tests="${3:-all}"
one_of "$tests" all wheel
# The oldest compiler that plugins support.
if [[ "$(uname)" == Linux ]]; then export CC=gcc-12 CXX=g++-12; fi

install() {
  if [[ "$(uname)" == Darwin ]]; then
    brew_install cmake ninja
  elif [[ "$(uname)" == Linux ]] && ! command -v g++-12 >/dev/null; then
    apt_install gcc-12 g++-12
  fi
}

split() {
  local native_version
  native_version="${NATIVE_VERSION:-$(scripts/ci/version.sh native)}"
  uv run --no-project python scripts/ci/packaging.py split wheelhouse/*.whl --native-version "$native_version" --out dist
  mkdir dist/main dist/native
  mv dist/dftracer_utils_native-*.whl dist/native/
  mv dist/*.whl dist/main/
}

check_files() {
  local separator=":"
  if on_windows; then separator=";"; fi
  DFTRACER_UTILS_WHEEL="$(echo dist/main/*.whl)$separator$(echo dist/native/*.whl)" \
    uv run --no-project --with pytest pytest --noconftest tests/python/test_wheel_contents.py -q
}

check_pair() {
  shopt -s nullglob
  scripts/ci/check_wheel_pair.sh "${python:?python tag}" dist/main/*.whl dist/native/*.whl
}

run() {
  local programs packages
  programs=$(venv_programs .pair)
  packages=$(venv_packages .pair)
  export DFTRACER_UTILS_SKIP_PYLINT=1 UV_HTTP_RETRIES=6
  if on_windows; then export PYTHONUTF8=1; fi
  # The tests need the disk that the build tree holds.
  rm -rf build/ci
  uv pip install --python .pair -r pyproject.toml --extra dev
  # The type tests check the source tree, which has no version file without a build.
  cp "$packages/dftracer/utils/_version.py" python/dftracer/utils/
  local args=(tests/python -q)
  if [[ "$tests" == wheel ]]; then args+=(--wheel); fi
  "$programs/python" scripts/run_python_tests.py "${args[@]}"
}

run_step "${1:-}" install split check_files check_pair run
