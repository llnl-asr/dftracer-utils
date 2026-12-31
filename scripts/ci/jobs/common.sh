# shellcheck shell=bash
# SPDX-License-Identifier: MIT
# What the job scripts share. Source it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

build_packages=(build-essential cmake ninja-build zlib1g-dev libsqlite3-dev pkg-config)

apt_install() {
  lscpu | grep 'Model name' || true
  sudo apt-get update
  sudo apt-get install -y "$@"
  # Ubuntu 22.04 ships GCC 11.
  if gcc_is_too_old; then sudo apt-get install -y gcc-12 g++-12; fi
}

brew_install() {
  local formula
  for formula in "$@"; do
    brew list --versions "$formula" >/dev/null || brew install "$formula"
  done
}

# install_build_tools [more apt packages...]
install_build_tools() {
  if [[ "$(uname)" == Darwin ]]; then
    brew_install cmake zlib sqlite pkg-config ninja
  else
    apt_install "${build_packages[@]}" "$@"
  fi
}

on_windows() { [[ "${OS:-}" == Windows_NT ]]; }

# The folder of the programs in a virtual environment.
venv_programs() { if on_windows; then echo "$1/Scripts"; else echo "$1/bin"; fi; }

# The folder of the packages in a virtual environment.
venv_packages() { if on_windows; then echo "$1/Lib/site-packages"; else echo "$1"/lib/python*/site-packages; fi; }

gcc_is_too_old() {
  [[ "$(uname)" == Linux ]] && command -v gcc >/dev/null && [[ "$(gcc -dumpversion | cut -d. -f1)" -lt 12 ]]
}

use_gcc() {
  if gcc_is_too_old; then export CC=gcc-12 CXX=g++-12; fi
}

# build_targets <build dir> <regex of target names>
build_targets() {
  local all names name targets=()
  all=$(ninja -C "$1" -t targets all)
  names=$(sed -nE "s#^($2): .*#\1#p" <<<"$all" | sort -u)
  if [[ -z "$names" ]]; then
    echo "::error::no target matches $2"
    return 1
  fi
  # The Bash of macOS has no mapfile.
  while IFS= read -r name; do targets+=("$name"); done <<<"$names"
  ninja -C "$1" "${targets[@]}"
}

# one_of <value> <allowed values...>
one_of() {
  local value="$1" name
  shift
  for name in "$@"; do
    if [[ "$value" == "$name" ]]; then return; fi
  done
  echo "$0: '$value' is none of: $*" >&2
  exit 2
}

# run_step <step> <allowed steps...>
run_step() {
  one_of "$@"
  "$1"
}
