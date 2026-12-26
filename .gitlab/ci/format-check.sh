#!/bin/bash
# SPDX-License-Identifier: MIT
# format-check.yaml -> clang-format 19 + ruff.
set -eo pipefail
cd "$CI_PROJECT_DIR"
pip install --quiet --upgrade pip
pip install --quiet uv
./scripts/formatting/check-formatting.sh
RUFF=$(sed -n 's/^RUFF := //p' Makefile)
$RUFF check python/ tests/python/
$RUFF format --check benchmarks docs examples python scripts tests setup.py
