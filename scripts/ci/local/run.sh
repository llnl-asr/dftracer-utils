#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Run the CI jobs of a commit on your own machine. See run.sh --help.
exec python3 -B "$(dirname "$0")/run.py" "$@"
