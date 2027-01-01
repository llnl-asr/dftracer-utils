#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# A client waits only 10 s for the server, whose first check of the remote cache can take longer.
set -uo pipefail

for _ in 1 2 3; do
  if sccache --start-server || sccache --show-stats >/dev/null; then
    exit 0
  fi
  sleep 15
done
echo "sccache did not start; the build starts it again"
