#!/bin/bash
# SPDX-License-Identifier: MIT
# Add to a plain macOS image what GitHub's has. Runs as root, and brew as its owner.
set -euo pipefail

as_admin() { sudo -u admin -H env PATH="/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin" HOMEBREW_NO_AUTO_UPDATE=1 "$@"; }

cd /Users/admin
as_admin brew install ccache cmake ninja pkgconf sqlite uv zlib
as_admin uv python install 3.12
mkdir -p /opt
prefix="$(dirname "$(dirname "$(as_admin uv python find --managed-python 3.12)")")"
prefix="$(cd "$prefix" && pwd -P)"
# A user may install into the Python of setup-python.
rm -f "$prefix"/lib/python*/EXTERNALLY-MANAGED
ln -sfn "$prefix" /opt/python-3.12
as_admin ln -sfn "/Volumes/My Shared Files" /Users/admin/shared
as_admin mkdir -p /Users/admin/work/dftracer-utils
