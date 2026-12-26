#! /bin/sh
# SPDX-License-Identifier: MIT
# Run the one clang-format release that everyone uses, CI too. Even two 19.1
# releases break a lambda argument differently, so a file formatted by one fails
# the check of the other. Without that release here, uvx runs it from PyPI.

MAJOR=19
PINNED=19.1.7

for exe in "${CLANG_FORMAT:-}" clang-format-$MAJOR clang-format; do
    [ -n "$exe" ] || continue
    command -v "$exe" >/dev/null 2>&1 || continue
    case "$("$exe" --version)" in
    *"clang-format version $PINNED"*) exec "$exe" "$@" ;;
    esac
done

if command -v uvx >/dev/null 2>&1; then
    exec uvx -q --from "clang-format==$PINNED" clang-format "$@"
fi

echo "clang-format $PINNED not found: install it, set CLANG_FORMAT, or install uv" >&2
exit 1
