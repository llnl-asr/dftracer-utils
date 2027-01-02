#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(git -C "$SCRIPT_DIR/.." rev-parse --show-toplevel)"
HOOKS_DIR="$(git -C "$REPO_ROOT" rev-parse --git-path hooks)"
# The pinned commands of CI.
RUFF="$(sed -n 's/^RUFF := //p' "$REPO_ROOT/Makefile")"
TY="$(sed -n 's/^TY := //p' "$REPO_ROOT/Makefile")"

usage() {
  cat <<'EOF'
Usage: scripts/git-hooks.sh <command>

Commands:
  install        Install repository git hooks (pre-commit, commit-msg, pre-push)
  uninstall      Remove repository git hooks installed by this script
  run-pre-commit Run the style checks of CI on the staged files
  run-commit-msg Validate commit message file passed as argument
  run-pre-push   Run the style checks of CI on the pushed commits
  help           Show this help message
EOF
}

# The files that the style jobs of CI read.
CPP_DIRS=(benchmarks cmake/tests examples include src tests)
PYTHON_DIRS=(benchmarks docs examples python scripts tests setup.py)
LINT_DIRS=(python/ tests/python/)

require() {
  command -v "$1" >/dev/null 2>&1 && return 0
  echo "$1 not found, needed by the style checks: $2" >&2
  exit 1
}

backup_hook_if_exists() {
  local hook_path="$1"
  if [ -e "$hook_path" ] && ! grep -q "dftracer-utils managed hook" "$hook_path"; then
    cp "$hook_path" "${hook_path}.bak"
  fi
}

write_pre_commit_hook() {
  local hook_path="$HOOKS_DIR/pre-commit"
  backup_hook_if_exists "$hook_path"

  cat >"$hook_path" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# dftracer-utils managed hook
repo_root="$(git rev-parse --show-toplevel)"
"$repo_root/scripts/git-hooks.sh" run-pre-commit
EOF
  chmod +x "$hook_path"
}

write_commit_msg_hook() {
  local hook_path="$HOOKS_DIR/commit-msg"
  backup_hook_if_exists "$hook_path"

  cat >"$hook_path" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# dftracer-utils managed hook
repo_root="$(git rev-parse --show-toplevel)"
"$repo_root/scripts/git-hooks.sh" run-commit-msg "$1"
EOF
  chmod +x "$hook_path"
}

write_pre_push_hook() {
  local hook_path="$HOOKS_DIR/pre-push"
  backup_hook_if_exists "$hook_path"

  cat >"$hook_path" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# dftracer-utils managed hook
repo_root="$(git rev-parse --show-toplevel)"
"$repo_root/scripts/git-hooks.sh" run-pre-push
EOF
  chmod +x "$hook_path"
}

install_hooks() {
  mkdir -p "$HOOKS_DIR"
  write_pre_commit_hook
  write_commit_msg_hook
  write_pre_push_hook
  echo "Installed hooks in $HOOKS_DIR"
}

remove_managed_hook() {
  local hook_path="$1"
  if [ -f "$hook_path" ] && grep -q "dftracer-utils managed hook" "$hook_path"; then
    rm -f "$hook_path"
  fi
}

uninstall_hooks() {
  remove_managed_hook "$HOOKS_DIR/pre-commit"
  remove_managed_hook "$HOOKS_DIR/commit-msg"
  remove_managed_hook "$HOOKS_DIR/pre-push"
  echo "Removed managed hooks from $HOOKS_DIR"
}

# Check what the commit would hold, not the files of the folder: the two differ
# when only a part of a change is staged.
run_pre_commit() {
  local tree
  tree="$(git -C "$REPO_ROOT" write-tree)"
  check_style HEAD "$tree" "[pre-commit] checking style of the staged files"
}

check_web() {
  require npm "install Node"
  ln -s "$REPO_ROOT/web/node_modules" "$1/node_modules" || return 1
  if ! npm --prefix "$1" ls >/dev/null 2>&1; then
    echo "web/node_modules is missing or old: run 'npm ci' in web/" >&2
    return 1
  fi
  npm --prefix "$1" run --silent format:check || return 1
  npm --prefix "$1" run --silent lint || return 1
  npm --prefix "$1" run --silent typecheck || return 1
}

run_commit_msg() {
  local msg_file="${1:-}"
  if [ -z "$msg_file" ] || [ ! -f "$msg_file" ]; then
    echo "[commit-msg] missing commit message file"
    exit 1
  fi

  local first_line
  first_line="$(grep -vE '^[[:space:]]*(#|$)' "$msg_file" | head -n 1 | tr -d '\r')"
  if [ -z "$first_line" ]; then
    echo "[commit-msg] commit message cannot be empty"
    exit 1
  fi
  if printf '%s' "$first_line" | grep -Eiq '^wip\b'; then
    echo "[commit-msg] WIP commit messages are not allowed"
    exit 1
  fi
}

# Check the files of the pushed commits, not those of the folder the push runs
# in: a branch can be pushed while another one is checked out.
run_pre_push() {
  local local_sha remote_sha rc=0
  if [ -t 0 ]; then
    check_commit_style HEAD
    return
  fi
  # Lines of git: <local ref> <local hash> <remote ref> <remote hash>.
  while read -r _ local_sha _ remote_sha; do
    # A deleted branch has the hash 0.
    [ -n "${local_sha//0/}" ] || continue
    check_commit_style "$local_sha" "$remote_sha" || rc=1
  done
  return "$rc"
}

check_commit_style() {
  local base
  base="$(git merge-base "$1" origin/develop 2>/dev/null ||
    git merge-base "$1" origin/HEAD 2>/dev/null ||
    git rev-parse -q --verify "${2:-0}^{commit}" ||
    git hash-object -t tree /dev/null)"
  check_style "$base" "$1" \
    "[pre-push] checking style of $(git log -1 --format='%h %s' "$1")" || return 1
  ! git merge-base "$base" "$1" >/dev/null 2>&1 ||
    "$REPO_ROOT/scripts/check_copies.py" "$base" "$1"
}

# Run the style checks of CI on what changed from $1 to $2, a commit or a tree.
# `set -e` is off in a function whose status the caller tests, so each step that
# can fail says so.
check_style() (
  cd "$REPO_ROOT" || exit 1
  base="$1"
  commit="$2"
  cpp="$(files_to_format .clang-format scripts/formatting -- "${CPP_DIRS[@]}")" || exit 1
  cpp="$(grep -E '\.(c|cpp|h|hpp)$' <<<"$cpp" | grep -v '^include/dftracer/utils/dstd/vendor/' || true)"
  py="$(files_to_format Makefile pyproject.toml -- "${PYTHON_DIRS[@]}")" || exit 1
  py="$(grep -E '\.pyi?$' <<<"$py" || true)"
  # A deleted file can break a file that imports it.
  lint="$(git diff --name-only "$base" "$commit" -- "${LINT_DIRS[@]}" Makefile pyproject.toml)" || exit 1
  web="$(git diff --name-only "$base" "$commit" -- web)" || exit 1
  [ -n "$cpp$py$lint$web" ] || exit 0

  echo "$3"
  files="$(mktemp -d)" || exit 1
  trap 'rm -rf "$files"' EXIT
  # The scripts of this folder check the files of the commit.
  export GIT_INDEX_FILE="$files/index"
  git read-tree "$commit" || exit 1
  {
    printf '%s\n' .clang-format pyproject.toml "$cpp" "$py"
    [ -z "$lint" ] || git ls-files "${LINT_DIRS[@]}"
    [ -z "$web" ] || git ls-files web
  } | sed '/^$/d' | sort -u | git checkout-index --stdin --prefix="$files/" || exit 1
  cd "$files" || exit 1
  if [ -n "$cpp" ]; then
    tr '\n' '\0' <<<"$cpp" |
      xargs -0 -n 40 -P 8 "$REPO_ROOT/scripts/formatting/clang-format.sh" --dry-run -Werror ||
      fail_format "scripts/formatting/clang-format.sh -i <files>"
  fi
  [ -z "$py$lint" ] || require uvx "install uv"
  if [ -n "$py" ]; then
    tr '\n' '\0' <<<"$py" | xargs -0 $RUFF format --check ||
      fail_format "$RUFF format <files>"
  fi
  if [ -n "$lint" ]; then
    $RUFF check "${LINT_DIRS[@]}" || exit 1
    # The build writes this file.
    echo '__version__ = "0"' >python/dftracer/utils/_version.py || exit 1
    $TY check python/ || exit 1
  fi
  if [ -n "$web" ]; then
    check_web "$files/web" || exit 1
  fi
)

# The files of `$base` to `$commit` below the folders after `--`. A change of the
# rules before it counts for every file.
files_to_format() {
  local rules=()
  while [ "$1" != -- ]; do
    rules+=("$1")
    shift
  done
  shift
  if git diff --quiet "$base" "$commit" -- "${rules[@]}"; then
    git diff --name-only --diff-filter=ACMR "$base" "$commit" -- "$@"
  else
    git ls-tree -r --name-only "$commit" -- "$@"
  fi
}

fail_format() {
  echo "Run '$1', then stage and commit the files again." >&2
  exit 1
}

main() {
  local cmd="${1:-help}"
  case "$cmd" in
  install)
    install_hooks
    ;;
  uninstall)
    uninstall_hooks
    ;;
  run-pre-commit)
    run_pre_commit
    ;;
  run-commit-msg)
    shift
    run_commit_msg "$@"
    ;;
  run-pre-push)
    run_pre_push
    ;;
  help | -h | --help)
    usage
    ;;
  *)
    echo "Unknown command: $cmd"
    usage
    exit 1
    ;;
  esac
}

main "$@"
