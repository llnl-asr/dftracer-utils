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
  run-pre-commit Run pre-commit checks (format + check-format)
  run-commit-msg Validate commit message file passed as argument
  run-pre-push   Run pre-push checks
  help           Show this help message
EOF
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

run_pre_commit() {
  run_pre_commit_cpp
  run_pre_commit_python
  run_pre_commit_web
}

run_pre_commit_cpp() {
  # Collect staged C/C++ source files (Added, Copied, Modified, Renamed)
  local staged_files
  staged_files="$(git -C "$REPO_ROOT" diff --cached --name-only --diff-filter=ACMR -- src include tests benchmarks examples cmake/tests |
    grep -E '\.(c|cpp|h|hpp)$' | grep -v '^include/dftracer/utils/dstd/vendor/' || true)"

  if [ -z "$staged_files" ]; then
    echo "[pre-commit] no C/C++ source files staged, skipping format"
    return 0
  fi

  # Hash staged files before formatting to detect actual changes
  # (avoids false positives from pre-existing unstaged modifications)
  local before_hash
  before_hash="$(echo "$staged_files" | while IFS= read -r f; do
    git -C "$REPO_ROOT" hash-object "$f" 2>/dev/null
  done)"

  echo "[pre-commit] formatting staged files"
  echo "$staged_files" | sed "s|^|$REPO_ROOT/|" | tr '\n' '\0' |
    xargs -0 "$REPO_ROOT/scripts/formatting/clang-format.sh" -i

  local after_hash
  after_hash="$(echo "$staged_files" | while IFS= read -r f; do
    git -C "$REPO_ROOT" hash-object "$f" 2>/dev/null
  done)"

  if [ "$before_hash" != "$after_hash" ]; then
    echo "[pre-commit] formatting changed staged files. Stage them and re-run commit."
    exit 1
  fi

  echo "[pre-commit] checking format of staged files"
  echo "$staged_files" | sed "s|^|$REPO_ROOT/|" | tr '\n' '\0' |
    xargs -0 "$REPO_ROOT/scripts/formatting/clang-format.sh" --dry-run -Werror
}

run_pre_commit_python() {
  local staged_py
  staged_py="$(git -C "$REPO_ROOT" diff --cached --name-only --diff-filter=ACMR -- python tests |
    grep -E '\.pyi?$' || true)"

  if [ -z "$staged_py" ]; then
    echo "[pre-commit] no Python files staged, skipping ruff/ty"
    return 0
  fi

  # ruff lint + format check (skip if not available)
  if command -v uvx >/dev/null 2>&1; then
    echo "[pre-commit] running ruff check"
    echo "$staged_py" | xargs -I{} $RUFF check "$REPO_ROOT/{}"

    echo "[pre-commit] running ruff format"
    echo "$staged_py" | xargs -I{} $RUFF format "$REPO_ROOT/{}"

    echo "[pre-commit] running ty check"
    $TY check "$REPO_ROOT/python/"
  elif command -v ruff >/dev/null 2>&1; then
    echo "[pre-commit] running ruff check"
    echo "$staged_py" | xargs -I{} ruff check "$REPO_ROOT/{}"

    echo "[pre-commit] running ruff format"
    echo "$staged_py" | xargs -I{} ruff format "$REPO_ROOT/{}"
  else
    echo "[pre-commit] ruff/uvx not found, skipping Python checks"
  fi
}

# Web UI checks (format + lint + typecheck). Best-effort: skipped when Node is
# absent or web deps are not installed, so the C++/Python workflow is unaffected.
run_pre_commit_web() {
  local staged_web
  staged_web="$(git -C "$REPO_ROOT" diff --cached --name-only --diff-filter=ACMR -- web |
    grep -E '\.(ts|tsx|js|mjs|json|css|html)$' | grep -v '^web/dist/' || true)"

  if [ -z "$staged_web" ]; then
    echo "[pre-commit] no web files staged, skipping web checks"
    return 0
  fi
  if ! command -v npm >/dev/null 2>&1; then
    echo "[pre-commit] npm not found, skipping web checks"
    return 0
  fi
  if [ ! -d "$REPO_ROOT/web/node_modules" ]; then
    echo "[pre-commit] web/node_modules missing (run 'npm ci' in web/), skipping web checks"
    return 0
  fi

  echo "[pre-commit] web: prettier"
  npm --prefix "$REPO_ROOT/web" run --silent format:check
  echo "[pre-commit] web: eslint"
  npm --prefix "$REPO_ROOT/web" run --silent lint
  echo "[pre-commit] web: typecheck"
  npm --prefix "$REPO_ROOT/web" run --silent typecheck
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
  local local_sha rc=0
  if [ -t 0 ]; then
    check_commit_format HEAD
    return
  fi
  # Lines of git: <local ref> <local hash> <remote ref> <remote hash>.
  while read -r _ local_sha _; do
    # A deleted branch has the hash 0.
    [ -n "${local_sha//0/}" ] || continue
    check_commit_format "$local_sha" || rc=1
  done
  return "$rc"
}

# `set -e` is off in a function whose status the caller tests, so each step that
# can fail says so.
check_commit_format() (
  cd "$REPO_ROOT" || exit 1
  commit="$1"
  dirs=(benchmarks cmake/tests docs examples include python scripts src tests setup.py)
  rules=(.clang-format Makefile pyproject.toml scripts/formatting)
  base="$(git merge-base "$commit" origin/develop 2>/dev/null || git hash-object -t tree /dev/null)"
  new_rules="$(git diff --name-only "$base" "$commit" -- "${rules[@]}")" || exit 1
  if [ -n "$new_rules" ]; then
    # New rules count for every file.
    names="$(git ls-tree -r --name-only "$commit" -- "${dirs[@]}")" || exit 1
  else
    names="$(git diff --name-only --diff-filter=ACMR "$base" "$commit" -- "${dirs[@]}")" || exit 1
  fi
  cpp="$(grep -E '\.(c|cpp|h|hpp)$' <<<"$names" | grep -v '^include/dftracer/utils/dstd/vendor/' || true)"
  py="$(grep -E '\.pyi?$' <<<"$names" || true)"
  [ -n "$cpp$py" ] || exit 0

  echo "[pre-push] checking format of $(git log -1 --format='%h %s' "$commit")"
  files="$(mktemp -d)" || exit 1
  trap 'rm -rf "$files"' EXIT
  # Only data of the pushed commit is used; its scripts never run.
  export GIT_INDEX_FILE="$files/index"
  git read-tree "$commit" || exit 1
  printf '%s\n' .clang-format pyproject.toml "$cpp" "$py" |
    sed '/^$/d' | sort -u | git checkout-index --stdin --prefix="$files/" || exit 1
  cd "$files" || exit 1
  if [ -n "$cpp" ]; then
    xargs -n 40 -P 8 "$REPO_ROOT/scripts/formatting/clang-format.sh" --dry-run -Werror <<<"$cpp" || exit 1
  fi
  if [ -n "$py" ] && command -v uvx >/dev/null 2>&1; then
    xargs $RUFF format --check <<<"$py" || exit 1
  fi
)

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
