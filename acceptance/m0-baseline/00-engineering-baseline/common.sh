# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
# shellcheck shell=bash
#
# Sourced by the check scripts in this directory. Each of them sets its own OUTPUT file, because
# they run at the same time.

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
cd "$root" || exit "$EXIT_ENVIRONMENT"
require_yq

readonly WORK=$root/target/acceptance/00-engineering-baseline
OUTPUT=$WORK/$(basename "$0" .sh).output
readonly OUTPUT
mkdir -p "$WORK"

failures=0
shown=false
passed() { printf '  ok    %s\n' "$1"; }
failed() {
  printf '  FAIL  %s\n' "$1"
  failures=$((failures + 1))
}

# expect <exit code> <description> <command>...: the output goes to $OUTPUT.
expect() {
  local expected=$1 description=$2 code=0
  shift 2
  shown=false
  "$@" >"$OUTPUT" 2>&1 </dev/null || code=$?
  if [[ $code -eq $expected ]]; then
    passed "$description"
  else
    failed "$description: exit code $code instead of $expected"
    show_output
  fi
}

# show_output: why the last command of expect has failed, once.
show_output() {
  # Maven names the failed tests long before the end of its output.
  { grep -E '^\[ERROR\]   |<<< (FAILURE|ERROR)!' "$OUTPUT" || true; } |
    sed -n '1,20s/^/        /p'
  tail -n 30 "$OUTPUT" | sed 's/^/        /'
  shown=true
}

# expect_output <text>: the output of the last expect contains the text.
expect_output() {
  if grep -qF -- "$1" "$OUTPUT"; then
    passed "  reports: $1"
  else
    failed "  does not report: $1"
    # Something else may have failed first.
    [[ $shown == true ]] || show_output
  fi
}

# finish: ends the script, with a failure if any check has failed.
finish() {
  [[ $failures -eq 0 ]] || die "$EXIT_FAILED" "$failures check(s) failed"
  exit 0
}

# copy_repository <directory>: without build output, and so without anything from an earlier build.
copy_repository() {
  local file
  mkdir "$1"
  git ls-files -z --cached --others --exclude-standard | while IFS= read -r -d '' file; do
    if [[ -f $file ]]; then
      printf '%s\0' "$file"
    fi
  done | tar -cf - --null -T - | tar -xf - -C "$1"
}
