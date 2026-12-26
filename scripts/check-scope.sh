#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks that a branch only changes the files it may change.
#
#   check-scope.sh <branch> <loop.yaml>
#
# Standard input: the changed paths, each followed by a NUL character. A renamed file is listed
# with its old and its new path. The branch name and the paths are untrusted.
#
# Exit code: 0 allowed, 2 the check could not run, 3 out of scope.

set -euo pipefail

# shellcheck source=scripts/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# The GitHub API returns no more files than this for a pull request.
readonly MAX_CHANGES=3000

[[ $# -eq 2 ]] || die "$EXIT_ENVIRONMENT" 'Usage: check-scope.sh <branch> <loop.yaml>'
branch=$1
manifest=$2
[[ -f $manifest ]] || die "$EXIT_ENVIRONMENT" "Not found: $manifest"
require_yq

reject() {
  printf 'OUT OF SCOPE: %s\n' "$1" >&2
  exit "$EXIT_OUT_OF_SCOPE"
}

changes=()
while IFS= read -r -d '' path || [[ -n $path ]]; do
  changes+=("$path")
done
if [[ ${#changes[@]} -gt $MAX_CHANGES ]]; then
  reject "more than $MAX_CHANGES changed paths cannot be checked"
fi

# list <title> <path>...
list() {
  printf '%s\n' "$1"
  shift
  local path
  for path in "$@"; do
    printf '  - %s\n' "$(printable "$path")"
  done
}

# Listed first, so that they are also reported when the branch itself is rejected.
protected=()
for path in ${changes[@]+"${changes[@]}"}; do
  if matches_any "$path" "${PROTECTED_PATHS[@]}"; then
    protected+=("$path")
  fi
done
if [[ ${#protected[@]} -gt 0 ]]; then
  list 'Protected files:' "${protected[@]}"
fi

is_iteration=false
allowed=()
if [[ $branch == iter/* ]]; then
  is_iteration=true
  [[ $branch =~ ^iter/([0-9][0-9])-([a-z0-9-]+)$ ]] ||
    reject "branch '$(printable "$branch")' is not named iter/<number>-<name>"
  id=${BASH_REMATCH[1]}
  name=${BASH_REMATCH[2]}

  # Not in a process substitution: its failure would go unnoticed.
  iteration=$(ID=$id yq '.iterations[] | select(.id == strenv(ID)) | .name + " " + .status' \
    "$manifest") || die "$EXIT_ENVIRONMENT" "Cannot read $manifest"
  [[ -n $iteration ]] || reject "iteration $id is not in loop.yaml"
  [[ ${iteration% *} == "$name" ]] || reject "iteration $id is named '${iteration% *}', not '$name'"
  [[ ${iteration#* } == ready ]] ||
    reject "iteration $id is '${iteration#* }'; only a 'ready' iteration can be worked on"

  patterns=$(ID=$id yq '(.defaults.write_paths // [])[],
    (.iterations[] | select(.id == strenv(ID)) | .write_paths[])' "$manifest") ||
    die "$EXIT_ENVIRONMENT" "Cannot read $manifest"
  while IFS= read -r pattern; do
    if [[ -n $pattern ]]; then
      allowed+=("$pattern")
    fi
  done <<<"$patterns"
  [[ ${#allowed[@]} -gt 0 ]] || reject "iteration $id has no write_paths"
fi

outside=()
if $is_iteration; then
  for path in ${changes[@]+"${changes[@]}"}; do
    if ! matches_any "$path" "${PROTECTED_PATHS[@]}" "${allowed[@]}"; then
      outside+=("$path")
    fi
  done
fi

if ! $is_iteration; then
  if [[ ${#protected[@]} -gt 0 ]]; then
    printf 'Allowed, but a maintainer has to look at the files above.\n'
  fi
  printf 'Scope check passed: not an iteration, %d changed paths.\n' "${#changes[@]}"
  exit 0
fi
if [[ ${#outside[@]} -gt 0 ]]; then
  list "Not in the write_paths of iteration $id:" "${outside[@]}"
fi
if [[ ${#protected[@]} -gt 0 || ${#outside[@]} -gt 0 ]]; then
  reject "iteration $id must not change the files above"
fi
printf 'Scope check passed: iteration %s, %d changed paths.\n' "$id" "${#changes[@]}"
