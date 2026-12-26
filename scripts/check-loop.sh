#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks loop.yaml. Specs and acceptance scripts are looked up next to it.
#
#   check-loop.sh [loop.yaml]
#
# Exit code: 0 valid, 1 invalid, 2 the check could not run.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

manifest=${1:-$root/loop.yaml}
[[ -f $manifest ]] || die "$EXIT_ENVIRONMENT" "Not found: $manifest"
base=$(cd "$(dirname "$manifest")" && pwd)
require_yq

failures=0
problem() {
  printf 'loop.yaml: %s\n' "$1" >&2
  failures=$((failures + 1))
}

# one_of <value> <allowed>...
one_of() {
  local value=$1 candidate
  shift
  for candidate in "$@"; do
    if [[ $value == "$candidate" ]]; then
      return 0
    fi
  done
  return 1
}

# overlaps_protected <pattern>: whether the pattern could match a protected path. Compares the
# text before the first wildcard, so it may reject a harmless pattern but never miss a harmful one.
overlaps_protected() {
  local prefix=${1%%\**} protected protected_prefix
  for protected in "${PROTECTED_PATHS[@]}"; do
    protected_prefix=${protected%%\**}
    if [[ $1 == *'*'* && $protected_prefix == "$prefix"* ]] ||
      [[ $protected == *'*'* && $prefix == "$protected_prefix"* ]] ||
      [[ $1 == "$protected" ]]; then
      return 0
    fi
  done
  return 1
}

# check_paths <owner> <newline-separated patterns>
check_paths() {
  local pattern
  while IFS= read -r pattern; do
    if [[ -z $pattern ]]; then
      continue
    elif [[ ! $pattern =~ ^[A-Za-z0-9._*/-]+$ || $pattern == /* ]]; then
      problem "$1: unsupported path '$pattern'"
    elif overlaps_protected "$pattern"; then
      problem "$1: write_paths includes a protected path: '$pattern'"
    fi
  done <<<"$2"
}

# check_files <owner> <status> <spec> <acceptance>
check_files() {
  if [[ $2 != draft ]]; then
    [[ -f $base/$3 ]] || problem "$1 is '$2', but its spec does not exist: $3"
    # The acceptance of a milestone starts the service, which its first iterations do not have yet.
    if [[ $1 != milestone* || $2 == 'done' ]]; then
      [[ -f $base/$4 ]] || problem "$1 is '$2', but its acceptance does not exist: $4"
    fi
  fi
}

# Fields are joined with a character that no valid value contains.
milestones=$(yq '.milestones[] | [.id, .status, .spec, .acceptance] | join("|")' "$manifest") ||
  die "$EXIT_FAILED" 'loop.yaml: the milestones cannot be read'
iterations=$(yq '.iterations[] | [.id, (.id | tag), .name, .milestone, .status, .execution,
  .regression, .spec, .acceptance, ((.depends_on // []) | join(","))] | join("|")' "$manifest") ||
  die "$EXIT_FAILED" 'loop.yaml: the iterations cannot be read'
default_paths=$(yq '(.defaults.write_paths // [])[]' "$manifest") ||
  die "$EXIT_FAILED" 'loop.yaml: the defaults cannot be read'
[[ -n $milestones && -n $iterations ]] ||
  die "$EXIT_FAILED" 'loop.yaml: there are no milestones or no iterations'
check_paths 'defaults' "$default_paths"

known_milestones=' '
draft_milestones=' '
while IFS='|' read -r id status spec acceptance; do
  [[ $id =~ ^m[0-9]-[a-z0-9-]+$ ]] || problem "invalid milestone id '$id'"
  [[ $known_milestones != *" $id "* ]] || problem "milestone $id is listed twice"
  one_of "$status" draft ready 'done' || problem "milestone $id: invalid status '$status'"
  known_milestones+="$id "
  if [[ $status == draft ]]; then
    draft_milestones+="$id "
  fi
  check_files "milestone $id" "$status" "$spec" "$acceptance"
done <<<"$milestones"

known_ids=' '
while IFS='|' read -r id tag name milestone status execution regression spec acceptance depends_on; do
  owner="iteration $id"
  [[ $id =~ ^[0-9][0-9]$ && $tag == '!!str' ]] || problem "$owner: the id must be two digits in quotes"
  [[ $known_ids != *" $id "* ]] || problem "$owner is listed twice"
  known_ids+="$id "
  [[ $name =~ ^[a-z0-9-]+$ ]] || problem "$owner: invalid name '$name'"
  [[ $known_milestones == *" $milestone "* ]] || problem "$owner: unknown milestone '$milestone'"
  one_of "$status" draft ready 'done' || problem "$owner: invalid status '$status'"
  one_of "$execution" loop design-first || problem "$owner: invalid execution '$execution'"
  one_of "$regression" pr daily release || problem "$owner: invalid regression '$regression'"
  [[ $spec == "docs/specs/$milestone/$id-$name.md" ]] || problem "$owner: unexpected spec '$spec'"
  [[ $acceptance == "acceptance/$milestone/$id-$name/run.sh" ]] ||
    problem "$owner: unexpected acceptance '$acceptance'"
  if [[ $status != draft && $draft_milestones == *" $milestone "* ]]; then
    problem "$owner is '$status', but its milestone is still a draft"
  fi
  check_files "$owner" "$status" "$spec" "$acceptance"
  paths=$(ID=$id yq '.iterations[] | select(.id == strenv(ID)) | (.write_paths // [])[]' "$manifest")
  check_paths "$owner" "$paths"
done <<<"$iterations"

while IFS='|' read -r id _ _ _ _ _ _ _ _ depends_on; do
  for dependency in ${depends_on//,/ }; do
    [[ $known_ids == *" $dependency "* ]] || problem "iteration $id: unknown dependency '$dependency'"
  done
done <<<"$iterations"

# Remove iterations whose dependencies have all been removed. What remains is a cycle, or depends
# on one.
resolved=' '
pending=$iterations
while [[ -n $pending ]]; do
  remaining=''
  while IFS= read -r row; do
    blocked=false
    depends_on=${row##*|}
    for dependency in ${depends_on//,/ }; do
      if [[ $known_ids == *" $dependency "* && $resolved != *" $dependency "* ]]; then
        blocked=true
      fi
    done
    if $blocked; then
      remaining+="${remaining:+$'\n'}$row"
    else
      resolved+="${row%%|*} "
    fi
  done <<<"$pending"
  if [[ $remaining == "$pending" ]]; then
    problem "the dependencies form a cycle: $(cut -d'|' -f1 <<<"$remaining" | tr '\n' ' ')"
    break
  fi
  pending=$remaining
done

[[ $failures -eq 0 ]] || die "$EXIT_FAILED" "loop.yaml has $failures problem(s)"
printf 'loop.yaml is valid: %d milestones, %d iterations.\n' \
  "$(wc -l <<<"$milestones")" "$(wc -l <<<"$iterations")"
