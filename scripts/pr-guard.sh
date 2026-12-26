#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The checks of .github/workflows/pr-guard.yml. They read the pull request through the GitHub API
# and never check out, download or run anything that it contains.
#
#   pr-guard.sh scope|metadata
#
# Environment: GITHUB_REPOSITORY, PR_NUMBER and GH_TOKEN; for scope also PR_HEAD_SHA and PR_BRANCH;
# for metadata also PR_TITLE and PR_AUTHOR_TYPE. Everything that starts with PR_ is untrusted.
#
# Exit code: 0 passed, 1 the title or a sign-off is wrong, 2 the check could not run, 3 out of scope.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

readonly TITLE_PATTERN='^(feat|fix|docs|refactor|perf|test|build|ci|chore|revert)(\([a-z0-9-]+\))?!?: [^ ].*$'

: "${GITHUB_REPOSITORY:?}"
require_yq
[[ ${PR_NUMBER:-} =~ ^[0-9]+$ ]] || die "$EXIT_ENVIRONMENT" 'PR_NUMBER is not a number'
readonly PULL=repos/$GITHUB_REPOSITORY/pulls/$PR_NUMBER

work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-pr-guard.XXXXXX")
trap 'rm -rf "$work"' EXIT

# fetch <name>: the pull request itself, or its files or commits as a JSON array of pages.
fetch() {
  case $1 in
    pull) gh api "$PULL" ;;
    *) gh api --paginate --slurp "$PULL/$1?per_page=100" ;;
  esac >"$work/$1.json" || die "$EXIT_ENVIRONMENT" "Cannot read the $1 of pull request $PR_NUMBER"
}

# json <yq expression> <name> [<yq option>...]: reads what has been fetched.
json() {
  local expression=$1 name=$2
  shift 2
  yq -p json -o yaml "$@" "$expression" "$work/$name.json" ||
    die "$EXIT_ENVIRONMENT" "Unexpected answer from GitHub for the $name"
}

# require_complete <list> <field of the pull request that holds its length>: the API silently
# leaves out what is beyond its limits.
require_complete() {
  local listed expected
  listed=$(json '[.[][]] | length' "$1")
  expected=$(json ".$2" pull)
  [[ $listed -gt 0 && $listed == "$expected" ]] ||
    die "$EXIT_ENVIRONMENT" "GitHub listed $listed of $expected $1, so they cannot be checked"
}

check_scope() {
  fetch files
  fetch pull
  # A push in the meantime would make this run judge a commit that it does not belong to.
  [[ $(json '.head.sha' pull) == "${PR_HEAD_SHA:?}" ]] ||
    die "$EXIT_ENVIRONMENT" 'The pull request has changed since this check started'
  require_complete files changed_files
  json '.[][] | (.filename, .previous_filename) | select(. != null)' files --nul-output \
    >"$work/changes"
  "$root/scripts/check-scope.sh" "${PR_BRANCH:?}" "$root/loop.yaml" <"$work/changes"
}

check_metadata() {
  local failed=false unsigned='' sha type email message
  if [[ ! ${PR_TITLE:?} =~ $TITLE_PATTERN ]]; then
    printf 'The title does not follow Conventional Commits: %s\n' "$(printable "$PR_TITLE")"
    printf 'Example: fix(router): reject expired ring version\n'
    failed=true
  fi

  fetch commits
  fetch pull
  require_complete commits commits
  # Merge commits only bring in what has been checked before.
  # The array keeps the fields of one commit together: without it, yq lists the first field of all
  # commits, then the second one of all commits, and so on.
  json '.[][] | select((.parents | length) < 2) |
    [.sha, .author.type // "", .commit.author.email, .commit.message] | .[]' commits --nul-output \
    >"$work/fields"
  while IFS= read -r -d '' sha && IFS= read -r -d '' type && IFS= read -r -d '' email &&
    IFS= read -r -d '' message; do
    # Commits of a bot are exempt, but only in its own pull request: an author can be forged.
    if [[ $type == Bot && ${PR_AUTHOR_TYPE:-} == Bot ]]; then
      continue
    fi
    if ! grep '^Signed-off-by: .' <<<"$message" | grep -qiF -- " <$email>"; then
      unsigned+="$sha"$'\n'
    fi
  done <"$work/fields"
  if [[ -n $unsigned ]]; then
    printf 'These commits have no Signed-off-by line with the email address of their author:\n'
    printf '%s' "$unsigned"
    printf 'Sign off with: git rebase --signoff main\n'
    failed=true
  fi

  if $failed; then
    exit "$EXIT_FAILED"
  fi
  printf 'The title and the sign-offs are valid.\n'
}

case ${1:-} in
  scope) check_scope ;;
  metadata) check_metadata ;;
  *) die "$EXIT_ENVIRONMENT" 'Usage: pr-guard.sh scope|metadata' ;;
esac
