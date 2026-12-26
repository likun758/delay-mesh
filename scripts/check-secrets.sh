#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Searches all commits for passwords, tokens and keys. Needs Docker.
#
# Exit code: 0 nothing found, 1 something found, 2 the check could not run.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

readonly GITLEAKS=ghcr.io/gitleaks/gitleaks:v8.30.1@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f
readonly FOUND=10

log=$(mktemp "${TMPDIR:-/tmp}/delaymesh-secrets.XXXXXX")
trap 'rm -f "$log"' EXIT

docker info >/dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required'

# --redact: the log must not repeat what it warns about.
code=0
docker run --rm --network none --user "$(id -u):$(id -g)" --volume "$root:/repository:ro" \
  "$GITLEAKS" git /repository --no-banner --no-color --redact --verbose \
  --exit-code "$FOUND" 2>&1 | tee "$log" || code=$?
case $code in
  0)
    # It also succeeds when it cannot read the repository.
    grep -qE '[1-9][0-9]* commits scanned' "$log" ||
      die "$EXIT_ENVIRONMENT" 'No commit was searched'
    ;;
  "$FOUND")
    printf 'A secret that has been pushed must be revoked. Removing the line is not enough.\n' >&2
    exit "$EXIT_FAILED"
    ;;
  *) die "$EXIT_ENVIRONMENT" "The search failed with exit code $code" ;;
esac
