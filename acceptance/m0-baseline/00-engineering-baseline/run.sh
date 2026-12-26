#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m0-baseline/00-engineering-baseline.md, section 7.1.
# The numbers of the checks are those of the spec.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
work=$root/target/acceptance/00-engineering-baseline
rm -rf "$work"
mkdir -p "$work"

# The parts share nothing, so they run at the same time.
parts='repository build architecture'
for part in $parts; do
  (
    code=0
    bash "$directory/check-$part.sh" >"$work/$part.log" 2>&1 || code=$?
    echo "$code" >"$work/$part.code"
  ) &
done
wait

code=0
for part in $parts; do
  cat "$work/$part.log"
  part_code=$(cat "$work/$part.code")
  if [[ $code -eq 0 ]]; then
    code=$part_code
  fi
done
if [[ $code -eq 0 ]]; then
  printf 'All checks passed.\n'
fi
exit "$code"
