#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Measures the thresholds of docs/specs/m1-core/README.md, sections 5 and 6, and writes
# target/acceptance/m1-core/performance.md. It takes about 25 minutes. Nothing else should run on
# the machine meanwhile. Exit code 1 means that a threshold is not met.
#
#   DELAYMESH_PERFORMANCE_PERCENT=5 performance.sh   # a trial of the program, not a measurement

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
report=$root/target/acceptance/m1-core/performance.md
rm -f "$report"
if [[ $root == *[[:space:]]* ]]; then
  echo "The path of the repository contains a space, which MAVEN_ARGS cannot pass on." >&2
  exit 2
fi

code=0
MAVEN_ARGS="-Dtest=PerformanceCheck -Dperformance.report=$report \
  -Dperformance.percent=${DELAYMESH_PERFORMANCE_PERCENT:-100}" "$directory/run.sh" || code=$?
if [[ -f $report ]]; then
  cat "$report"
fi
exit "$code"
