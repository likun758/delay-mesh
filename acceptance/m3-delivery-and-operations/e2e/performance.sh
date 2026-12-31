#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Measures the thresholds of docs/specs/m3-delivery-and-operations/README.md, sections 5 and 6, and
# writes target/acceptance/m3-delivery-and-operations/performance.md. It takes about two hours. Nothing
# else should run on the machine meanwhile. Exit code 1 means that a threshold is not met, and 2
# that this environment cannot measure them.
#
#   DELAYMESH_PERFORMANCE_PERCENT=5 performance.sh   # a trial of the program, not a measurement

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
report=$root/target/acceptance/m3-delivery-and-operations/performance.md
rm -f "$report"
if [[ $root == *[[:space:]]* ]]; then
  echo "The path of the repository contains a space, which MAVEN_ARGS cannot pass on." >&2
  exit 2
fi

# A JVM for x86 also runs on an Apple processor, but macOS translates its machine code, and does so
# again after each cycle of the garbage collector. All requests wait for up to 0.4 s meanwhile.
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
if [[ $(sysctl -n hw.optional.arm64 2>/dev/null || true) == 1 ]] &&
  "$java" -XshowSettings:properties -version 2>&1 | grep 'os.arch = x86_64' >/dev/null; then
  echo "This JDK is made for x86 and would be measured with the translation by macOS." >&2
  echo "Set JAVA_HOME to a JDK 21 for aarch64." >&2
  exit 2
fi

code=0
MAVEN_ARGS="-Dtest=PerformanceCheck -Dperformance.report=$report \
  -Dperformance.percent=${DELAYMESH_PERFORMANCE_PERCENT:-100}" "$directory/run.sh" || code=$?
if [[ -f $report ]]; then
  cat "$report"
fi
exit "$code"
