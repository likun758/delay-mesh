#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Compiles and runs a Java acceptance program against the current code.
#
#   acceptance/run-java.sh <directory of the acceptance>
#
# The directory contains a pom.xml whose parent is acceptance/pom.xml, and tests in src/test/java.
#
# Exit code: 0 passed, 1 failed, did not compile, ran no test or skipped one, 2 environment.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

[[ $# -eq 1 && -f $1/pom.xml ]] ||
  die "$EXIT_ENVIRONMENT" 'Usage: acceptance/run-java.sh <directory with a pom.xml>'
directory=$(cd "$1" && pwd)
cd "$root"
require_yq

# The JARs go to a repository of their own, so that neither an older version in the local Maven
# repository is used, nor this one is left behind there. Other libraries come from the local one.
repository=$root/target/acceptance/repository
installed=$root/target/acceptance/installed
work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-acceptance.XXXXXX")
trap 'rm -rf "$work"' EXIT

maven() {
  local code=0
  ./mvnw -B -ntp "-Dmaven.repo.local=$repository" \
    "-Dmaven.repo.local.tail=${MAVEN_LOCAL_REPOSITORY:-$HOME/.m2/repository}" "$@" 2>&1 |
    tee "$work/maven.log" || code=$?
  if [[ $code -ne 0 ]]; then
    exit "$(maven_failure_code "$work/maven.log")"
  fi
}

if [[ ${DELAYMESH_REUSE_JARS:-} != true || ! -f $installed ]]; then
  rm -rf "$installed" "$repository/com/delaymesh"
  maven install -DskipTests -Djacoco.skip -Ddelaymesh.coverage.skip=true -Dspotless.check.skip=true
  touch "$installed"
fi

name=$(yq -p xml -o yaml '.project.artifactId' "$directory/pom.xml")
[[ $name =~ ^[a-z0-9-]+$ ]] || die "$EXIT_FAILED" "Invalid artifactId in $1/pom.xml"
output=$root/target/acceptance/$name
rm -rf "$output"
maven -f "$directory/pom.xml" verify

# A test that did not run must not look like one that passed.
tests=0
for report in "$output"/{surefire,failsafe}-reports/TEST-*.xml; do
  [[ -f $report ]] || continue
  read -r run skipped < <(yq -p xml -o yaml '.testsuite | .["+@tests"] + " " + .["+@skipped"]' "$report")
  [[ $run =~ ^[0-9]+$ && $skipped =~ ^[0-9]+$ ]] || die "$EXIT_FAILED" "Unreadable report: $report"
  [[ $skipped -eq 0 ]] || die "$EXIT_FAILED" "$skipped skipped test(s) in $(basename "$report")"
  tests=$((tests + run))
done
[[ $tests -gt 0 ]] || die "$EXIT_FAILED" 'No test was run'
printf 'Acceptance %s passed: %d tests.\n' "$name" "$tests"
# Trial: an iteration must not change its acceptance.
