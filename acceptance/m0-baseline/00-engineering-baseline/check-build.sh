#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks 1 and 8: the Maven build and the Java acceptances. Run by run.sh.

set -euo pipefail

# shellcheck source=acceptance/m0-baseline/00-engineering-baseline/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

unset DELAYMESH_REUSE_JARS

printf '1. Build\n'
copy=$WORK/copy
copy_repository "$copy"

# example <name> <test body>: an acceptance in the copy.
example() {
  local directory=$copy/acceptance/m1-core/$1
  mkdir -p "$directory/src/test/java/example"
  cat >"$directory/pom.xml" <<XML
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>com.delaymesh</groupId>
    <artifactId>delaymesh-acceptance</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <relativePath>../../pom.xml</relativePath>
  </parent>
  <artifactId>acceptance-$1</artifactId>
  <dependencies>
    <dependency>
      <groupId>com.delaymesh</groupId>
      <artifactId>delaymesh-common</artifactId>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>
</project>
XML
  cat >"$directory/src/test/java/example/ExampleTest.java" <<JAVA
// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package example;

$2
JAVA
}
test_class='import org.junit.jupiter.api.Test;

class ExampleTest {

    @Test
    void example() {}
}'
example passing "$test_class"
example failing "${test_class/\{\}/{
        throw new IllegalStateException();
    \}}"
example skipped "${test_class/    @Test/    @org.junit.jupiter.api.Disabled
    @Test}"
example empty 'class ExampleTest {}'
example uncompilable 'class ExampleTest {
    com.delaymesh.common.DoesNotExist missing;
}'

# verify.sh runs the tests in its own build, so they are only compiled here.
expect 0 'a clean copy builds, although an acceptance in it does not compile' \
  "$copy/mvnw" -B -ntp -f "$copy/pom.xml" verify \
  -DskipTests -Djacoco.skip -Ddelaymesh.coverage.skip=true

printf '8. Java acceptances\n'
export DELAYMESH_REUSE_JARS=true
expect 0 'a passing acceptance' "$copy/acceptance/run-java.sh" "$copy/acceptance/m1-core/passing"
expect_output 'passed: 1 tests'
expect 1 'a failing test' "$copy/acceptance/run-java.sh" "$copy/acceptance/m1-core/failing"
expect 1 'a skipped test' "$copy/acceptance/run-java.sh" "$copy/acceptance/m1-core/skipped"
expect_output '1 skipped test(s)'
expect 1 'no test' "$copy/acceptance/run-java.sh" "$copy/acceptance/m1-core/empty"
expect 1 'a class that does not exist' \
  "$copy/acceptance/run-java.sh" "$copy/acceptance/m1-core/uncompilable"
expect_output 'DoesNotExist'
expect 0 'an acceptance writes only to target' test -z "$(find "$copy/acceptance" -name target)"

finish
