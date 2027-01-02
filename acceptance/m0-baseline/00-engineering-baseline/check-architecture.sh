#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Check 3: the build rejects forbidden dependencies. Run by run.sh.

set -euo pipefail

# shellcheck source=acceptance/m0-baseline/00-engineering-baseline/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

printf '3. Module dependencies\n'
copy=$WORK/architecture
copy_repository "$copy"

# violation <module> <package> <package it must not use>: added to the copy as classes of server,
# because the pom.xml files already prevent most of these dependencies.
violation() {
  local user=$copy/delaymesh-server/src/main/java/${1//.//} used=$copy/delaymesh-server/src/main/java/${2//.//}
  mkdir -p "$user" "$used"
  printf 'package %s;\n\npublic class Used {}\n' "$2" >"$used/Used.java"
  printf 'package %s;\n\nclass User {\n    %s.Used used;\n}\n' "$1" "$2" >"$user/User.java"
}
violation com.delaymesh.spi com.delaymesh.common
violation com.delaymesh.observability com.delaymesh.spi
violation com.delaymesh.common com.delaymesh.rpc
violation com.delaymesh.router com.delaymesh.timewheel
violation com.delaymesh.server com.delaymesh.testsupport
violation com.delaymesh.unknown com.delaymesh.unknown
expect 1 'the build rejects forbidden dependencies' \
  "$copy/mvnw" -B -ntp -f "$copy/pom.xml" -pl delaymesh-server -am test \
  '-Dtest=ModuleRulesTest,ArchitectureTest' -Dsurefire.failIfNoSpecifiedTests=false
for module in spi observability common router server; do
  expect_output "'$module should only depend on modules"
done
expect_output "'every class should belong to a known module'"

finish
