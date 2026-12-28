#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m1-core/09-delivery.md, section 7. Checks 12 and 13 are part of the
# end-to-end scenarios of M1, which start Redis and ETCD in Docker.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
"$directory/../../run-java.sh" "$directory"
DELAYMESH_REUSE_JARS=true MAVEN_ARGS='-Dtest=ScheduleTest,RetryTest,RestartTest,ShutdownTest' \
  "$directory/../e2e/run.sh"
