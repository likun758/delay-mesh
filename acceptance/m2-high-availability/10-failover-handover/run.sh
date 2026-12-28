#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m2-high-availability/10-failover-handover.md, section 7. It starts ETCD in Docker.
# The checks with several processes are part of the end-to-end scenarios of M2, which also start Redis.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
if ! docker info > /dev/null 2>&1; then
  echo 'Docker is required and must be running' >&2
  exit 2
fi
for image in quay.io/coreos/etcd:v3.7.5; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit 2
done
"$directory/../../run-java.sh" "$directory"
DELAYMESH_REUSE_JARS=true \
  MAVEN_ARGS='-Dtest=KillTest,FormerLeaderTest,OutageTest,HandoverTest' \
  "$directory/../e2e/run.sh"
