#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m3-delivery-and-operations/12-sinks.md, section 7. It starts Kafka, Redis and ETCD in
# Docker.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
if ! docker info > /dev/null 2>&1; then
  echo 'Docker is required and must be running' >&2
  exit 2
fi
for image in apache/kafka:4.4.0 redis:8.12.2 quay.io/coreos/etcd:v3.7.5; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit 2
done
exec "$directory/../../run-java.sh" "$directory"
