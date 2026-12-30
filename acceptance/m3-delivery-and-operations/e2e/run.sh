#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The end-to-end scenarios of docs/specs/m3-delivery-and-operations/README.md, section 2. It starts Redis,
# ETCD, Kafka and the OpenTelemetry Collector in Docker, and operates the console in Chrome.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
if ! docker info > /dev/null 2>&1; then
  echo 'Docker is required and must be running' >&2
  exit 2
fi
for tool in npm node; do
  command -v "$tool" > /dev/null || {
    echo 'Node.js 22.12 or newer is required' >&2
    exit 2
  }
done
for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5 apache/kafka:4.4.0 \
  otel/opentelemetry-collector:0.143.0; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit 2
done

# The console must be the one of this version.
(
  cd "$root/delaymesh-admin-web"
  npm ci --no-audit --no-fund
  npm run generate
  npm run build
) || exit 1
exec "$directory/../../run-java.sh" "$directory"
