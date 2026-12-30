#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The end-to-end scenarios of docs/specs/m3-delivery-and-operations/README.md, section 2. It starts Redis,
# ETCD, Kafka and the OpenTelemetry Collector in Docker, and operates the console in Chrome.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"

docker info > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required and must be running'
command -v npm > /dev/null || die "$EXIT_ENVIRONMENT" 'Node.js 22.12 or newer is required'
node -e 'const [a, b] = process.versions.node.split("."); process.exit(a > 22 || (a == 22 && b >= 12) ? 0 : 1)' ||
  die "$EXIT_ENVIRONMENT" "Node.js 22.12 or newer is required, but this is $(node --version)"
if [[ ! -d '/Applications/Google Chrome.app' ]] && ! command -v google-chrome > /dev/null; then
  die "$EXIT_ENVIRONMENT" 'Google Chrome is required'
fi
for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5 apache/kafka:4.4.0 \
  otel/opentelemetry-collector:0.143.0; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image" || exit "$EXIT_ENVIRONMENT"
done

# The console must be the one of this version.
cd "$root/delaymesh-admin-web"
npm ci --no-audit --no-fund || {
  npm ping > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'The npm registry cannot be reached'
  die "$EXIT_FAILED" 'Failed: npm ci'
}
for command in generate build; do
  npm run "$command" || die "$EXIT_FAILED" "Failed: npm run $command"
done
exec "$directory/../../run-java.sh" "$directory"
