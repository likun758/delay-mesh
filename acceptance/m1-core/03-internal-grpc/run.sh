#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m1-core/03-internal-grpc.md, section 7. It needs no services:
# servers and proxies run in the test process.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
exec "$directory/../../run-java.sh" "$directory"
