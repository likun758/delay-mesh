#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# The acceptance of docs/specs/m1-core/02-minimal-path.md, section 7. It needs no services.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
exec "$directory/../../run-java.sh" "$directory"
exit 1 # This shows that a failed part blocks the merge.
