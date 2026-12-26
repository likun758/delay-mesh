#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Checks that the OpenAPI files and the internal proto files stay compatible with another commit.
# Needs Docker once these files exist.
#
#   check-contracts.sh [<commit to compare with>]      (default: origin/main)
#
# Exit code: 0 compatible or nothing to compare, 1 not compatible, 2 the check could not run.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
cd "$root"

readonly OPENAPI_DIR=openapi
readonly PROTO_DIR=delaymesh-rpc/src/main/proto
readonly OASDIFF=tufin/oasdiff:v1.46.0@sha256:67581554d27e2ea46d16723da327be473d4d5480541f57dabb91fee8a7ae06cf
readonly BUF=bufbuild/buf:1.76.0@sha256:d81ef436d89faaffda2f5241ebccc9e4a5a9c3aed626a2dab1a54086b01487ed

base=${1:-origin/main}
git rev-parse --quiet --verify "$base^{commit}" >/dev/null ||
  die "$EXIT_ENVIRONMENT" "Unknown commit: $base"

mkdir -p target
work=$(mktemp -d "$root/target/contracts.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir "$work/old" "$work/new"

# extract <directory>: its old and new version below $work. Fails if there is no old version.
extract() {
  [[ -n $(git ls-tree "$base" -- "$1/") ]] || return 1
  git archive "$base" -- "$1" | tar -xf - -C "$work/old"
  mkdir -p "$work/new/$1"
  if [[ -d $1 ]]; then
    cp -R "$1/." "$work/new/$1/"
  fi
}

# tool <image> <argument>...: without network access, and only with the extracted files.
tool() {
  docker run --rm --network none --user "$(id -u):$(id -g)" --env HOME=/tmp \
    --volume "$work:/work:ro" "$@"
}

require_docker() {
  docker info >/dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'Docker is required to compare contracts'
}

failed=false
if extract "$OPENAPI_DIR"; then
  require_docker
  while IFS= read -r file; do
    printf 'Comparing %s\n' "$file"
    if [[ ! -f $work/new/$file ]]; then
      printf 'It has been removed or renamed.\n'
      failed=true
    elif ! tool "$OASDIFF" breaking --fail-on ERR "/work/old/$file" "/work/new/$file"; then
      failed=true
    fi
  done < <(cd "$work/old" && find "$OPENAPI_DIR" -name '*.yaml' | sort)
else
  printf 'Skipped OpenAPI: %s has no files in %s.\n' "$base" "$OPENAPI_DIR"
fi

if extract "$PROTO_DIR"; then
  require_docker
  printf 'Comparing %s\n' "$PROTO_DIR"
  # Nodes of two adjacent versions talk to each other, so the encoding has to stay compatible.
  # Names in the generated code may change.
  tool "$BUF" breaking "/work/new/$PROTO_DIR" --against "/work/old/$PROTO_DIR" \
    --config '{"version":"v2","breaking":{"use":["WIRE"]}}' || failed=true
else
  printf 'Skipped proto: %s has no files in %s.\n' "$base" "$PROTO_DIR"
fi

if $failed; then
  die "$EXIT_FAILED" "The contracts are not compatible with $base"
fi
printf 'The contracts are compatible with %s.\n' "$base"
