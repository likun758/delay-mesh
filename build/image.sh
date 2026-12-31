#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Builds the image from the package of the server in target/dist, and loads it into Docker:
#
#   build/image.sh                           delaymesh-server:<version>, for this computer
#   build/image.sh --platform linux/amd64    delaymesh-server:<version>-amd64
#   build/image.sh --platform linux/arm64    delaymesh-server:<version>-arm64

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
# shellcheck source=build/package/common.sh
source build/package/common.sh

version=$(project_version)
tag=$version
options=()
case "$#:$*" in
  0:) ;;
  '2:--platform linux/amd64' | '2:--platform linux/arm64')
    tag=$version-${2#linux/}
    options=("$@")
    ;;
  *) fail 'Usage: build/image.sh [--platform linux/amd64|linux/arm64]' ;;
esac
require docker node tar
node build/package/check-dist.mjs target/dist "$version" ||
  fail 'target/dist contains no complete packages. Run build/package.sh first.'

# The only directory that .dockerignore lets Docker see.
readonly CONTENT=target/image
rm -rf "$CONTENT"
mkdir -p "$CONTENT"
# The node reads it as another user, whatever the umask is.
chmod 755 "$CONTENT"
trap 'rm -rf "$CONTENT"' EXIT
tar -xpzf "target/dist/delaymesh-server-$version.tgz" -C "$CONTENT" --strip-components 1
revision=$(sed -n 's/^commit: //p' "$CONTENT/VERSION")
# All files have the time of the commit.
created=$(TZ=UTC date -r "$CONTENT/VERSION" +%Y-%m-%dT%H:%M:%SZ)

# An attestation would describe this computer, and turn the image into a list of images, which not
# every tool can load.
BUILDX_NO_DEFAULT_ATTESTATIONS=1 docker buildx build --load ${options[@]+"${options[@]}"} \
  --build-arg "VERSION=$version" --build-arg "REVISION=$revision" \
  --build-arg "CREATED=$created" \
  --tag "delaymesh-server:$tag" .
printf 'Built delaymesh-server:%s\n' "$tag"
