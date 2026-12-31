# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
# shellcheck shell=bash
#
# Shared by the scripts in build/, which run in the root of the repository.

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

# require <tool>...
require() {
  local tool
  for tool in "$@"; do
    command -v "$tool" > /dev/null || fail "$tool is required"
  done
}

# Prints the version of DelayMesh, which only the root pom.xml declares.
project_version() {
  local version
  version=$(sed -n 's/^  <version>\(.*\)<\/version>$/\1/p' pom.xml)
  # It becomes part of file names and of the tag of the image.
  [[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] ||
    fail "pom.xml has no valid version: $version"
  printf '%s\n' "$version"
}
