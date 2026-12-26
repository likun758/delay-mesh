# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
# shellcheck shell=bash
# shellcheck disable=SC2034 # The constants are used by the scripts that source this file.
#
# Shared by the scripts in this directory and by the acceptance scripts. Works with Bash 3.2.

# The exit codes of all scripts.
readonly EXIT_FAILED=1       # the build, a test or an acceptance failed: fix the change
readonly EXIT_ENVIRONMENT=2  # a tool or service is missing: fix the environment, not the code
readonly EXIT_OUT_OF_SCOPE=3 # the change touches files that it must not touch

# An iteration must not change these paths, whatever its write_paths say.
readonly PROTECTED_PATHS=(
  'acceptance/**'
  'docs/init/**'
  'docs/specs/**'
  '.github/**'
  'scripts/**'
  'AGENTS.md'
  'loop.yaml'
)

# die <exit code> <message>
die() {
  printf 'ERROR: %s\n' "$2" >&2
  exit "$1"
}

require_yq() {
  # Another tool, written in Python, is also called yq and has a different syntax.
  case "$(yq --version 2>/dev/null || true)" in
    *mikefarah*' v4.'*) ;;
    *) die "$EXIT_ENVIRONMENT" 'yq 4 is required: https://github.com/mikefarah/yq' ;;
  esac
}

# printable <text>: replaces control characters, so that a file name cannot forge log lines.
printable() {
  printf '%s' "${1//[[:cntrl:]]/?}"
}

# matches <path> <pattern>: * stays within one directory, ** does not. Nothing else is special.
matches() {
  local LC_ALL=C path=$1 rest=$2 regex=''
  while [[ -n $rest ]]; do
    case $rest in
      '**'*) regex+='.*' rest=${rest#??} ;;
      '*'*) regex+='[^/]*' rest=${rest#?} ;;
      [A-Za-z0-9/_-]*) regex+=${rest:0:1} rest=${rest#?} ;;
      .*) regex+='[.]' rest=${rest#?} ;;
      *) die "$EXIT_ENVIRONMENT" "Unsupported character in path pattern: $2" ;;
    esac
  done
  [[ $path =~ ^${regex}$ ]]
}

# matches_any <path> <pattern>...
matches_any() {
  local path=$1 pattern
  shift
  for pattern in "$@"; do
    if matches "$path" "$pattern"; then
      return 0
    fi
  done
  return 1
}

# maven_failure_code <log file>: tells a failed download from a failed build.
maven_failure_code() {
  if grep -qE 'Could not transfer (artifact|metadata)|(wget|curl): Failed to fetch|Failed to validate Maven distribution' "$1"; then
    printf '%s' "$EXIT_ENVIRONMENT"
  else
    printf '%s' "$EXIT_FAILED"
  fi
}
