# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
# shellcheck shell=bash

# limited <seconds> <command>...: ends a command that hangs, and at the end everything that it has left running. macOS has no timeout command.
limited() {
  perl -e 'my $seconds = shift; my $pid = fork; if (!$pid) { setpgrp; exec @ARGV or exit 127 }
    $SIG{INT} = $SIG{TERM} = sub { kill "TERM", -$pid; exit 130 };
    $SIG{ALRM} = sub { print STDERR "Ended after $seconds seconds: @ARGV\n"; kill "TERM", -$pid; sleep 2; kill "KILL", -$pid; exit 124 };
    alarm $seconds; waitpid $pid, 0; my $status = $?; alarm 0; kill "TERM", -$pid; exit($status & 127 ? 1 : $status >> 8)' "$@"
}

# refused <seconds> <command>...: succeeds if the command fails by itself. One that hangs has not refused anything.
refused() {
  local status=0
  limited "$@" || status=$?
  ((status != 0 && status != 124))
}
