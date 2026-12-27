// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.grpc.Status;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;

/** Finds out what the failure of a call says about its execution. */
final class Failures {
    /**
     * The codes with which ETCD rejects a request before it changes anything. Others, above all
     * UNAVAILABLE, are also used when a request that has been accepted takes too long.
     */
    private static final Set<Status.Code> REJECTED =
            EnumSet.of(
                    Status.Code.INVALID_ARGUMENT,
                    Status.Code.NOT_FOUND,
                    Status.Code.ALREADY_EXISTS,
                    Status.Code.PERMISSION_DENIED,
                    Status.Code.UNAUTHENTICATED,
                    Status.Code.RESOURCE_EXHAUSTED,
                    Status.Code.FAILED_PRECONDITION,
                    Status.Code.OUT_OF_RANGE);

    /**
     * Uses one of these codes, but does not say that nothing was written: ETCD checks the space
     * again while it executes a write, and the write may have taken effect nevertheless.
     */
    private static final String SPACE_EXCEEDED = "etcdserver: mvcc: database space exceeded";

    private static final Set<String> TOKEN_REJECTED =
            Set.of("etcdserver: invalid auth token", "etcdserver: revision of auth store is old");

    private Failures() {}

    /** Returns whether ETCD itself has sent the status. gRPC uses the same codes. */
    static boolean isFromEtcd(Status status) {
        String description = status.getDescription();
        return description != null && description.startsWith("etcdserver: ");
    }

    /** Returns whether a new token is needed. */
    static boolean isTokenRejected(Status status) {
        return status.getDescription() != null && TOKEN_REJECTED.contains(status.getDescription());
    }

    static EtcdException toException(String operation, Throwable failure) {
        Status status = Status.fromThrowable(failure);
        String message = operation + " has failed: " + describe(status);
        if (isNotSent(failure) || isRejected(status)) {
            return new EtcdUnavailableException(message, failure);
        }
        return new EtcdTimeoutException(message, failure);
    }

    private static boolean isRejected(Status status) {
        return isFromEtcd(status)
                && REJECTED.contains(status.getCode())
                && !SPACE_EXCEEDED.equals(status.getDescription());
    }

    /** Includes the root cause, for example that a login was rejected or a port is closed. */
    static String describe(Status status) {
        StringBuilder text = new StringBuilder(status.getCode().toString());
        if (status.getDescription() != null) {
            text.append(": ").append(status.getDescription());
        }
        Throwable cause = status.getCause();
        while (cause != null && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause != null) {
            text.append(" (").append(cause.getMessage()).append(')');
        }
        return text.toString();
    }

    private static boolean isNotSent(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            // The latter if there are too many calls to start.
            if (t instanceof NotSentException || t instanceof RejectedExecutionException) {
                return true;
            }
        }
        return false;
    }
}
