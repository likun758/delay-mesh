// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.grpc.Status;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FailuresTest {
    private static Class<?> typeOf(Throwable failure) {
        return Failures.toException("a test", new CompletionException(failure)).getClass();
    }

    @ParameterizedTest
    @CsvSource({
        "INVALID_ARGUMENT, etcdserver: authentication failed",
        "UNAUTHENTICATED, etcdserver: invalid auth token",
        "PERMISSION_DENIED, etcdserver: permission denied",
        "NOT_FOUND, etcdserver: requested lease not found",
        "RESOURCE_EXHAUSTED, etcdserver: too many requests"
    })
    void aRejectedRequestWasNotExecuted(Status.Code code, String description) {
        Status status = code.toStatus().withDescription(description);
        assertEquals(EtcdUnavailableException.class, typeOf(status.asRuntimeException()));
    }

    @ParameterizedTest
    @CsvSource({
        "UNAVAILABLE, etcdserver: request timed out",
        "UNAVAILABLE, etcdserver: leader changed",
        "UNAVAILABLE, io exception",
        "DEADLINE_EXCEEDED, context deadline exceeded",
        "RESOURCE_EXHAUSTED, etcdserver: mvcc: database space exceeded",
        "RESOURCE_EXHAUSTED, gRPC message exceeds maximum size",
        "UNKNOWN, etcdserver: something new",
        "INTERNAL,"
    })
    void otherwiseTheResultIsUnknown(Status.Code code, String description) {
        Status status = code.toStatus().withDescription(description);
        assertEquals(EtcdTimeoutException.class, typeOf(status.asRuntimeException()));
    }

    @Test
    void aRequestThatWasNotSentWasNotExecuted() {
        Status status = Status.DEADLINE_EXCEEDED.withCause(new NotSentException(null));
        assertEquals(EtcdUnavailableException.class, typeOf(status.asRuntimeException()));
        assertEquals(
                EtcdUnavailableException.class, typeOf(new RejectedExecutionException("full")));
        assertEquals(EtcdTimeoutException.class, typeOf(new IllegalStateException("a bug")));
    }

    @Test
    void theMessageNamesTheRootCause() {
        Status login = Status.INVALID_ARGUMENT.withDescription("etcdserver: authentication failed");
        Status status =
                Status.UNAUTHENTICATED.withCause(new NotSentException(login.asRuntimeException()));
        assertEquals(
                "a test has failed: UNAUTHENTICATED"
                        + " (INVALID_ARGUMENT: etcdserver: authentication failed)",
                Failures.toException("a test", status.asRuntimeException()).getMessage());
    }
}
