// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * The mark of requests that the server has rejected before it executed them. A status code cannot
 * tell this: the same codes are also used when a request has been executed.
 */
final class NotExecuted {
    private static final Metadata.Key<String> KEY =
            Metadata.Key.of("delaymesh-not-executed", Metadata.ASCII_STRING_MARSHALLER);
    private static final String VALUE = "1";

    private NotExecuted() {}

    static StatusRuntimeException mark(Status status) {
        Metadata trailers = new Metadata();
        trailers.put(KEY, VALUE);
        return status.asRuntimeException(trailers);
    }

    static boolean isMarked(Throwable failure) {
        Metadata trailers = Status.trailersFromThrowable(failure);
        return trailers != null && VALUE.equals(trailers.get(KEY));
    }
}
