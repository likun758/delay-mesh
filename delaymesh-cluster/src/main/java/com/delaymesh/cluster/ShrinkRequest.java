// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Asks the thread of the Controller to reduce the number of time wheels. Thread-safe. */
final class ShrinkRequest {
    private final int expectedNodeCount;
    private final CompletableFuture<List<String>> result = new CompletableFuture<>();

    ShrinkRequest(int expectedNodeCount) {
        this.expectedNodeCount = expectedNodeCount;
    }

    int expectedNodeCount() {
        return expectedNodeCount;
    }

    /** Returns whether there is a result, or nobody waits for it any more. */
    boolean isDone() {
        return result.isDone();
    }

    void complete(List<String> twIds) {
        result.complete(twIds);
    }

    /**
     * @param reason one of the exceptions of {@link #await}
     */
    void fail(Exception reason) {
        result.completeExceptionally(reason);
    }

    /**
     * Waits for the result. After an exception, the request is not executed any more, unless this
     * has begun already.
     *
     * @throws IllegalStateException if it has failed, or not ended in time
     */
    List<String> await(Duration limit) throws NotControllerException, NodeCountMismatchException {
        try {
            return result.get(limit.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            switch (e.getCause()) {
                case NotControllerException notController -> throw notController;
                case NodeCountMismatchException mismatch -> throw mismatch;
                default ->
                        throw new IllegalStateException(
                                "the number of time wheels is not known to be reduced",
                                e.getCause());
            }
        } catch (TimeoutException e) {
            throw new IllegalStateException("the Controller has not answered in time", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for the Controller", e);
        } finally {
            result.cancel(false);
        }
    }
}
