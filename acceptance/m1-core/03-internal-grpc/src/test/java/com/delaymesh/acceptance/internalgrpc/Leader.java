// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** The operations of a Leader. They count how often they are executed and do what a test says. */
final class Leader implements LeaderOperations {
    final AtomicInteger executed = new AtomicInteger();
    final Map<String, Integer> executions = new ConcurrentHashMap<>();
    volatile Function<CreateCommand, CreateResult> create =
            command -> new CreateResult(CreateResult.Type.CREATED, null);
    volatile Function<MessageRef, CancelResult> cancel =
            ref -> new CancelResult(CancelResult.Type.NOT_FOUND, null);

    @Override
    public CreateResult create(CreateCommand command) {
        executed.incrementAndGet();
        executions.merge(command.ref().messageId(), 1, Integer::sum);
        return create.apply(command);
    }

    @Override
    public CancelResult cancel(MessageRef ref) {
        executed.incrementAndGet();
        return cancel.apply(ref);
    }

    static CreateCommand command(long snowflake) {
        return command(snowflake, "{}", "payload".getBytes(StandardCharsets.UTF_8));
    }

    static CreateCommand command(long snowflake, String sinkConfig, byte[] payload) {
        return new CreateCommand(
                MessageRef.of("7", snowflake),
                "http",
                sinkConfig,
                "example.com:443",
                payload,
                null,
                1_767_600_000_000L,
                1_767_600_030_000L,
                null,
                null);
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException("the operation was interrupted", e);
        }
    }

    // Belongs to the interface since iteration 14.
    public RedeliverResult redeliver(MessageRef ref) {
        throw new UnsupportedOperationException();
    }
}
