// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/** Counts the operations, and does what a test says. */
final class TestLeader implements LeaderOperations {
    static final CreateResult CREATED = new CreateResult(CreateResult.Type.CREATED, null);
    static final CancelResult NOT_FOUND = new CancelResult(CancelResult.Type.NOT_FOUND, null);

    static final RedeliverResult NOT_FAILED =
            new RedeliverResult(
                    RedeliverResult.Type.STATE_CONFLICT,
                    new MessageState(
                            MessageRef.of("7", 1),
                            MessageStatus.PENDING,
                            "http",
                            "example.com:443",
                            null,
                            1,
                            2,
                            3,
                            null,
                            4,
                            null,
                            5,
                            null,
                            null,
                            null,
                            null,
                            null));

    final Map<String, AtomicInteger> executions = new ConcurrentHashMap<>();

    /** Receives the usual result and returns the one to use, or throws an exception. */
    volatile UnaryOperator<CreateResult> behavior = UnaryOperator.identity();

    @Override
    public CreateResult create(CreateCommand command) {
        count(command.ref());
        return behavior.apply(CREATED);
    }

    @Override
    public CancelResult cancel(MessageRef ref) {
        count(ref);
        return NOT_FOUND;
    }

    @Override
    public RedeliverResult redeliver(MessageRef ref) {
        count(ref);
        return NOT_FAILED;
    }

    private void count(MessageRef ref) {
        executions.computeIfAbsent(ref.messageId(), id -> new AtomicInteger()).incrementAndGet();
    }

    int executed() {
        return executions.values().stream().mapToInt(AtomicInteger::get).sum();
    }

    static CreateCommand command(long snowflake) {
        return command(snowflake, "{}", new byte[] {1});
    }

    static CreateCommand command(long snowflake, String sinkConfig, byte[] payload) {
        return new CreateCommand(
                MessageRef.of("7", snowflake),
                "http",
                sinkConfig,
                "example.com:443",
                payload,
                null,
                1,
                2,
                null,
                null);
    }
}
