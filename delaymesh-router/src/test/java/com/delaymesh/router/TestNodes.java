// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * The other nodes. Creations and cancellations are answered in the order in which the answers were
 * added, whichever node is called.
 */
final class TestNodes implements LeaderClients {
    /** The nodes that were called. */
    final List<String> calls = new ArrayList<>();

    final List<CreateCommand> creations = new ArrayList<>();
    final List<MessageRef> cancellations = new ArrayList<>();
    private final Deque<BiFunction<String, CreateCommand, CreateResult>> createAnswers =
            new ArrayDeque<>();
    private final Deque<Function<MessageRef, CancelResult>> cancelAnswers = new ArrayDeque<>();

    /** The answer to every redelivery. */
    volatile Function<MessageRef, RedeliverResult> redeliverAnswer = notReached();

    /** The answer of the Controller, given the number of nodes. */
    Function<Integer, List<String>> shrinkAnswer = notReached();

    TestNodes onCreate(Function<CreateCommand, CreateResult> answer) {
        createAnswers.add((node, command) -> answer.apply(command));
        return this;
    }

    TestNodes onCancel(Function<MessageRef, CancelResult> answer) {
        cancelAnswers.add(answer);
        return this;
    }

    static <T, R> Function<T, R> reject(Reason reason) {
        return fail(new LeaderRejectedException(reason, null, null));
    }

    static <T, R> Function<T, R> notReached() {
        return fail(new LeaderCallException(false, new IllegalStateException("10.1.2.3")));
    }

    static <T, R> Function<T, R> unknown() {
        return fail(new LeaderCallException(true, new IllegalStateException("10.1.2.3")));
    }

    static <T, R> Function<T, R> fail(RuntimeException failure) {
        return request -> {
            throw failure;
        };
    }

    @Override
    public LeaderOperations forNode(NodeEndpoint endpoint) {
        String nodeId = endpoint.nodeId();
        return new LeaderOperations() {
            @Override
            public CreateResult create(CreateCommand command) {
                calls.add(nodeId);
                creations.add(command);
                return createAnswers.remove().apply(nodeId, command);
            }

            @Override
            public CancelResult cancel(MessageRef ref) {
                calls.add(nodeId);
                cancellations.add(ref);
                return cancelAnswers.remove().apply(ref);
            }

            /** May be called by several threads. */
            @Override
            public RedeliverResult redeliver(MessageRef ref) {
                return redeliverAnswer.apply(ref);
            }
        };
    }

    @Override
    public List<String> shrink(NodeEndpoint controller, int nodeCount) {
        calls.add(controller.nodeId());
        return shrinkAnswer.apply(nodeCount);
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException();
    }
}
