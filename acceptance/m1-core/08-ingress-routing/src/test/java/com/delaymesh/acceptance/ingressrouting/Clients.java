// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;

/** The other nodes. A test decides what they answer. */
final class Clients implements LeaderClients {
    record Call(String node, String messageId, CreateCommand command) {
        String twId() {
            return MessageRef.parse(messageId).twId();
        }
    }

    final List<Call> creates = new CopyOnWriteArrayList<>();
    final List<Call> cancels = new CopyOnWriteArrayList<>();

    volatile BiFunction<String, CreateCommand, CreateResult> onCreate;
    volatile BiFunction<String, MessageRef, CancelResult> onCancel;

    // Belongs to the interface since iteration 14.
    public List<String> shrink(NodeEndpoint controller, int nodeCount) {
        throw new UnsupportedOperationException();
    }

    @Override
    public LeaderOperations forNode(NodeEndpoint endpoint) {
        String node = endpoint.nodeId();
        return new LeaderOperations() {
            // Belongs to the interface since iteration 14.
            public RedeliverResult redeliver(MessageRef ref) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CreateResult create(CreateCommand command) {
                creates.add(new Call(node, command.ref().messageId(), command));
                return onCreate.apply(node, command);
            }

            @Override
            public CancelResult cancel(MessageRef ref) {
                cancels.add(new Call(node, ref.messageId(), null));
                return onCancel.apply(node, ref);
            }
        };
    }

    @Override
    public void close() {}
}
