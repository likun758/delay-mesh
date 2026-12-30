// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.router.HandoverException.Failure;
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
import java.util.Optional;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Hands an operation to the Leader of its time wheel, on this node or on another one, and finds a
 * new Leader if the known one has been replaced.
 *
 * <p>Only used for the requests of clients. Requests of other nodes go to {@link LocalLeader}
 * directly, so that they are never forwarded again.
 */
final class LeaderGateway {
    private static final Logger LOG = LoggerFactory.getLogger(LeaderGateway.class);

    /** The Leader, another node that may know the new one, and the new one. */
    private static final int MAX_CALLS = 3;

    private final ClusterView cluster;
    private final LeaderOperations localLeader;
    private final LeaderClients clients;

    LeaderGateway(ClusterView cluster, LeaderOperations localLeader, LeaderClients clients) {
        this.cluster = cluster;
        this.localLeader = localLeader;
        this.clients = clients;
    }

    /**
     * Creates a message.
     *
     * @throws HandoverException if there is no result
     */
    CreateResult create(CreateCommand command, Deadline deadline) {
        return execute(command.ref(), leader -> leader.create(command), deadline);
    }

    /**
     * Cancels a message.
     *
     * @throws HandoverException if there is no result
     */
    CancelResult cancel(MessageRef ref, Deadline deadline) {
        return execute(ref, leader -> leader.cancel(ref), deadline);
    }

    /**
     * Returns a failed message to {@code pending}.
     *
     * @throws HandoverException if there is no result
     */
    RedeliverResult redeliver(MessageRef ref, Deadline deadline) {
        return execute(ref, leader -> leader.redeliver(ref), deadline);
    }

    private <R> R execute(
            MessageRef ref, Function<LeaderOperations, R> operation, Deadline deadline) {
        String twId = ref.twId();
        Leadership known = cluster.leaderOf(twId).orElseThrow(() -> noLeader(null));
        NodeEndpoint target = known.leader();
        boolean hasFollowed = false;
        boolean hasAskedAnother = false;
        LeaderRejectedException rejection = null;
        for (int call = 0; call < MAX_CALLS && !deadline.hasPassed(); call++) {
            try {
                return operation.apply(operationsOf(target));
            } catch (LeaderCallException e) {
                throw failed(ref, target, e);
            } catch (LeaderRejectedException e) {
                rejection = e;
            }
            learn(rejection);
            if (rejection.reason() != Reason.NOT_LEADER) {
                throw rejected(ref, target, rejection);
            }
            Optional<Leadership> newer = newerLeader(rejection, known);
            if (newer.isPresent() && !hasFollowed) {
                hasFollowed = true;
                known = newer.get();
                target = known.leader();
            } else if (!hasAskedAnother && isLocal(target) && isLedByThisNode(twId)) {
                // Without ETCD, this node does not learn by itself who has replaced it.
                hasAskedAnother = true;
                target = anotherLeader().orElseThrow(() -> noLeader(null));
            } else {
                break;
            }
        }
        throw noLeader(rejection);
    }

    private LeaderOperations operationsOf(NodeEndpoint node) {
        return isLocal(node) ? localLeader : clients.forNode(node);
    }

    private boolean isLocal(NodeEndpoint node) {
        return cluster.localNode()
                .filter(local -> local.endpoint().nodeId().equals(node.nodeId()))
                .isPresent();
    }

    private boolean isLedByThisNode(String twId) {
        return cluster.leaderOf(twId).map(Leadership::leader).filter(this::isLocal).isPresent();
    }

    /** Returns the first other node along the list of time wheels that leads one of them. */
    private Optional<NodeEndpoint> anotherLeader() {
        return cluster.ring().twIds().stream()
                .flatMap(twId -> cluster.leaderOf(twId).stream())
                .map(Leadership::leader)
                .filter(leader -> !isLocal(leader))
                .findFirst();
    }

    private void learn(LeaderRejectedException rejection) {
        rejection.leadership().ifPresent(cluster::learn);
        rejection.ring().ifPresent(cluster::learn);
    }

    /** Asking a Leader that is not newer would lead to the same answer. */
    private static Optional<Leadership> newerLeader(
            LeaderRejectedException rejection, Leadership known) {
        return rejection
                .leadership()
                .filter(reported -> reported.twId().equals(known.twId()))
                .filter(reported -> reported.epoch() > known.epoch());
    }

    private static HandoverException noLeader(Throwable cause) {
        return new HandoverException(Failure.NO_LEADER, cause);
    }

    /** Logs no cause, because it contains the address of the node. */
    private static HandoverException failed(
            MessageRef ref, NodeEndpoint node, LeaderCallException e) {
        LOG.warn(
                "Message {}: the call to node {} has failed, possibly executed: {}",
                ref.messageId(),
                node.nodeId(),
                e.maybeExecuted());
        return e.maybeExecuted() ? new HandoverException(Failure.UNKNOWN, e) : noLeader(e);
    }

    private static HandoverException rejected(
            MessageRef ref, NodeEndpoint node, LeaderRejectedException e) {
        LOG.debug(
                "Message {}: rejected by node {}, reason: {}",
                ref.messageId(),
                node.nodeId(),
                e.reason());
        Failure failure =
                switch (e.reason()) {
                    case NOT_LEADER -> Failure.NO_LEADER;
                    case RETIRING -> Failure.RETIRING;
                    case DELETING -> Failure.DELETING;
                    case CLOSED -> Failure.CLOSED;
                    case CAPACITY_EXCEEDED -> Failure.CAPACITY_EXCEEDED;
                    case STORAGE_UNAVAILABLE -> Failure.STORAGE_UNAVAILABLE;
                    case STORAGE_TIMEOUT -> Failure.UNKNOWN;
                };
        return new HandoverException(failure, e);
    }
}
