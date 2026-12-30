// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.util.List;
import java.util.Optional;

/**
 * What an administrator can see and change, on any node. Thread-safe.
 *
 * <p>Failures are reported as {@link DelayMeshException}. Cancelling a message is not different
 * from {@link MessageService#cancel}.
 */
public interface AdminService {
    /**
     * Returns whether the storage plugin supports lists of messages and of their deliveries. They
     * are empty if it does not.
     */
    boolean supportsQueries();

    MessagePage list(MessageQuery query);

    /** Returns a message, or empty if it does not exist or has expired. */
    Optional<MessageDetail> detail(String messageId);

    /**
     * Returns failed messages to {@code pending}, each one independently of the others.
     *
     * @return one item for each message, in the same order
     */
    List<RedeliverItem> redeliver(List<String> messageIds);

    TimeWheelList timeWheels();

    ClusterSnapshot cluster();

    /**
     * Takes surplus time wheels out of the hash ring, see {@link ClusterAdmin#shrink}. Repeating
     * the call is always safe.
     *
     * @param nodeCount how many nodes the cluster is supposed to have from now on
     * @return the chosen time wheels
     */
    List<String> shrink(int nodeCount);

    /**
     * A message with its most recent deliveries.
     *
     * @param attempts the newest first
     */
    record MessageDetail(MessageState state, List<AttemptRecord> attempts) {
        public MessageDetail {
            attempts = List.copyOf(attempts);
        }
    }

    /**
     * What happened to one message.
     *
     * @param error null if it is delivered again
     */
    record RedeliverItem(String messageId, ErrorCode error) {}

    /**
     * All time wheels, sorted by their number.
     *
     * @param updatedAt see {@link ClusterSnapshot#updatedAt}
     * @param connected see {@link ClusterSnapshot#connected}
     */
    record TimeWheelList(long updatedAt, boolean connected, List<TimeWheelInfo> items) {
        public TimeWheelList {
            items = List.copyOf(items);
        }
    }

    /**
     * A time wheel.
     *
     * @param stat empty if it could not be read
     */
    record TimeWheelInfo(ClusterSnapshot.TimeWheelView view, Optional<TimeWheelStat> stat) {}
}
