// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import java.util.List;

/**
 * Lists messages and their deliveries for administrators. Thread-safe.
 *
 * <p>The list needs an index that is written separately, see {@link #index}. It is not part of the
 * reliability of messages: an entry that is missing only hides a message from the list.
 *
 * <p>Failures are reported like those of {@link StoragePlugin}, whose rules about expired data also
 * apply.
 */
public interface MessageQueries {
    /**
     * Adds messages to the index of the list. The number of entries is not limited. An entry that
     * exists already is not changed, so repeating a call has no effect.
     *
     * <p>Entries whose time is not the {@code deliver_at} of the message, or whose message does not
     * exist, never appear in a list. They do no harm.
     *
     * <p>If this fails, a part of the entries may have been added.
     */
    void index(List<IndexEntry> entries);

    /**
     * Returns the messages that match, in descending order of {@code deliver_at} and then of the
     * bytes of the message ID.
     *
     * <p>Failed messages are not taken from the index: a query for {@link MessageStatus#FAILED} is
     * always complete, and includes all time wheels that have metadata.
     *
     * <p>Messages that are added while pages are read never lead to duplicates or gaps among the
     * other ones.
     */
    MessagePage list(MessageQuery query);

    /**
     * Returns the most recent deliveries of a message, the newest first, at most 20. Empty if there
     * are none or the message does not exist.
     */
    List<AttemptRecord> attempts(MessageRef ref);

    /**
     * A message for the index.
     *
     * @param deliverAt the original {@code deliver_at} of the message
     */
    record IndexEntry(String messageId, long deliverAt) {}

    /**
     * What to list.
     *
     * @param from the first {@code deliver_at}, inclusive
     * @param to the last {@code deliver_at}, exclusive
     * @param status nullable
     * @param sinkType nullable
     * @param businessTag nullable
     * @param before continue after this position, null for the first page
     * @param limit the maximum number of messages, positive
     * @param maxScanned how many candidates to examine at most, positive. Candidates that do not
     *     match or do not exist count as well
     */
    record MessageQuery(
            long from,
            long to,
            MessageStatus status,
            String sinkType,
            String businessTag,
            Position before,
            int limit,
            int maxScanned) {}

    /** The place of a message in the list. */
    record Position(long deliverAt, String messageId) {}

    /**
     * A part of the list.
     *
     * @param items may be fewer than the limit, or even empty, although there are more
     * @param next the last candidate that was examined, null if there are no more
     */
    record MessagePage(List<MessageState> items, Position next) {
        public MessagePage {
            items = List.copyOf(items);
        }
    }

    /**
     * A finished delivery.
     *
     * @param attempt the number of the delivery, starting at 1
     * @param startedAt null if the delivery was interrupted
     * @param result {@code success}, {@code retry}, {@code failed} or {@code interrupted}
     * @param errorCode nullable
     * @param errorSummary nullable
     */
    record AttemptRecord(
            int attempt,
            Long startedAt,
            long finishedAt,
            String result,
            String errorCode,
            String errorSummary) {}
}
