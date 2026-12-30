// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageQueries.Position;
import java.time.Duration;

/** Converts the parameters of a list of messages. */
final class ListRequests {
    private static final long DEFAULT_DISTANCE = Duration.ofDays(1).toMillis();
    private static final long MAX_SPAN = Duration.ofDays(7).toMillis();
    private static final int MAX_LIMIT = 100;

    /** Otherwise a filter that matches nothing would lead through the whole index. */
    private static final int MAX_SCANNED = 5_000;

    private ListRequests() {}

    /**
     * Checks the parameters.
     *
     * @param from null for the default, like all other parameters except the limit
     * @param now the current time in Unix milliseconds
     * @throws DelayMeshException if they are invalid, or if the cursor does not belong to them
     */
    static MessageQuery from(
            Long from,
            Long to,
            MessageStatus status,
            String sinkType,
            String businessTag,
            int limit,
            String cursor,
            long now) {
        long first = from == null ? now - DEFAULT_DISTANCE : from;
        long last = to == null ? now + DEFAULT_DISTANCE : to;
        Position before = null;
        if (cursor != null) {
            ListCursor decoded = ListCursor.decode(cursor);
            if (!decoded.filter().equals(filterOf(status, sinkType, businessTag))
                    || from != null && from != decoded.from()
                    || to != null && to != decoded.to()) {
                throw ListCursor.invalid();
            }
            first = decoded.from();
            last = decoded.to();
            before = decoded.position();
            // No page ends anywhere else.
            if (before.deliverAt() < first || before.deliverAt() >= last) {
                throw ListCursor.invalid();
            }
        }
        if (first < 0 || first >= last) {
            throw InvalidRequests.invalid("from must be a time before to");
        }
        if (last - first > MAX_SPAN) {
            throw InvalidRequests.invalid("from and to must not be more than 7 days apart");
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            throw InvalidRequests.invalid("limit must be between 1 and " + MAX_LIMIT);
        }
        return new MessageQuery(
                first, last, status, sinkType, businessTag, before, limit, MAX_SCANNED);
    }

    private static String filterOf(MessageStatus status, String sinkType, String businessTag) {
        return ListCursor.filterOf(status == null ? null : status.value(), sinkType, businessTag);
    }

    /** Returns the cursor for the page after this one, null if it is the last one. */
    static String nextCursor(MessageQuery query, MessagePage page) {
        return page.next() == null
                ? null
                : new ListCursor(
                                query.from(),
                                query.to(),
                                page.next(),
                                filterOf(query.status(), query.sinkType(), query.businessTag()))
                        .encode();
    }
}
