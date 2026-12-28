// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeRange;
import io.lettuce.core.ScoredValue;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** Searches the indexes of a time wheel. */
final class IndexScanner {
    private static final int PENDING_PAGE = 1_000;
    private static final int INFLIGHT_PAGE = 200;

    private final RedisLink link;
    private final TimeWheelDirectory wheels;

    IndexScanner(RedisLink link, TimeWheelDirectory wheels) {
        this.link = link;
        this.wheels = wheels;
    }

    void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer) {
        wheels.find(twId)
                .ifPresent(wheel -> {
                    for (long hour = RedisKeys.startOfHour(range.fromInclusive());
                            hour < range.toExclusive();
                            hour += RedisKeys.HOUR) {
                        scanHour(wheel.buckets(hour), range, consumer);
                    }
                });
    }

    /** Reads a page of each bucket in one round trip, because most of them are empty. */
    private void scanHour(List<String> buckets, TimeRange range, Consumer<ScheduleEntry> consumer) {
        List<PageCursor> cursors =
                buckets.stream()
                        .map(bucket ->
                                new PageCursor(
                                        bucket,
                                        range.fromInclusive(),
                                        range.toExclusive() - 1,
                                        PENDING_PAGE))
                        .toList();
        while (!cursors.isEmpty()) {
            List<List<ScoredValue<String>>> pages =
                    link.scan(cursors.stream().map(PageCursor::nextPage).toList());
            for (int i = 0; i < pages.size(); i++) {
                for (ScoredValue<String> member : cursors.get(i).accept(pages.get(i))) {
                    consumer.accept(new ScheduleEntry(member.getValue(), (long) member.getScore()));
                }
            }
            cursors = cursors.stream().filter(cursor -> !cursor.isFinished()).toList();
        }
    }

    List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit) {
        List<InflightEntry> found = new ArrayList<>();
        wheels.find(twId)
                .ifPresent(wheel -> {
                    // Those of an earlier epoch can have a lease that has not expired.
                    long max = epochBefore == 0 ? now : Long.MAX_VALUE;
                    PageCursor cursor = new PageCursor(wheel.inflight(), 0, max, INFLIGHT_PAGE);
                    while (found.size() < limit && !cursor.isFinished()) {
                        List<String> ids =
                                cursor
                                        .accept(link.scan(List.of(cursor.nextPage())).getFirst())
                                        .stream()
                                        .map(ScoredValue::getValue)
                                        .toList();
                        readDeliveries(wheel, ids).stream()
                                .filter(e ->
                                        e.leaseUntil() <= now || e.attemptEpoch() < epochBefore)
                                .limit(limit - found.size())
                                .forEach(found::add);
                    }
                });
        return found;
    }

    /** Reads the current deliveries, and removes those whose message has expired. */
    private List<InflightEntry> readDeliveries(RedisKeys.Wheel wheel, List<String> messageIds) {
        List<InflightEntry> deliveries = new ArrayList<>();
        if (messageIds.isEmpty()) {
            return deliveries;
        }
        List<List<String>> states =
                link.scan(
                        messageIds.stream()
                                .map(id ->
                                        RedisRequest.hmget(
                                                wheel.state(id),
                                                "status",
                                                "attempt_id",
                                                "attempt_epoch",
                                                "lease_until"))
                                .toList());
        for (int i = 0; i < states.size(); i++) {
            String id = messageIds.get(i);
            List<String> state = states.get(i);
            if (state.get(0) == null) {
                link.run(
                        RedisScript.FORGET,
                        List.of(wheel.inflight(), wheel.state(id)),
                        List.of(id));
            } else if (state.get(1) != null) {
                // Otherwise the delivery has ended since the index was read.
                deliveries.add(
                        new InflightEntry(
                                MessageRef.parse(id),
                                state.get(1),
                                Long.parseLong(state.get(2)),
                                Long.parseLong(state.get(3))));
            }
        }
        return deliveries;
    }
}
