// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.storage.redis.RedisLink.ScriptCall;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.function.LongFunction;

/**
 * Merges the entries of many indexes in descending order, one hour after the other.
 *
 * <p>Each index is read in pages that begin after a position, not at an offset. Entries that are
 * added in the meantime can therefore not lead to duplicates or gaps.
 */
final class Candidates {
    /** By time, and then by the bytes of the ID, which only contains ASCII characters. */
    private static final Comparator<Position> ORDER =
            Comparator.comparingLong(Position::deliverAt).thenComparing(Position::messageId);

    /** How many entries are read ahead at first, from all indexes of an hour together. */
    private static final int READ_AHEAD = 1_000;

    private static final int MIN_PAGE = 10;
    private static final int MAX_PAGE = 500;

    private final RedisLink link;
    private final LongFunction<List<Shard>> shardsOfHour;
    private final long from;

    /** The indexes of the current hour that have more entries. */
    private final Queue<Index> open =
            new PriorityQueue<>(Comparator.comparing(Index::head, ORDER.reversed()));

    private long nextHour;

    /** The last entry that has been returned, or where to begin. */
    private Position last;

    /**
     * @param shardsOfHour finds the indexes of the hour that begins at a given time
     * @param from the lowest time, inclusive
     * @param after where to begin, exclusive
     */
    Candidates(RedisLink link, LongFunction<List<Shard>> shardsOfHour, long from, Position after) {
        this.link = link;
        this.shardsOfHour = shardsOfHour;
        this.from = from;
        last = after;
        nextHour = RedisKeys.startOfHour(after.deliverAt());
    }

    /** An index that consists of one or more parts. */
    interface Shard {
        /**
         * Returns the key of a part, counted from 0. The first part that does not exist is the end,
         * and so is an empty result.
         */
        Optional<String> part(int number);
    }

    /** One key with the entries that have been read ahead. */
    private static final class Index {
        final String key;
        final Deque<Position> entries = new ArrayDeque<>();
        int pageSize;

        /** Whether Redis may have entries after those that have been read. */
        boolean hasMore;

        Index(String key, int pageSize) {
            this.key = key;
            this.pageSize = pageSize;
        }

        Position head() {
            return entries.element();
        }

        ScriptCall nextPage(Position after) {
            return new ScriptCall(
                    List.of(key),
                    List.of(
                            Long.toString(after.deliverAt()),
                            after.messageId(),
                            Integer.toString(pageSize)));
        }

        void accept(List<Position> page) {
            entries.addAll(page);
            hasMore = page.size() == pageSize;
            pageSize = Math.min(2 * pageSize, MAX_PAGE);
        }
    }

    /** Returns the next entries. Fewer than requested only if there are no more. */
    List<Position> next(int count) {
        List<Position> found = new ArrayList<>();
        while (found.size() < count) {
            Index index = open.poll();
            if (index != null) {
                last = index.entries.remove();
                if (last.deliverAt() < from) {
                    // All others are even earlier.
                    open.clear();
                    nextHour = Long.MIN_VALUE;
                    break;
                }
                found.add(last);
                if (index.entries.isEmpty() && index.hasMore) {
                    read(List.of(index));
                }
                addToOpen(index);
            } else if (nextHour > from - RedisKeys.HOUR) {
                open(nextHour);
                nextHour -= RedisKeys.HOUR;
            } else {
                break;
            }
        }
        return found;
    }

    private void addToOpen(Index index) {
        if (!index.entries.isEmpty()) {
            open.add(index);
        }
    }

    private void open(long hour) {
        List<Shard> shards = shardsOfHour.apply(hour);
        int opened = 0;
        for (int part = 0; !shards.isEmpty(); part++) {
            List<Shard> parted = new ArrayList<>();
            List<Index> indexes = new ArrayList<>();
            opened += shards.size();
            int pageSize = Math.clamp(READ_AHEAD / opened, MIN_PAGE, MAX_PAGE);
            for (Shard shard : shards) {
                Optional<String> key = shard.part(part);
                if (key.isPresent()) {
                    parted.add(shard);
                    indexes.add(new Index(key.get(), pageSize));
                }
            }
            List<Boolean> exist = read(indexes);
            shards = new ArrayList<>();
            for (int i = 0; i < indexes.size(); i++) {
                if (exist.get(i)) {
                    shards.add(parted.get(i));
                    addToOpen(indexes.get(i));
                }
            }
        }
    }

    /**
     * Reads the next page of each index.
     *
     * @return for each index whether it exists
     */
    private List<Boolean> read(List<Index> indexes) {
        List<ScriptReply> replies =
                link.runQueries(
                        RedisScript.PAGE,
                        indexes.stream().map(index -> index.nextPage(last)).toList(),
                        true);
        List<Boolean> exist = new ArrayList<>();
        for (int i = 0; i < indexes.size(); i++) {
            boolean exists = replies.get(i).is("PAGE");
            exist.add(exists);
            indexes.get(i).accept(exists ? replies.get(i).positions(1) : List.of());
        }
        return exist;
    }
}
