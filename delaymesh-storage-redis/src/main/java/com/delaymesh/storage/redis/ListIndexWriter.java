// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.storage.redis.RedisLink.ScriptCall;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Adds messages to the index that the list of messages is read from. */
final class ListIndexWriter {
    /** How many entries one run of the script gets at most. */
    private static final int MAX_BATCH = 500;

    /** How many entries are sent in one round trip at most, so that it ends in time. */
    private static final int MAX_ROUND = 2_000;

    /** A part that has as many entries is not extended any more. */
    private static final int PART_SIZE = 10_000;

    /** Twice as many as the shards of 31 days, during which messages can be due. */
    private static final int MAX_KNOWN_SHARDS = 24_000;

    private final RedisLink link;
    private final RedisKeys keys;
    private final Expiry expiry;

    /**
     * How many parts a shard has, as far as this node knows. The script finds out if there are more
     * or fewer.
     */
    private final Map<RedisKeys.IndexShard, Integer> knownParts = new ConcurrentHashMap<>();

    ListIndexWriter(RedisLink link, RedisKeys keys, Expiry expiry) {
        this.link = link;
        this.keys = keys;
        this.expiry = expiry;
    }

    /** Entries of the same shard for one run of the script. */
    private record Batch(RedisKeys.IndexShard shard, List<IndexEntry> entries) {}

    void add(List<IndexEntry> entries) {
        Deque<Batch> waiting = new ArrayDeque<>(split(entries));
        while (!waiting.isEmpty()) {
            List<Batch> round = nextRound(waiting);
            List<ScriptReply> replies =
                    link.runQueries(
                            RedisScript.INDEX, round.stream().map(this::call).toList(), false);
            for (int i = 0; i < round.size(); i++) {
                RedisKeys.IndexShard shard = round.get(i).shard();
                if (replies.get(i).is("MORE_PARTS")) {
                    knownParts.merge(shard, 1, Integer::sum);
                    waiting.add(round.get(i));
                } else {
                    remember(shard, Integer.parseInt(replies.get(i).text(1)));
                }
            }
        }
    }

    private List<Batch> split(List<IndexEntry> entries) {
        Map<RedisKeys.IndexShard, List<IndexEntry>> byShard = new LinkedHashMap<>();
        for (IndexEntry entry : entries) {
            byShard.computeIfAbsent(
                            keys.indexShard(entry.messageId(), entry.deliverAt()),
                            shard -> new ArrayList<>())
                    .add(entry);
        }
        List<Batch> batches = new ArrayList<>();
        byShard.forEach((shard, members) -> {
            for (int i = 0; i < members.size(); i += MAX_BATCH) {
                int end = Math.min(i + MAX_BATCH, members.size());
                batches.add(new Batch(shard, members.subList(i, end)));
            }
        });
        return batches;
    }

    private static List<Batch> nextRound(Deque<Batch> waiting) {
        List<Batch> round = new ArrayList<>();
        int size = 0;
        while (!waiting.isEmpty() && size + waiting.peek().entries().size() <= MAX_ROUND) {
            Batch batch = waiting.remove();
            round.add(batch);
            size += batch.entries().size();
        }
        return round;
    }

    private ScriptCall call(Batch batch) {
        List<String> values = new ArrayList<>();
        values.add(Long.toString(expiry.listIndex(batch.entries().getFirst().deliverAt())));
        values.add(Integer.toString(PART_SIZE));
        for (IndexEntry entry : batch.entries()) {
            values.add(Long.toString(entry.deliverAt()));
            values.add(entry.messageId());
        }
        int parts = knownParts.getOrDefault(batch.shard(), 0);
        return new ScriptCall(batch.shard().parts(parts + 1), values);
    }

    private void remember(RedisKeys.IndexShard shard, int parts) {
        if (knownParts.size() >= MAX_KNOWN_SHARDS) {
            // Past hours are never needed again. The others are found out once more.
            knownParts.clear();
        }
        knownParts.put(shard, parts);
    }
}
