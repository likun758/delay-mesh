// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageState;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongFunction;

/** Lists messages. Everything uses the connection for queries. */
final class RedisMessageQueries implements MessageQueries {
    private static final int MIN_BATCH = 20;
    private static final int MAX_BATCH = 500;

    private final RedisLink link;
    private final RedisKeys keys;
    private final ListIndexWriter index;

    RedisMessageQueries(RedisLink link, RedisKeys keys, Expiry expiry) {
        this.link = link;
        this.keys = keys;
        index = new ListIndexWriter(link, keys, expiry);
    }

    @Override
    public void index(List<IndexEntry> entries) {
        index.add(entries);
    }

    @Override
    public MessagePage list(MessageQuery query) {
        Position before = query.before();
        if (before != null && before.deliverAt() < query.from()) {
            // Everything after it is even earlier.
            return new MessagePage(List.of(), null);
        }
        Map<String, RedisKeys.Wheel> wheels = readWheels();
        Candidates candidates =
                new Candidates(
                        link,
                        query.status() == MessageStatus.FAILED
                                ? failedIndexes(wheels)
                                : listIndexes(),
                        query.from(),
                        before == null || before.deliverAt() >= query.to()
                                ? new Position(query.to(), "")
                                : before);
        List<MessageState> items = new ArrayList<>();
        int scanned = 0;
        // Most queries match everything, so that not many more than the limit have to be read.
        int batchSize = Math.clamp(query.limit(), MIN_BATCH, MAX_BATCH);
        while (true) {
            int count = Math.min(batchSize, query.maxScanned() - scanned);
            List<Position> batch = candidates.next(count);
            List<Optional<MessageState>> states = readStates(wheels, batch);
            for (int i = 0; i < batch.size(); i++) {
                Position candidate = batch.get(i);
                states.get(i)
                        // Otherwise this is an entry with the time of a later attempt.
                        .filter(state -> state.deliverAt() == candidate.deliverAt())
                        .filter(state -> matches(query, state))
                        .ifPresent(items::add);
                scanned++;
                if (items.size() == query.limit() || scanned == query.maxScanned()) {
                    return new MessagePage(items, candidate);
                }
            }
            if (batch.size() < count) {
                return new MessagePage(items, null);
            }
            batchSize = Math.min(2 * batchSize, MAX_BATCH);
        }
    }

    private static boolean matches(MessageQuery query, MessageState state) {
        return (query.status() == null || query.status() == state.status())
                && (query.sinkType() == null || query.sinkType().equals(state.sinkType()))
                && (query.businessTag() == null || query.businessTag().equals(state.businessTag()));
    }

    /** Reads the keys of all time wheels by their IDs. Others can have added or deleted some. */
    private Map<String, RedisKeys.Wheel> readWheels() {
        Map<String, String> metadata =
                link.query(List.of(RedisRequest.hgetall(keys.meta()))).getFirst();
        Map<String, RedisKeys.Wheel> wheels = new LinkedHashMap<>();
        TimeWheelStore.hashTags(metadata)
                .forEach((twId, hashTag) -> wheels.put(twId, keys.wheel(hashTag)));
        return wheels;
    }

    private LongFunction<List<Candidates.Shard>> listIndexes() {
        return hour ->
                keys.indexShards(hour).stream()
                        .<Candidates.Shard>map(shard -> part -> Optional.of(shard.part(part)))
                        .toList();
    }

    private static LongFunction<List<Candidates.Shard>> failedIndexes(
            Map<String, RedisKeys.Wheel> wheels) {
        return hour ->
                wheels.values().stream()
                        .map(wheel -> wheel.failed(hour))
                        .<Candidates.Shard>map(
                                key -> part -> part == 0 ? Optional.of(key) : Optional.empty())
                        .toList();
    }

    /** Reads the state of each candidate, empty if there is none any more. */
    private List<Optional<MessageState>> readStates(
            Map<String, RedisKeys.Wheel> wheels, List<Position> candidates) {
        List<MessageRef> refs =
                candidates.stream().map(Position::messageId).map(MessageRef::parse).toList();
        List<MessageRef> known = refs.stream().filter(r -> wheels.containsKey(r.twId())).toList();
        List<Map<String, String>> found =
                link.query(
                        known.stream()
                                .map(ref -> wheels.get(ref.twId()).state(ref.messageId()))
                                .map(RedisRequest::hgetall)
                                .toList());
        Map<MessageRef, MessageState> states = new LinkedHashMap<>();
        for (int i = 0; i < known.size(); i++) {
            if (!found.get(i).isEmpty()) {
                states.put(known.get(i), MessageCodec.state(known.get(i), found.get(i)));
            }
        }
        return refs.stream().map(ref -> Optional.ofNullable(states.get(ref))).toList();
    }

    @Override
    public List<AttemptRecord> attempts(MessageRef ref) {
        RedisKeys.Wheel wheel = readWheels().get(ref.twId());
        if (wheel == null) {
            return List.of();
        }
        String key = wheel.attempts(ref.messageId());
        return link.query(List.of(RedisRequest.lrange(key, 0, -1))).getFirst().stream()
                .map(MessageCodec::attemptRecord)
                .toList();
    }
}
