// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Keeps the metadata, the epochs and the counts of the time wheels. */
final class TimeWheelStore {
    /** The field of the metadata that is not a time wheel. */
    private static final String NEXT_TW_ID = "next_tw_id";

    /** How many hours are counted in one round trip. */
    private static final int HOURS_PER_BATCH = 24;

    private final RedisLink link;
    private final RedisKeys keys;
    private final TimeWheelDirectory wheels;
    private final Expiry expiry;

    TimeWheelStore(RedisLink link, RedisKeys keys, TimeWheelDirectory wheels, Expiry expiry) {
        this.link = link;
        this.keys = keys;
        this.wheels = wheels;
        this.expiry = expiry;
    }

    void takeOver(String twId, long epoch) {
        RedisKeys.Wheel wheel = wheels.requireLatest(twId, epoch);
        link.run(RedisScript.TAKE_OVER, List.of(wheel.epoch()), List.of(Long.toString(epoch)))
                .requireCurrentEpoch(twId, epoch);
    }

    long currentEpoch(String twId) {
        return wheels.find(twId).map(this::epochOf).orElse(0L);
    }

    private long epochOf(RedisKeys.Wheel wheel) {
        return number(link.read(RedisRequest.get(wheel.epoch())));
    }

    private static long number(String value) {
        return value == null ? 0 : Long.parseLong(value);
    }

    TimeWheelStat stat(String twId) {
        Optional<RedisKeys.Wheel> wheel = wheels.find(twId);
        if (wheel.isEmpty()) {
            return new TimeWheelStat(0, 0, 0);
        }
        List<String> stat =
                link.read(RedisRequest.hmget(wheel.get().stat(), "pending", "latest_state_expiry"));
        long inflight = link.read(RedisRequest.zcard(wheel.get().inflight()));
        return new TimeWheelStat(number(stat.get(0)), inflight, number(stat.get(1)));
    }

    long recount(String twId, long epoch) {
        RedisKeys.Wheel wheel = wheels.require(twId, epoch);
        // The script checks this again. A former Leader does not have to count first.
        long current = epochOf(wheel);
        if (epoch < current) {
            throw new StaleEpochException(twId, epoch, current);
        }
        long pending = countPending(wheel);
        link.run(
                        RedisScript.RECOUNT,
                        List.of(wheel.epoch(), wheel.stat()),
                        List.of(Long.toString(epoch), Long.toString(pending)))
                .requireCurrentEpoch(twId, epoch);
        return pending;
    }

    /** Counts the hours in which there can be a pending message that has not expired. */
    private long countPending(RedisKeys.Wheel wheel) {
        long latestExpiry =
                number(link.read(RedisRequest.hget(wheel.stat(), "latest_state_expiry")));
        long lastDueTime = latestExpiry - Expiry.UNFINISHED;
        long hour = RedisKeys.startOfHour(expiry.dueTimeOfExpired());
        long pending = 0;
        while (hour <= lastDueTime) {
            List<RedisRequest<Long>> requests = new ArrayList<>();
            for (int i = 0; i < HOURS_PER_BATCH && hour <= lastDueTime; i++) {
                wheel.buckets(hour).forEach(bucket -> requests.add(RedisRequest.zcard(bucket)));
                hour += RedisKeys.HOUR;
            }
            for (long count : link.scan(requests)) {
                pending += count;
            }
        }
        return pending;
    }

    ClusterMeta loadMeta() {
        Map<String, String> fields = link.read(RedisRequest.hgetall(keys.meta()));
        String next = fields.remove(NEXT_TW_ID);
        wheels.addAll(fields);
        return new ClusterMeta(
                fields.entrySet().stream()
                        .map(wheel -> new TimeWheelMeta(wheel.getKey(), wheel.getValue()))
                        .toList(),
                next == null ? 1 : Long.parseLong(next));
    }

    /** Reads the hash tags of all time wheels, for {@link TimeWheelDirectory}. */
    static Map<String, String> readHashTags(RedisLink link, RedisKeys keys) {
        return hashTags(link.read(RedisRequest.hgetall(keys.meta())));
    }

    /** Returns the hash tags of all time wheels by their IDs, given the metadata. */
    static Map<String, String> hashTags(Map<String, String> metadata) {
        Map<String, String> hashTags = new HashMap<>(metadata);
        hashTags.remove(NEXT_TW_ID);
        return hashTags;
    }

    void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
        ScriptReply reply =
                link.run(
                        RedisScript.SAVE_TIME_WHEEL,
                        List.of(keys.meta()),
                        List.of(meta.twId(), meta.hashTag(), Long.toString(nextTwId)));
        // Another node may have saved it before with a different hash tag.
        wheels.add(meta.twId(), reply.text(1));
    }

    void deleteTimeWheel(String twId) {
        link.write(RedisRequest.hdel(keys.meta(), twId));
        wheels.remove(twId);
    }
}
