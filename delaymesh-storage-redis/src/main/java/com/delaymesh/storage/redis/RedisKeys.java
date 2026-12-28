// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.stream.IntStream;

/** The keys of a cluster. No other class knows how they are composed. */
final class RedisKeys {
    static final long HOUR = Duration.ofHours(1).toMillis();

    private static final int SHARDS = 16;
    private static final DateTimeFormatter HOUR_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMddHH").withZone(ZoneOffset.UTC);

    private final String prefix;

    RedisKeys(String clusterName) {
        prefix = "delaymesh:" + clusterName + ":";
    }

    String meta() {
        return prefix + "meta";
    }

    String idempotency(String keyHash) {
        return prefix + "idem:" + keyHash;
    }

    Wheel wheel(String hashTag) {
        return new Wheel(prefix + "{" + hashTag + "}:");
    }

    static int shardOf(String messageId) {
        return Integer.remainderUnsigned(MurmurHash.hash32(messageId), SHARDS);
    }

    static long startOfHour(long time) {
        return Math.floorDiv(time, HOUR) * HOUR;
    }

    /**
     * The keys of a time wheel. The hash tag in the prefix keeps them in the same slot of a Redis
     * Cluster, so that one script can change them together.
     *
     * @param prefix the part that all of them start with
     */
    record Wheel(String prefix) {
        String epoch() {
            return prefix + "epoch";
        }

        String stat() {
            return prefix + "stat";
        }

        String inflight() {
            return prefix + "inflight";
        }

        String content(String messageId) {
            return prefix + "msg:" + messageId;
        }

        String state(String messageId) {
            return prefix + "st:" + messageId;
        }

        String attempts(String messageId) {
            return prefix + "att:" + messageId;
        }

        /** The index of the failed messages that were due in the same hour. */
        String failed(long deliverAt) {
            return prefix + "failed:" + hourOf(deliverAt);
        }

        /** The time bucket of a message that is due at the given time. */
        String bucket(String messageId, long nextAttemptAt) {
            return bucket(nextAttemptAt, shardOf(messageId));
        }

        /** All time buckets of the hour that contains the given time. */
        List<String> buckets(long time) {
            return IntStream.range(0, SHARDS).mapToObj(shard -> bucket(time, shard)).toList();
        }

        private String bucket(long time, int shard) {
            return prefix + "bkt:" + hourOf(time) + ":" + shard;
        }

        private static String hourOf(long time) {
            return HOUR_FORMAT.format(Instant.ofEpochMilli(time));
        }
    }
}
