// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RedisKeysTest {
    private static final long TIME = Instant.parse("2026-12-26T23:59:59.999Z").toEpochMilli();

    private final RedisKeys keys = new RedisKeys("orders");
    private final RedisKeys.Wheel wheel = keys.wheel("tw12-5");

    @ParameterizedTest
    @CsvSource({
        "1-1, 7ce849a0, 0",
        "12-7312094817263616, 62cc34ca, 10",
        "7-7312094817263617, 7101fb24, 4",
        "40-9223372036854775807, 5aa18608, 8"
    })
    void spreadsMessagesOverTheShards(String messageId, String hash, int shard) {
        assertEquals(hash, String.format("%08x", MurmurHash.hash32(messageId)));
        assertEquals(shard, RedisKeys.shardOf(messageId));
    }

    /**
     * Values of Guava's murmur3_32_fixed, for all lengths of the last block and bytes above 127.
     */
    @ParameterizedTest
    @CsvSource({
        "'', 00000000",
        "a, 3c2569b2",
        "aa, 371091a9",
        "aaa, b4d05fb7",
        "'Hello, world!', c0363e43",
        "ππππππππ, ec72b6e8"
    })
    void hashesTexts(String text, String hash) {
        assertEquals(hash, String.format("%08x", MurmurHash.hash32(text)));
    }

    @Test
    void keysOfATimeWheelHaveItsHashTag() {
        String prefix = "delaymesh:orders:{tw12-5}:";
        assertEquals(
                List.of(
                        prefix + "epoch",
                        prefix + "stat",
                        prefix + "inflight",
                        prefix + "msg:1-1",
                        prefix + "st:1-1",
                        prefix + "att:1-1",
                        prefix + "failed:2026122623",
                        prefix + "bkt:2026122623:0"),
                List.of(
                        wheel.epoch(),
                        wheel.stat(),
                        wheel.inflight(),
                        wheel.content("1-1"),
                        wheel.state("1-1"),
                        wheel.attempts("1-1"),
                        wheel.failed(TIME),
                        wheel.bucket("1-1", TIME)));
        assertEquals("delaymesh:orders:meta", keys.meta());
        assertEquals("delaymesh:orders:idem:abc", keys.idempotency("abc"));
    }

    @Test
    void anHourHasSixteenBuckets() {
        List<String> buckets = wheel.buckets(TIME + 1);
        assertEquals(16, buckets.size());
        assertEquals("delaymesh:orders:{tw12-5}:bkt:2026122700:0", buckets.getFirst());
        assertEquals("delaymesh:orders:{tw12-5}:bkt:2026122700:15", buckets.getLast());
        assertEquals(TIME + 1, RedisKeys.startOfHour(TIME + 1));
        assertEquals(TIME + 1 - RedisKeys.HOUR, RedisKeys.startOfHour(TIME));
    }

    /**
     * A tag of its own, so that a cluster can spread the shards. The parts are in the same slot.
     */
    @Test
    void anHourHasSixteenShardsOfTheListIndex() {
        List<RedisKeys.IndexShard> shards = keys.indexShards(TIME);
        assertEquals(16, shards.size());
        assertEquals("delaymesh:orders:adm:{2026122623:15}:3", shards.getLast().part(3));
        assertEquals(
                List.of(
                        "delaymesh:orders:adm:{2026122623:10}:0",
                        "delaymesh:orders:adm:{2026122623:10}:1"),
                keys.indexShard("12-7312094817263616", TIME).parts(2));
    }
}
