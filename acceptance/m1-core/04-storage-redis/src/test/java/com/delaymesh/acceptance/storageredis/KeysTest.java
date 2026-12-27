// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.DAY;
import static com.delaymesh.acceptance.storageredis.Messages.HASH_TAG;
import static com.delaymesh.acceptance.storageredis.Messages.HOUR;
import static com.delaymesh.acceptance.storageredis.Messages.PAYLOAD;
import static com.delaymesh.acceptance.storageredis.Messages.SINK_CONFIG;
import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.failure;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static com.delaymesh.acceptance.storageredis.Messages.retry;
import static com.delaymesh.acceptance.storageredis.Messages.success;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.MutableClock;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Checks 5 and 6: the content of Redis is as documented, because other iterations rely on it. */
class KeysTest {
    private static final long RETENTION = 2 * DAY;
    private static final JsonMapper JSON = new JsonMapper();

    private static RedisServers servers;
    private static RedisCommands<String, String> redis;

    private final String cluster = RedisServers.newClusterName();
    private final String prefix = Consistency.prefix(cluster);
    private final MutableClock clock =
            new MutableClock(Instant.ofEpochMilli(System.currentTimeMillis()));
    private StoragePlugin storage;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone("redis:8.12.2");
        redis = servers.commands(0);
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @BeforeEach
    void open() {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("status-retention", Long.toString(RETENTION));
        storage = RedisServers.open(config, cluster, clock);
        Messages.takeOver(storage);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    @Test
    void aMessageHasTheDocumentedKeysAndFields() {
        long now = clock.millis();
        long due = now + 3 * HOUR;
        MessageRef ref = ref(5);
        storage.create(command(ref, due, "hash"), 1);

        JsonNode content = JSON.readTree(redis.get(prefix + "msg:1-5"));
        assertEquals("http", content.get("sink_type").asString());
        assertEquals(JSON.readTree(SINK_CONFIG), configOf(content));
        assertEquals(
                Base64.getEncoder().encodeToString(PAYLOAD), content.get("payload").asString());
        Map<String, String> state = redis.hgetall(prefix + "st:1-5");
        state.remove("created_at");
        assertEquals(
                Map.of(
                        "status", "pending",
                        "deliver_at", "" + due,
                        "next_attempt_at", "" + due,
                        "retry_count", "0",
                        "sink_type", "http",
                        "business_tag", "orders",
                        "idempotency_hash", "hash",
                        "destination", "example.com",
                        "attempt", "0",
                        "trace_parent", "00-trace-01"),
                state);
        assertExpires("msg:1-5", due + 7 * DAY);
        assertExpires("st:1-5", due + 7 * DAY);
        assertExpires(bucketOf("1-5"), (due / HOUR + 1) * HOUR + 7 * DAY);
        assertEquals("1", redis.get(prefix + "epoch"));
        assertEquals(-1, redis.pttl(prefix + "epoch"));

        storage.claim(ref, lease("a"), 1).orElseThrow();
        state = redis.hgetall(prefix + "st:1-5");
        assertEquals("delivering", state.get("status"));
        assertEquals("1", state.get("attempt"));
        assertEquals("a", state.get("attempt_id"));
        assertEquals("1", state.get("attempt_epoch"));
        assertEquals(state.get("lease_until"), "" + inflightScore("1-5"));

        long next = now + 9 * HOUR;
        storage.complete(retry(ref, "a", next));
        state = redis.hgetall(prefix + "st:1-5");
        assertEquals("1", state.get("retry_count"));
        assertEquals("HTTP_503: busy", state.get("last_error"));
        for (String field : List.of("attempt_id", "attempt_epoch", "lease_until")) {
            assertTrue(!state.containsKey(field), field);
        }
        for (String key : List.of("msg:1-5", "st:1-5", "att:1-5")) {
            assertExpires(key, next + 7 * DAY);
        }
        Consistency.check(redis, cluster);

        storage.claim(ref, lease("b"), 1).orElseThrow();
        storage.complete(success(ref, "b"));
        assertEquals(0, redis.exists(prefix + "msg:1-5"));
        state = redis.hgetall(prefix + "st:1-5");
        assertEquals("delivered", state.get("status"));
        assertTrue(state.containsKey("delivered_at"));
        // With an idempotency key, at least until an hour after the record expires.
        for (String key : List.of("st:1-5", "att:1-5")) {
            assertExpires(key, due + RETENTION + HOUR);
        }
        assertTrue(
                Long.parseLong(redis.hget(prefix + "stat", "latest_state_expiry"))
                        >= next + 7 * DAY);
        Consistency.check(redis, cluster);
    }

    /** The configuration can be stored as a string or as an object. */
    private static JsonNode configOf(JsonNode content) {
        JsonNode config = content.get("sink_config");
        return config.isString() ? JSON.readTree(config.asString()) : config;
    }

    @Test
    void cancelledAndFailedMessagesHaveTheirOwnExpiry() {
        long now = clock.millis();
        storage.create(command(ref(1), now + 20 * DAY), 1);
        storage.cancel(ref(1), 1);
        assertExpires("st:1-1", now + RETENTION);
        assertEquals(0, redis.exists(prefix + "msg:1-1"));

        storage.create(command(ref(4), now), 1);
        storage.claim(ref(4), lease("c"), 1).orElseThrow();
        storage.complete(retry(ref(4), "c", now + 20 * DAY));
        storage.cancel(ref(4), 1);
        assertExpires("att:1-4", now + RETENTION);

        long due = now - HOUR;
        storage.create(command(ref(2), due), 1);
        storage.claim(ref(2), lease("a"), 1).orElseThrow();
        storage.complete(failure(ref(2), "a"));
        String index = "failed:" + Consistency.hour(due);
        for (String key : List.of("st:1-2", "msg:1-2", "att:1-2", index)) {
            assertExpires(key, now + RETENTION);
        }

        // An older message must not shorten the life of the index.
        clock.set(Instant.ofEpochMilli(now - DAY));
        storage.create(command(ref(3), due), 1);
        storage.claim(ref(3), lease("b"), 1).orElseThrow();
        long finished = now - DAY;
        storage.complete(
                new DeliveryOutcome(
                        ref(3),
                        "b",
                        MessageStatus.FAILED,
                        finished,
                        finished,
                        null,
                        "HTTP_400",
                        null));
        assertExpires(index, now + RETENTION);

        clock.set(Instant.ofEpochMilli(now));
        storage.redeliver(ref(2), 1);
        for (String key : List.of("st:1-2", "msg:1-2", "att:1-2")) {
            assertExpires(key, now + 7 * DAY);
        }
        Consistency.check(redis, cluster);
    }

    /** Each new time bucket expires, and the statistics know the message that lives longest. */
    @Test
    void everyChangeUpdatesTheExpiry() {
        long now = clock.millis();
        long due = now - DAY;
        for (int id = 1; id <= 3; id++) {
            storage.create(command(ref(id), due), 1);
            assertPendingUntil(id, due);
            storage.claim(ref(id), new DeliveryLease("a", now - 1), 1).orElseThrow();
        }
        assertTrue(storage.recover(ref(1), "a", 1));
        assertPendingUntil(1, now);
        assertExpires("att:1-1", now + 7 * DAY);

        // The others must not have raised the latest expiry before.
        redis.hset(prefix + "stat", "latest_state_expiry", "0");
        storage.complete(failure(ref(2), "a"));
        assertLatestExpiryCovers("1-2");
        storage.redeliver(ref(2), 1);
        assertPendingUntil(2, now);

        long next = now + 20 * DAY;
        storage.complete(retry(ref(3), "a", next));
        assertPendingUntil(3, next);
        redis.hset(prefix + "stat", "latest_state_expiry", "0");
        storage.cancel(ref(3), 1);
        assertLatestExpiryCovers("1-3");
    }

    private void assertPendingUntil(int number, long nextAttemptAt) {
        String id = "1-" + number;
        assertExpires("msg:" + id, nextAttemptAt + 7 * DAY);
        assertExpires("st:" + id, nextAttemptAt + 7 * DAY);
        assertExpires(bucketOf(id), (nextAttemptAt / HOUR + 1) * HOUR + 7 * DAY);
        assertLatestExpiryCovers(id);
    }

    private void assertLatestExpiryCovers(String messageId) {
        long latest = Long.parseLong(redis.hget(prefix + "stat", "latest_state_expiry"));
        long expiry = redis.pexpiretime(prefix + "st:" + messageId);
        assertTrue(latest >= expiry, () -> latest + " is before " + expiry);
    }

    @Test
    void countsTheMessagesOfAllTimes() {
        long now = clock.millis();
        for (long day : List.of(-6L, -1L, 0L, 1L, 20L, 30L)) {
            storage.create(command(ref(100 + day), now + day * DAY), 1);
        }
        redis.hset(prefix + "stat", "pending", "77");
        assertEquals(6, storage.recount(WHEEL, 1));
        assertEquals("6", redis.hget(prefix + "stat", "pending"));
    }

    /** What is left after a long outage must not hide deliveries that can be recovered. */
    @Test
    void removesDeliveriesThatHaveExpired() {
        long now = clock.millis();
        for (int i = 1; i <= 250; i++) {
            redis.zadd(prefix + "inflight", now - DAY + i, "1-" + (1_000 + i));
        }
        for (int id = 1; id <= 3; id++) {
            storage.create(command(ref(id), now), 1);
            storage.claim(ref(id), new DeliveryLease("a", now - 10 + id), 1).orElseThrow();
        }
        assertEquals(
                List.of(ref(1), ref(2)),
                storage.findInterrupted(WHEEL, now, 0, 2).stream()
                        .map(InflightEntry::ref)
                        .toList());
        for (int id = 1; id <= 3; id++) {
            assertTrue(storage.recover(ref(id), "a", 1));
        }
        assertEquals(List.of(), storage.findInterrupted(WHEEL, now, 0, 2));
        assertEquals(0, storage.stat(WHEEL).inflight());
    }

    /** They are removed while they are read, which must not hide the ones between them. */
    @Test
    void findsDeliveriesBetweenThoseThatHaveExpired() {
        long now = clock.millis();
        for (int i = 1; i <= 3_000; i++) {
            redis.zadd(prefix + "inflight", now - 10_000 + 2 * i, "1-" + (1_000 + i));
        }
        List<MessageRef> expected = new ArrayList<>();
        for (int id = 1; id <= 10; id++) {
            storage.create(command(ref(id), now), 1);
            DeliveryLease lease = new DeliveryLease("a", now - 10_000 + 600 * id + 1);
            storage.claim(ref(id), lease, 1).orElseThrow();
            expected.add(ref(id));
        }
        assertEquals(
                expected,
                storage.findInterrupted(WHEEL, now, 0, 10).stream()
                        .map(InflightEntry::ref)
                        .toList());
    }

    /** It looks as if it had expired, but is created again before it is removed. */
    @Test
    void doesNotRemoveADeliveryThatHasJustStarted() throws Exception {
        long now = clock.millis();
        try (ExecutorService pool = Executors.newFixedThreadPool(1)) {
            for (int id = 1; id <= 1_000; id++) {
                MessageRef ref = ref(id);
                redis.zadd(prefix + "inflight", now - DAY, ref.messageId());
                CyclicBarrier start = new CyclicBarrier(2);
                Future<?> search =
                        pool.submit(() -> {
                            start.await();
                            return storage.findInterrupted(WHEEL, now, 0, 1);
                        });
                start.await();
                storage.create(command(ref, now), 1);
                storage.claim(ref, new DeliveryLease("a", now + DAY), 1).orElseThrow();
                search.get();
                assertEquals(now + DAY, inflightScore(ref.messageId()));
            }
        }
    }

    @Test
    void theStoredHashTagIsUsed() {
        Map<String, String> config = new HashMap<>(servers.config());
        try (StoragePlugin other = RedisServers.open(config, cluster, clock)) {
            // The first one counts, also for the node that wanted another one.
            other.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw1-other"), 2);
            other.create(command(ref(1), clock.millis()), 1);
            assertTrue(storage.findState(ref(1)).isPresent());
        }
    }

    @Test
    void aNewTimeWheelCanBeTakenOverImmediately() {
        Map<String, String> config = new HashMap<>(servers.config());
        try (StoragePlugin other = RedisServers.open(config, cluster, clock)) {
            for (int i = 2; i <= 6; i++) {
                String twId = Integer.toString(i);
                assertEquals(0, other.currentEpoch(twId));
                storage.saveTimeWheel(new TimeWheelMeta(twId, "tw" + twId + "-0"), i + 1);
                other.takeOver(twId, 1);
                assertEquals(1, storage.currentEpoch(twId));
            }
        }
    }

    @Test
    void keepsTheLastTwentyAttempts() {
        MessageRef ref = ref(1);
        storage.create(command(ref, clock.millis()), 1);
        for (int i = 1; i <= 21; i++) {
            storage.claim(ref, lease("a" + i), 1).orElseThrow();
            storage.complete(retry(ref, "a" + i, clock.millis()));
        }
        storage.claim(ref, lease("lost"), 1).orElseThrow();
        assertTrue(storage.recover(ref, "lost", 2));
        storage.claim(ref, lease("bad"), 2).orElseThrow();
        storage.complete(failure(ref, "bad"));
        storage.redeliver(ref, 2);
        storage.claim(ref, lease("good"), 2).orElseThrow();
        storage.complete(success(ref, "good"));

        List<JsonNode> attempts =
                redis.lrange(prefix + "att:1-1", 0, -1).stream().map(JSON::readTree).toList();
        assertEquals(20, attempts.size());
        assertEquals(
                List.of("success", "failed", "interrupted", "retry"),
                attempts.subList(0, 4).stream().map(a -> a.get("result").asString()).toList());
        assertEquals(
                List.of(24, 23, 22, 21),
                attempts.subList(0, 4).stream().map(a -> a.get("attempt").asInt()).toList());
        assertEquals(
                Set.of("attempt", "started_at", "finished_at", "result"),
                Set.copyOf(attempts.get(0).propertyNames()));
        assertEquals("HTTP_400", attempts.get(1).get("error_code").asString());
        assertEquals(clock.millis(), attempts.get(2).get("finished_at").asLong());
        assertEquals("busy", attempts.get(3).get("error_summary").asString());
        assertTrue(attempts.get(3).get("started_at").isNumber());
    }

    @Test
    void otherKeysHaveTheDocumentedFormat() {
        storage.saveTimeWheel(new TimeWheelMeta("2", "tw2-3"), 3);
        String common = "delaymesh:" + cluster + ":";
        assertEquals(
                Map.of(WHEEL, HASH_TAG, "2", "tw2-3", "next_tw_id", "3"),
                redis.hgetall(common + "meta"));

        long due = clock.millis() + HOUR;
        storage.reserve(new IdempotencyRecord("key", "1-1", due, "print"));
        assertEquals(
                Map.of("message_id", "1-1", "deliver_at", "" + due, "fingerprint", "print"),
                redis.hgetall(common + "idem:key"));
        assertEquals(due + RETENTION, expiryOf(common + "idem:key"), 2_000);
        storage.replace(
                new IdempotencyRecord("key", "1-1", due, "print"),
                new IdempotencyRecord("key", "1-2", due + DAY, "print"));
        assertEquals(due + DAY + RETENTION, expiryOf(common + "idem:key"), 2_000);

        storage.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        assertEquals("9007199254740991", redis.get(prefix + "epoch"));
    }

    @ParameterizedTest
    @CsvSource({
        "1-1,0",
        "12-7312094817263616,10",
        "7-7312094817263617,4",
        "40-9223372036854775807,8",
        // The hash is negative as an int.
        "1-4,3",
        "3-7312094817263618,10"
    })
    void messagesAreInTheDocumentedShard(String messageId, int shard) {
        MessageRef ref = MessageRef.parse(messageId);
        storage.saveTimeWheel(new TimeWheelMeta(ref.twId(), HASH_TAG), 50);
        long due = clock.millis();
        storage.create(command(ref, due), 1);
        assertEquals("bkt:" + Consistency.hour(due) + ":" + shard, bucketOf(messageId));
    }

    private String bucketOf(String messageId) {
        List<String> found =
                redis.keys(prefix + "bkt:*").stream()
                        .filter(key -> redis.zscore(key, messageId) != null)
                        .toList();
        assertEquals(1, found.size(), "time buckets");
        return found.getFirst().substring(prefix.length());
    }

    private long inflightScore(String messageId) {
        return redis.zscore(prefix + "inflight", messageId).longValue();
    }

    private void assertExpires(String name, long expected) {
        assertEquals(expected, expiryOf(prefix + name), 2_000, name);
    }

    private static double expiryOf(String key) {
        return System.currentTimeMillis() + redis.pttl(key);
    }
}
