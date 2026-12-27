// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.delaymesh.acceptance.domainmodel.Storage.HOUR;
import static com.delaymesh.acceptance.domainmodel.Storage.WHEEL;
import static com.delaymesh.acceptance.domainmodel.Storage.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Check 5: callers that compete for the same message. */
class StorageConcurrencyTest {

    private static final int THREADS = 32;

    private final Storage storage = new Storage();

    @Test
    void oneCallerGetsTheMessage() throws Exception {
        Concurrently.run(
                1_000,
                THREADS,
                (round, thread) -> {
                    storage.create(ref(round + 1), null, 1);
                    return storage.claim(ref(round + 1), "a" + thread, 1);
                },
                (round, results) -> {
                    var claimed = results.stream().flatMap(Optional::stream).toList();
                    assertEquals(1, claimed.size(), "callers that got the message");
                    assertEquals(claimed.getFirst().state(), storage.state(ref(round + 1)));
                    assertEquals(1, storage.state(ref(round + 1)).attempt());
                });
        assertEquals(1_000, storage.plugin.stat(WHEEL).inflight());
        assertEquals(0, storage.plugin.stat(WHEEL).pending());
    }

    @Test
    void aMessageIsEitherCancelledOrDelivered() throws Exception {
        Concurrently.run(
                1_000,
                2,
                (round, thread) -> {
                    storage.create(ref(round + 1), null, 1);
                    return thread == 0
                            ? storage.claim(ref(round + 1), "a", 1).isPresent()
                            : storage.plugin.cancel(ref(round + 1), 1).type()
                                    == CancelResult.Type.CANCELLED;
                },
                (round, results) -> {
                    assertEquals(1, Collections.frequency(results, true), "winners");
                    assertEquals(
                            results.get(0) ? MessageStatus.DELIVERING : MessageStatus.CANCELLED,
                            storage.state(ref(round + 1)).status());
                });
    }

    @Test
    void oneResultOrRecoveryIsAccepted() throws Exception {
        for (int i = 1; i <= 500; i++) {
            storage.delivering(i);
        }
        storage.advance(HOUR);
        Concurrently.run(
                500,
                4,
                (round, thread) ->
                        thread % 2 == 0
                                ? storage.plugin.recover(ref(round + 1), "a" + (round + 1), 1)
                                : storage.plugin.complete(
                                        storage.success(ref(round + 1), "a" + (round + 1))),
                (round, results) -> assertEquals(1, Collections.frequency(results, true)));
    }

    @Test
    void oneCallerCreatesTheMessage() throws Exception {
        Concurrently.run(
                500,
                THREADS,
                (round, thread) -> storage.create(ref(round + 1), "hash", 1).type(),
                (round, results) -> {
                    assertEquals(1, Collections.frequency(results, CreateResult.Type.CREATED));
                    assertEquals(
                            THREADS - 1,
                            Collections.frequency(results, CreateResult.Type.DUPLICATE));
                });
        assertEquals(500, storage.plugin.stat(WHEEL).pending());
    }

    @Test
    void allCallersGetTheSameIdempotencyRecord() throws Exception {
        long due = storage.now() + HOUR;
        Concurrently.run(
                500,
                THREADS,
                (round, thread) ->
                        storage.plugin.reserve(
                                new IdempotencyRecord(
                                        "key" + round, "1-" + (thread + 1), due, "f")),
                (round, results) -> {
                    assertEquals(1, Set.copyOf(results).size(), "different records");
                    assertEquals(
                            Optional.of(results.getFirst()),
                            storage.plugin.findIdempotency("key" + round));
                });
    }

    @Test
    void oneCallerReplacesTheRecord() throws Exception {
        long due = storage.now() + HOUR;
        List<IdempotencyRecord> old =
                IntStream.range(0, 500)
                        .mapToObj(i -> new IdempotencyRecord("key" + i, "1-1", due, "f"))
                        .toList();
        old.forEach(storage.plugin::reserve);
        Concurrently.run(
                500,
                8,
                (round, thread) ->
                        storage.plugin.replace(
                                old.get(round),
                                new IdempotencyRecord(
                                        "key" + round, "1-" + (thread + 2), due, "f")),
                (round, results) -> assertEquals(1, Collections.frequency(results, true)));
    }
}
