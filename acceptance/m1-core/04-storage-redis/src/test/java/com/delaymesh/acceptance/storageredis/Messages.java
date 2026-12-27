// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** Creates the arguments of the plugin. All messages belong to time wheel 1. */
final class Messages {
    static final String WHEEL = "1";
    static final String HASH_TAG = "tw1-4";
    static final String SINK_CONFIG = "{\"token\":\"config-Zq81\"}";
    static final byte[] PAYLOAD = "payload-Xw47".getBytes(StandardCharsets.UTF_8);
    static final long HOUR = Duration.ofHours(1).toMillis();
    static final long DAY = Duration.ofDays(1).toMillis();

    private Messages() {}

    /** Creates the time wheel, whose Leader has epoch 1. */
    static void takeOver(StoragePlugin storage) {
        storage.saveTimeWheel(new TimeWheelMeta(WHEEL, HASH_TAG), 2);
        storage.takeOver(WHEEL, 1);
    }

    static MessageRef ref(long snowflake) {
        return MessageRef.of(WHEEL, snowflake);
    }

    static CreateCommand command(MessageRef ref, long deliverAt) {
        return command(ref, deliverAt, null);
    }

    static CreateCommand command(MessageRef ref, long deliverAt, String idempotencyHash) {
        return new CreateCommand(
                ref,
                "http",
                SINK_CONFIG,
                "example.com",
                PAYLOAD,
                "orders",
                System.currentTimeMillis(),
                deliverAt,
                idempotencyHash,
                "00-trace-01");
    }

    static DeliveryLease lease(String attemptId) {
        return new DeliveryLease(attemptId, System.currentTimeMillis() + 60_000);
    }

    static DeliveryOutcome success(MessageRef ref, String attemptId) {
        long now = System.currentTimeMillis();
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.DELIVERED, now - 7, now, null, null, null);
    }

    static DeliveryOutcome retry(MessageRef ref, String attemptId, long nextAttemptAt) {
        long now = System.currentTimeMillis();
        return new DeliveryOutcome(
                ref,
                attemptId,
                MessageStatus.PENDING,
                now - 7,
                now,
                nextAttemptAt,
                "HTTP_503",
                "busy");
    }

    static DeliveryOutcome failure(MessageRef ref, String attemptId) {
        long now = System.currentTimeMillis();
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.FAILED, now - 7, now, null, "HTTP_400", null);
    }
}
