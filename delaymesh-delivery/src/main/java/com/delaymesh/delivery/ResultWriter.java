// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Clock;
import java.time.Duration;

/** Records the results of deliveries, and repeats this while the storage fails. Thread-safe. */
final class ResultWriter {
    private static final Duration RETRY_DELAY = Duration.ofSeconds(1);

    private final StoragePlugin storage;
    private final Clock clock;
    private final StorageFailures failures =
            new StorageFailures("Recording the result of a delivery");

    ResultWriter(StoragePlugin storage, Clock clock) {
        this.storage = storage;
        this.clock = clock;
    }

    /** What has become of a result. */
    enum Written {
        YES,
        /** The storage has rejected it, after an earlier attempt that was probably successful. */
        PROBABLY,
        /** The message has been recovered in the meantime. */
        REJECTED,
        /**
         * The lease has expired. It may have been recorded, but the storage has not confirmed it.
         */
        UNKNOWN,
        /** The lease has expired, and it was certainly not recorded. */
        GIVEN_UP
    }

    /** Records a result. Tries it at least once, and every second until the lease expires. */
    Written write(DeliveryOutcome outcome, long leaseUntil) {
        boolean unknown = false;
        do {
            try {
                boolean recorded = storage.complete(outcome);
                if (recorded) {
                    return Written.YES;
                }
                return unknown ? Written.PROBABLY : Written.REJECTED;
            } catch (StorageUnavailableException e) {
                failures.report(e);
            } catch (RuntimeException | Error e) {
                unknown = true;
                failures.report(e);
            }
            pause();
        } while (clock.millis() < leaseUntil);
        return unknown ? Written.UNKNOWN : Written.GIVEN_UP;
    }

    private static void pause() {
        try {
            Thread.sleep(RETRY_DELAY);
        } catch (InterruptedException e) {
            // Nobody interrupts deliveries. The lease expires, and the message is recovered.
            Thread.currentThread().interrupt();
            throw new IllegalStateException("a delivery was interrupted", e);
        }
    }
}
