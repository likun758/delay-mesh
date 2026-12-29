// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.balancing.Cluster.Node;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 10: whatever a Controller has begun, the next one completes. */
class ControllerCrashTest {
    private static final Duration DELETED = Duration.ofSeconds(200);

    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    /** Ends the process once, when an operation on the storage is reached. */
    private AtomicBoolean crashAt(Node node, boolean before, String operation, String twId) {
        AtomicBoolean crashed = new AtomicBoolean();
        BiConsumer<String, String> hook =
                (name, wheel) -> {
                    if (name.equals(operation)
                            && wheel.equals(twId)
                            && crashed.compareAndSet(false, true)) {
                        node.crash();
                    }
                };
        if (before) {
            node.before = hook;
        } else {
            node.after = hook;
        }
        return crashed;
    }

    private void crashWhen(Node node, BooleanSupplier condition) {
        Waiting.until(Duration.ofSeconds(60), condition, () -> "" + cluster.wheels());
        node.crash();
    }

    @ParameterizedTest
    @ValueSource(strings = {"recorded", "saving", "saved", "running", "published"})
    void theCreationIsCompleted(String step) {
        cluster.prepare(8);
        Node a = cluster.start("a");
        cluster.untilActive(8, Cluster.LIMIT);
        cluster.start("b");
        cluster.start("c");
        assertEquals(a, cluster.controller());
        switch (step) {
            case "recorded" -> crashWhen(a, () -> cluster.wheels().size() > 8);
            case "running" ->
                    crashWhen(
                            a,
                            () ->
                                    cluster.wheels().containsKey("12")
                                            && cluster.wheels().get("12").leader() != null);
            case "published" -> crashWhen(a, () -> cluster.ring().version() == 2);
            default -> {
                AtomicBoolean crashed = crashAt(a, step.equals("saving"), "saveTimeWheel", "10");
                Waiting.until(Duration.ofSeconds(60), crashed::get, () -> "" + cluster.wheels());
            }
        }
        // Two nodes would need 8, but what has been started is completed.
        cluster.untilActive(12, Duration.ofSeconds(60));
        assertEquals(13, cluster.nextNumber());
        assertEquals(2, cluster.ring().version());
        cluster.check();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "retiring",
                "deleting",
                "before closing",
                "after closing",
                "before the storage",
                "after the storage"
            })
    void theDeletionIsCompleted(String step) throws Exception {
        cluster.prepare(5);
        Node a = cluster.start("a");
        cluster.untilActive(5, Cluster.LIMIT);
        // Everything else has messages, so that time wheel 5 is chosen.
        for (int i = 1; i <= 4; i++) {
            cluster.create("" + i, 1, Duration.ofHours(1));
        }
        AtomicBoolean crashed =
                switch (step) {
                    case "before closing" -> crashAtClosing(a, true);
                    case "after closing" -> crashAtClosing(a, false);
                    case "before the storage" -> crashAt(a, true, "deleteTimeWheel", "5");
                    case "after the storage" -> crashAt(a, false, "deleteTimeWheel", "5");
                    default -> new AtomicBoolean(true);
                };
        assertEquals(List.of("5"), a.admin().shrink(1));
        if (step.equals("deleting")) {
            cluster.until(
                    Cluster.LIMIT,
                    wheels -> wheels.get("5").lifecycle() == TimeWheelLifecycle.DELETING);
        }
        Waiting.until(DELETED, crashed::get, () -> "" + cluster.wheels());
        if (step.equals("retiring") || step.equals("deleting")) {
            a.crash();
        }
        Node b = cluster.start("b");
        cluster.untilActive(4, DELETED);
        Waiting.until(
                Duration.ofSeconds(70),
                () -> cluster.storage.loadMeta().timeWheels().size() == 4,
                () -> "the storage has " + cluster.storage.loadMeta());
        cluster.check();
        assertEquals(6, cluster.nextNumber());
        assertEquals(2, cluster.ring().version());
        assertTrue(b.refusals() <= 1, "was tried again and again");
    }

    private AtomicBoolean crashAtClosing(Node node, boolean before) {
        AtomicBoolean crashed = new AtomicBoolean();
        BiConsumer<String, String> hook =
                (name, wheel) -> {
                    boolean reached =
                            before
                                    ? name.equals("takeOver")
                                    : name.equals("takeOver")
                                            && cluster.storage.currentEpoch(wheel)
                                                    == StoragePlugin.CLOSED_EPOCH;
                    if (reached && crashed.compareAndSet(false, true)) {
                        node.crash();
                    }
                };
        if (before) {
            node.before = hook;
        } else {
            node.after = hook;
        }
        return crashed;
    }

    /** Time wheel 5 was deleted after the backup, so that nobody can take it over. */
    @Test
    void anOldBackupDoesNotBringADeletedTimeWheelBack() {
        cluster.prepare(5);
        Node a = cluster.start("a");
        cluster.untilActive(5, Cluster.LIMIT);
        a.close();
        cluster.storage.takeOver("5", StoragePlugin.CLOSED_EPOCH);
        cluster.storage.deleteTimeWheel("5");
        Node b = cluster.start("b");
        cluster.until(Cluster.LIMIT, wheels -> !wheels.containsKey("5"));
        cluster.untilActive(4, Cluster.LIMIT);
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.storage.loadMeta().timeWheels().size() == 4,
                () -> "" + cluster.storage.loadMeta());
        assertEquals(Set.of("1", "2", "3", "4"), Set.copyOf(cluster.ring().twIds()));
        assertEquals(6, cluster.nextNumber());
        assertEquals(0, b.refusals());
        cluster.check();
    }

    /**
     * Time wheel 9 is closed for good, but its Leader fails before it is deleted. The next
     * Controller sees that at once, or only the next Leader does.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aClosedTimeWheelIsNotPassedAround(boolean known) throws Exception {
        cluster.prepare(9);
        Node a = cluster.start("a");
        cluster.untilActive(9, Cluster.LIMIT);
        Node b = cluster.start("b");
        for (int i = 1; i <= 8; i++) {
            cluster.create("" + i, 1, Duration.ofHours(1));
        }
        a.admin().shrink(2);
        cluster.until(
                Cluster.LIMIT,
                wheels -> wheels.get("9").lifecycle() == TimeWheelLifecycle.DELETING);
        long epoch = cluster.wheels().get("9").epoch();
        if (known) {
            cluster.storage.takeOver("9", StoragePlugin.CLOSED_EPOCH);
        } else {
            b.acquiring =
                    twId -> {
                        if (twId.equals("9")) {
                            cluster.storage.takeOver("9", StoragePlugin.CLOSED_EPOCH);
                        }
                    };
        }
        a.crash();
        cluster.until(
                DELETED,
                wheels -> {
                    TimeWheelRecord wheel = wheels.get("9");
                    long limit = known ? epoch : epoch + 1;
                    assertTrue(wheel == null || wheel.epoch() <= limit, () -> "" + wheel);
                    return wheel == null;
                });
        // The others may still name the former Leader when time wheel 9 is gone.
        cluster.until(
                Cluster.LIMIT,
                wheels -> Map.of("b", 8).equals(cluster.count(TimeWheelRecord::leader)));
        cluster.untilActive(8, Cluster.LIMIT);
        assertEquals(known ? 0 : 1, b.refusals());
        cluster.check();
    }
}
