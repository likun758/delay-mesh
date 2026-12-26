// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import com.delaymesh.testsupport.StoragePluginContract;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

/** Checks 5 and 7: the storage contract accepts a correct storage and finds faulty ones. */
class StorageContractTest {

    /** The kinds of scenarios in section 7 of the spec. */
    private static final int KINDS_OF_SCENARIOS = 13;

    private static final Duration TOLERANCE = Duration.ofSeconds(1);

    private static Supplier<StoragePlugin> storage;
    private static int created;
    private static int initialized;
    private static int closed;
    private static int expiries;
    private static final Set<String> CLUSTERS = new HashSet<>();

    /** Not a test of its own: {@link #run} runs it for each storage. */
    static class Subject extends StoragePluginContract {

        private Instant latestExpiry;

        @Override
        protected StoragePlugin createPlugin() {
            created++;
            return storage.get();
        }

        @Override
        protected Map<String, String> config() {
            return Map.of("nodes", "example:6379");
        }

        @Override
        protected Instant expiryTestStart(Duration lifetime) {
            // Not the current time, like in a storage where data expires in real time.
            Instant start = Instant.now().minus(lifetime).plusSeconds(2);
            latestExpiry = start.plus(lifetime);
            return start;
        }

        @Override
        protected void awaitExpiry(MutableClock clock, Instant expiresAt) {
            expiries++;
            assertTrue(latestExpiry != null, "expiryTestStart was not used");
            assertTrue(
                    !expiresAt.isAfter(latestExpiry.plus(TOLERANCE)),
                    "waits longer than the lifetime passed to expiryTestStart");
            super.awaitExpiry(clock, expiresAt);
        }
    }

    /** Checks how the contract uses the storage. */
    private static final class ObservedStorage extends DelegatingStorage {
        @Override
        public void init(PluginContext context) {
            initialized++;
            assertTrue(CLUSTERS.add(context.clusterName()), "the cluster name is used twice");
            assertEquals("example:6379", context.config().get("nodes"));
            super.init(context);
        }

        @Override
        public void close() {
            closed++;
            super.close();
        }
    }

    private static TestExecutionSummary run(Supplier<StoragePlugin> subject) {
        storage = subject;
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        LauncherFactory.create()
                .execute(
                        LauncherDiscoveryRequestBuilder.request()
                                .selectors(selectClass(Subject.class))
                                .build(),
                        listener);
        return listener.getSummary();
    }

    @Test
    void acceptsACorrectStorage() {
        created = 0;
        TestExecutionSummary summary = run(ObservedStorage::new);
        StringWriter failures = new StringWriter();
        summary.printFailuresTo(new PrintWriter(failures, true));
        assertEquals(0, summary.getTotalFailureCount(), failures::toString);
        long tests = summary.getTestsSucceededCount();
        assertAll(
                () -> assertEquals(tests, summary.getTestsFoundCount(), "tests that did not run"),
                () -> assertTrue(tests >= KINDS_OF_SCENARIOS, () -> "only " + tests + " tests"),
                () -> assertEquals(tests, created, "storages created"),
                () -> assertEquals(tests, initialized, "storages initialized"),
                () -> assertEquals(tests, closed, "storages closed"),
                () -> assertTrue(expiries > 0, "awaitExpiry was not used"));
    }

    @TestFactory
    Stream<DynamicTest> findsFaultyStorages() {
        return FaultyStorages.all().entrySet().stream()
                .map(faulty ->
                        DynamicTest.dynamicTest(
                                faulty.getKey(),
                                () ->
                                        assertTrue(
                                                run(faulty.getValue()).getTestsFailedCount() > 0,
                                                "no test of the contract has failed")));
    }
}
