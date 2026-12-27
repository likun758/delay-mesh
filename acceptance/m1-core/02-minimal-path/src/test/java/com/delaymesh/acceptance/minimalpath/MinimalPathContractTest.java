// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.DeliveryStage;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MinimalPathContract;
import com.delaymesh.testsupport.SimpleDelivery;
import com.delaymesh.testsupport.SimpleTimeWheels;
import com.delaymesh.testsupport.TimeWheelStage;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

/** Checks 1 to 3: the contract accepts correct stages, finds faulty ones, and is fast. */
class MinimalPathContractTest {

    /** The scenarios in section 7 of the spec. */
    private static final int SCENARIOS = 8;

    private static final Duration LIMIT = Duration.ofSeconds(10);

    private static FaultyTimeWheels.Fault timeWheelFault;

    /** Null for the default delivery. */
    private static OtherDelivery.Fault deliveryFault;

    private static final Set<String> CLUSTERS = new HashSet<>();
    private static final List<String> EVENTS = new ArrayList<>();

    /** Not a test of its own: {@link #run} runs it for each combination of stages. */
    static class Subject extends MinimalPathContract {

        private final Map<String, CreateCommand> created = new HashMap<>();

        @Override
        protected Map<String, String> config() {
            return Map.of("nodes", "example:6379");
        }

        @Override
        protected StoragePlugin createStorage() {
            StoragePlugin real = super.createStorage();
            assertInstanceOf(InMemoryStoragePlugin.class, real);
            return Storages.intercept(
                    real,
                    (method, arguments, call) -> {
                        switch (method) {
                            case "init" -> {
                                PluginContext context = (PluginContext) arguments[0];
                                assertTrue(
                                        CLUSTERS.add(context.clusterName()),
                                        "the cluster name is used twice");
                                assertEquals("example:6379", context.config().get("nodes"));
                                EVENTS.add("init storage");
                            }
                            case "create" -> {
                                CreateCommand command = (CreateCommand) arguments[0];
                                created.put(command.ref().messageId(), command);
                            }
                            case "close" -> EVENTS.add("close storage");
                            default -> {}
                        }
                        return call.proceed();
                    });
        }

        @Override
        protected TimeWheelStage createTimeWheels(
                StoragePlugin storage, DueMessageHandler handler, Clock clock) {
            if (timeWheelFault != null) {
                return new FaultyTimeWheels(storage, handler, clock, timeWheelFault);
            }
            TimeWheelStage real = super.createTimeWheels(storage, handler, clock);
            assertInstanceOf(SimpleTimeWheels.class, real);
            return observed(TimeWheelStage.class, real, "time wheels");
        }

        @Override
        protected DeliveryStage createDelivery(
                StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry wheels, Clock clock) {
            if (deliveryFault != null) {
                return new OtherDelivery(storage, sinks, wheels, clock, deliveryFault, created);
            }
            DeliveryStage real = super.createDelivery(storage, sinks, wheels, clock);
            assertInstanceOf(SimpleDelivery.class, real);
            return observed(DeliveryStage.class, real, "delivery");
        }

        private static <T> T observed(Class<T> type, T real, String name) {
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (proxy, method, arguments) -> {
                                if (method.getName().equals("close")) {
                                    EVENTS.add("close " + name);
                                }
                                Object result = method.invoke(real, arguments);
                                return method.getName().equals("listener")
                                        ? observedListener((LeadershipListener) result, name)
                                        : result;
                            }));
        }
    }

    private static LeadershipListener observedListener(LeadershipListener real, String name) {
        return new LeadershipListener() {
            @Override
            public void onAcquired(Leadership leadership, SwitchReason reason) {
                EVENTS.add("acquire " + name + " " + leadership.epoch() + " " + reason);
                real.onAcquired(leadership, reason);
            }

            @Override
            public void onLost(String twId, long epoch) {
                real.onLost(twId, epoch);
            }
        };
    }

    private static TestExecutionSummary run(
            FaultyTimeWheels.Fault timeWheels, OtherDelivery.Fault delivery) {
        timeWheelFault = timeWheels;
        deliveryFault = delivery;
        EVENTS.clear();
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        LauncherFactory.create()
                .execute(
                        LauncherDiscoveryRequestBuilder.request()
                                .selectors(selectClass(Subject.class))
                                .build(),
                        listener);
        return listener.getSummary();
    }

    private static void assertPasses(TestExecutionSummary summary) {
        StringWriter failures = new StringWriter();
        summary.printFailuresTo(new PrintWriter(failures, true));
        assertEquals(0, summary.getTotalFailureCount(), failures::toString);
        long tests = summary.getTestsSucceededCount();
        assertEquals(tests, summary.getTestsFoundCount(), "tests that did not run");
        assertTrue(tests >= SCENARIOS, () -> "only " + tests + " tests");
    }

    @Test
    void acceptsTheDefaultStagesQuicklyAndUsesThemInOrder() {
        TestExecutionSummary summary = run(null, null);
        assertPasses(summary);
        long millis = summary.getTimeFinished() - summary.getTimeStarted();
        assertTrue(millis < LIMIT.toMillis(), () -> "took " + millis + " ms");
        List<String> starts =
                List.of(
                        "init storage",
                        "acquire time wheels 1 FAILOVER",
                        "acquire delivery 1 FAILOVER");
        List<String> ends = List.of("close delivery", "close time wheels", "close storage");
        int tests = 0;
        for (int from = 0; from < EVENTS.size(); tests++) {
            int to = EVENTS.subList(from, EVENTS.size()).indexOf("close storage") + from + 1;
            List<String> events = EVENTS.subList(from, to);
            assertEquals(starts, events.subList(0, 3));
            assertEquals(ends, events.subList(events.size() - 3, events.size()));
            from = to;
        }
        assertEquals(summary.getTestsFoundCount(), tests);
    }

    /** The contract is also used for iteration 09, whose retries are at other times. */
    @Test
    void acceptsAnotherCorrectDelivery() {
        assertPasses(run(null, OtherDelivery.Fault.NONE));
    }

    @TestFactory
    Stream<DynamicTest> findsFaultyTimeWheels() {
        return Arrays.stream(FaultyTimeWheels.Fault.values())
                .map(fault ->
                        DynamicTest.dynamicTest(fault.name(), () -> assertFinds(run(fault, null))));
    }

    @TestFactory
    Stream<DynamicTest> findsFaultyDeliveries() {
        return Arrays.stream(OtherDelivery.Fault.values())
                .filter(fault -> fault != OtherDelivery.Fault.NONE)
                .map(fault ->
                        DynamicTest.dynamicTest(fault.name(), () -> assertFinds(run(null, fault))));
    }

    private static void assertFinds(TestExecutionSummary summary) {
        assertTrue(summary.getTestsFailedCount() > 0, "no test of the contract has failed");
    }
}
