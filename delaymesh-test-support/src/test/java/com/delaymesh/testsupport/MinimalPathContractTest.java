// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.StoragePlugin;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** The contract test notices implementations that are wrong. */
class MinimalPathContractTest {

    @Test
    void aCorrectImplementationPasses() throws Exception {
        assertEquals(Set.of(), failures(() -> new MinimalPathContract() {}));
    }

    @Test
    void theResultDoesNotDependOnTheTimeOfDay() throws Exception {
        for (String start :
                List.of(
                        "2026-01-01T00:00:00Z",
                        "2026-01-01T10:59:59.999Z",
                        "2026-01-01T10:30:00.000999999Z")) {
            assertEquals(
                    Set.of(),
                    failures(() ->
                            new MinimalPathContract() {
                                @Override
                                protected Instant initialTime() {
                                    return Instant.parse(start);
                                }
                            }),
                    start);
        }
    }

    @Test
    void noticesTimeWheelsThatNeverTrigger() throws Exception {
        assertFailures(
                () ->
                        new MinimalPathContract() {
                            @Override
                            protected TimeWheelStage createTimeWheels(
                                    StoragePlugin storage, DueMessageHandler handler, Clock clock) {
                                return new IdleTimeWheels(
                                        new SimpleTimeWheels(storage, handler, clock));
                            }
                        },
                "aMessageIsDeliveredWhenItIsDue",
                "aMessageBeyondTheHorizonIsLoadedLater",
                "aMessageThatIsDueWithoutALeaderIsDeliveredAfterTheTakeover");
    }

    @Test
    void noticesADeliveryWithoutAClaim() throws Exception {
        assertFailures(
                () ->
                        new MinimalPathContract() {
                            private final UnconditionalClaims claims = new UnconditionalClaims();

                            @Override
                            protected StoragePlugin createStorage() {
                                return claims.recordingCreate(super.createStorage());
                            }

                            @Override
                            protected DeliveryStage createDelivery(
                                    StoragePlugin storage,
                                    SinkRegistry sinks,
                                    TimeWheelRegistry timeWheels,
                                    Clock clock) {
                                return super.createDelivery(
                                        claims.ignoringRejections(storage),
                                        sinks,
                                        timeWheels,
                                        clock);
                            }
                        },
                "aCancelledMessageIsNotDelivered",
                "aMessageThatIsTriggeredAgainIsDeliveredOnce");
    }

    @Test
    void noticesADeliveryThatIgnoresALostResult() throws Exception {
        assertFailures(
                () ->
                        new MinimalPathContract() {
                            @Override
                            protected DeliveryStage createDelivery(
                                    StoragePlugin storage,
                                    SinkRegistry sinks,
                                    TimeWheelRegistry timeWheels,
                                    Clock clock) {
                                // Nothing is written, but the delivery takes it for a success.
                                StoragePlugin losesResults =
                                        intercept(
                                                storage,
                                                (method, args) ->
                                                        method.getName().equals("complete")
                                                                ? true
                                                                : call(storage, method, args));
                                return super.createDelivery(losesResults, sinks, timeWheels, clock);
                            }
                        },
                "aMessageIsDeliveredWhenItIsDue",
                "aFailedDeliveryIsRetriedUntilItSucceeds",
                "aPermanentFailureIsNotRetried",
                "aMessageFailsAfterTheLastRetry");
    }

    private static void assertFailures(
            Supplier<MinimalPathContract> implementation, String... expected) throws Exception {
        Set<String> failures = failures(implementation);
        assertTrue(failures.containsAll(List.of(expected)), () -> "only noticed by " + failures);
    }

    /** Runs all tests of the contract like JUnit does, and returns the names of the failed ones. */
    private static Set<String> failures(Supplier<MinimalPathContract> implementation)
            throws Exception {
        List<Method> tests =
                Arrays.stream(MinimalPathContract.class.getDeclaredMethods())
                        .filter(method -> method.isAnnotationPresent(Test.class))
                        .toList();
        assertTrue(tests.size() >= 8, "a scenario is missing");
        Set<String> failures = new TreeSet<>();
        for (Method test : tests) {
            MinimalPathContract contract = implementation.get();
            contract.openStages();
            try {
                test.invoke(contract);
            } catch (InvocationTargetException e) {
                // Anything but a failed assertion is a mistake in this test.
                if (!(e.getCause() instanceof AssertionError)) {
                    throw e;
                }
                failures.add(test.getName());
            } finally {
                contract.closeStages();
            }
        }
        return failures;
    }

    private interface Interceptor {
        Object invoke(Method method, Object[] args) throws Throwable;
    }

    private static StoragePlugin intercept(StoragePlugin storage, Interceptor interceptor) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        storage.getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, args) -> interceptor.invoke(method, args));
    }

    private static Object call(StoragePlugin storage, Method method, Object[] args)
            throws Throwable {
        try {
            return method.invoke(storage, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** Never runs the time wheels. */
    private record IdleTimeWheels(TimeWheelStage timeWheels) implements TimeWheelStage {
        @Override
        public TimeWheelRegistry registry() {
            return timeWheels.registry();
        }

        @Override
        public LeadershipListener listener() {
            return timeWheels.listener();
        }

        @Override
        public void runUntilIdle() {}

        @Override
        public void close() {
            timeWheels.close();
        }
    }

    /** Hands out the only message of a test even if the storage does not let it be claimed. */
    private static final class UnconditionalClaims {
        private CreateCommand created;

        private StoragePlugin recordingCreate(StoragePlugin storage) {
            return intercept(
                    storage,
                    (method, args) -> {
                        if (method.getName().equals("create")) {
                            created = (CreateCommand) args[0];
                        }
                        return call(storage, method, args);
                    });
        }

        private StoragePlugin ignoringRejections(StoragePlugin storage) {
            return intercept(
                    storage,
                    (method, args) ->
                            method.getName().equals("claim")
                                    ? storage.claim(
                                                    (MessageRef) args[0],
                                                    (DeliveryLease) args[1],
                                                    (long) args[2])
                                            .or(() -> unclaimed(storage))
                                    : call(storage, method, args));
        }

        private Optional<ClaimedMessage> unclaimed(StoragePlugin storage) {
            return storage.findState(created.ref())
                    .map(state ->
                            new ClaimedMessage(state, created.sinkConfig(), created.payload()));
        }
    }
}
