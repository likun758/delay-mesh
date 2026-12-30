// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Measures all requests to a dependency such as Redis, and logs when it fails and when it works
 * again. Whoever makes the requests has to log such failures at DEBUG at most, so that their number
 * does not grow with the number of requests.
 */
public final class DependencyObserver {

    private static final Logger LOG = LoggerFactory.getLogger(DependencyObserver.class);

    private final String dependency;
    private final Predicate<Throwable> isFailure;
    private final Predicate<Throwable> isAnswer;
    private final DelayMeshMetrics metrics;
    private final LongSupplier nanoTime;

    private final Outages outages = new Outages();

    /**
     * @param dependency its name in metrics and logs
     * @param isFailure tells whether an exception means that the dependency does not work
     * @param isAnswer tells whether an exception is an answer of the dependency, which therefore
     *     works. Exceptions that are neither say nothing about it, such as that of a closed store,
     *     and are not observed
     */
    public DependencyObserver(
            String dependency,
            Predicate<Throwable> isFailure,
            Predicate<Throwable> isAnswer,
            DelayMeshMetrics metrics) {
        this(dependency, isFailure, isAnswer, metrics, System::nanoTime);
    }

    DependencyObserver(
            String dependency,
            Predicate<Throwable> isFailure,
            Predicate<Throwable> isAnswer,
            DelayMeshMetrics metrics,
            LongSupplier nanoTime) {
        this.dependency = dependency;
        this.isFailure = isFailure;
        this.isAnswer = isAnswer;
        this.metrics = metrics;
        this.nanoTime = nanoTime;
    }

    /**
     * Returns an object that observes all calls of the methods of an interface, and behaves like
     * the given one otherwise. Several objects can be observed together.
     *
     * @param type the interface
     * @param without the names of the methods that are no requests
     */
    public <T> T observe(Class<T> type, T target, Set<String> without) {
        Map<Method, String> operations = new HashMap<>();
        for (Method method : type.getMethods()) {
            if (!Modifier.isStatic(method.getModifiers()) && !without.contains(method.getName())) {
                operations.put(method, operationOf(method));
            }
        }
        Object proxy =
                Proxy.newProxyInstance(
                        type.getClassLoader(),
                        new Class<?>[] {type},
                        (self, method, arguments) -> {
                            String operation = operations.get(method);
                            return operation == null
                                    ? invoke(target, method, arguments)
                                    : call(operation, target, method, arguments);
                        });
        return type.cast(proxy);
    }

    /** Converts {@code findState} to {@code find_state}. */
    private static String operationOf(Method method) {
        return method.getName().replaceAll("([A-Z])", "_$1").toLowerCase(Locale.ROOT);
    }

    private static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private Object call(String operation, Object target, Method method, Object[] arguments)
            throws Throwable {
        long start = nanoTime.getAsLong();
        Object result;
        try {
            result = invoke(target, method, arguments);
        } catch (Throwable e) {
            if (isFailure.test(e)) {
                failed(operation, start, e);
            } else if (isAnswer.test(e)) {
                succeeded(operation, start);
            }
            throw e;
        }
        succeeded(operation, start);
        return result;
    }

    private void succeeded(String operation, long start) {
        measure(operation, "success", start, nanoTime.getAsLong());
        if (outages.succeeded(start)) {
            logRecovery();
        }
    }

    private void failed(String operation, long start, Throwable failure) {
        long end = nanoTime.getAsLong();
        measure(operation, "failure", start, end);
        // An interrupted caller has given up, which says nothing about the dependency.
        if (!Thread.currentThread().isInterrupted()) {
            String error = failure.getClass().getName();
            outages.failed(end).ifPresent(before -> logFailure(operation, error, before));
        }
    }

    private void measure(String operation, String result, long start, long end) {
        metrics.dependencyCalled(dependency, operation, result, Duration.ofNanos(end - start));
    }

    private void logFailure(String operation, String error, long suppressed) {
        LOG.atWarn()
                .addKeyValue("event", "dependency.unavailable")
                .addKeyValue("dependency", dependency)
                .addKeyValue("operation", operation)
                .addKeyValue("error", error)
                .addKeyValue("suppressed", suppressed)
                .log("A request to {} has failed", dependency);
    }

    private void logRecovery() {
        LOG.atWarn()
                .addKeyValue("event", "dependency.recovered")
                .addKeyValue("dependency", dependency)
                .log("Requests to {} succeed again", dependency);
    }
}
