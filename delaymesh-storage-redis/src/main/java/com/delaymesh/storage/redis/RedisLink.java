// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.api.StatefulConnection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes commands, and finds out for each failure whether the command may have been executed.
 *
 * <p>The connections are opened in the background until that succeeds. Afterwards Lettuce restores
 * them.
 */
final class RedisLink {
    private static final Logger log = LoggerFactory.getLogger(RedisLink.class);

    /** Leaves time to release everything within the 5 seconds that the start may take. */
    private static final Duration START_LIMIT = Duration.ofSeconds(4);

    /** A large scan can be slow even if its connection works. */
    private static final int SCAN_TIMEOUTS = 2;

    private static final long CLOSE_LIMIT_MILLIS = 1_000;

    private final RedisConnector connector;
    private final ServerCheck check = new ServerCheck();
    private final ConnectionResetter resetter = new ConnectionResetter();
    private final ReconnectDelay reconnectDelay = new ReconnectDelay();
    private final ScheduledThreadPoolExecutor executor;

    /** Null while there is no connection that has passed the check. */
    private volatile RedisSession session;

    /** Why there is no session. */
    private volatile RuntimeException lastFailure;

    // Only used by the thread of the executor.
    private int failedAttempts;

    RedisLink(RedisConnector connector) {
        this.connector = connector;
        executor =
                new ScheduledThreadPoolExecutor(
                        1,
                        Thread.ofPlatform().name("delaymesh-redis-connect").daemon().factory(),
                        // After closing, nothing has to be connected any more.
                        new ThreadPoolExecutor.DiscardPolicy());
    }

    /**
     * Connects, and continues in the background if Redis cannot be reached now.
     *
     * @throws IllegalStateException if the version of Redis is not supported
     */
    void start() {
        Future<?> firstAttempt = executor.submit(this::connect);
        try {
            firstAttempt.get(START_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            log.debug("Redis has not answered yet, still trying in the background");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause().getMessage(), e.getCause());
        }
    }

    /** Fails only if trying again is useless. */
    private void connect() {
        RedisSession opened = null;
        try {
            opened = connector.connect();
            check.run(opened.masters());
            session = opened;
            if (failedAttempts > 0) {
                log.debug("Connected to Redis after {} failed attempts", failedAttempts);
            }
            failedAttempts = 0;
        } catch (UnsupportedRedisException e) {
            log.error("Redis is not used: {}", e.getMessage());
            opened.close();
            lastFailure = e;
            throw e;
        } catch (RuntimeException e) {
            if (opened != null) {
                opened.close();
            }
            lastFailure = e;
            failedAttempts++;
            if (opened != null && failedAttempts == 1 && !executor.isShutdown()) {
                // Redis can be reached, and this may be over at once. The start still waits.
                log.debug("The check of the new connection to Redis has failed, trying again", e);
                connect();
                return;
            }
            if (failedAttempts == 1 && !executor.isShutdown()) {
                log.debug("Cannot connect to Redis, trying again in the background", e);
            }
            connectAfter(reconnectDelay.createDelay(failedAttempts));
        }
    }

    private void connectAfter(Duration delay) {
        executor.schedule(this::connect, delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Reads one value. Always fails with {@link StorageUnavailableException}. */
    <T> T read(RedisRequest<T> request) {
        RedisSession current = session();
        return readAll(current, current.main(), List.of(request), 1).getFirst();
    }

    /** Reads values that may be many, in one round trip and without holding up other operations. */
    <T> List<T> scan(List<RedisRequest<T>> requests) {
        RedisSession current = session();
        return readMany(current, current.scan(), requests);
    }

    /** Like {@link #scan}, for the queries of administrators. */
    <T> List<T> query(List<RedisRequest<T>> requests) {
        RedisSession current = session();
        return readMany(current, current.queries(), requests);
    }

    private <T> List<T> readMany(
            RedisSession current,
            StatefulConnection<String, String> connection,
            List<RedisRequest<T>> requests) {
        List<T> results = readAll(current, connection, requests, SCAN_TIMEOUTS);
        if (!requests.isEmpty()) {
            resetter.onAnswer(connection, requests.getFirst());
        }
        return results;
    }

    /** The keys and the values for one run of a script. */
    record ScriptCall(List<String> keys, List<String> values) {}

    /**
     * Runs a script several times in one round trip, on the connection for queries. The calls can
     * have keys in different slots. If this fails, some of them may have been executed.
     *
     * @param readOnly whether the script changes nothing
     */
    List<ScriptReply> runQueries(RedisScript script, List<ScriptCall> calls, boolean readOnly) {
        RedisSession current = session();
        return runMany(current, current.queries(), script, calls, readOnly);
    }

    /**
     * Runs a script that takes longer than others, without holding up their connection. If this
     * fails, it may have been executed.
     */
    ScriptReply runScan(RedisScript script, ScriptCall call) {
        RedisSession current = session();
        return runMany(current, current.scan(), script, List.of(call), false).getFirst();
    }

    private List<ScriptReply> runMany(
            RedisSession current,
            StatefulConnection<String, String> connection,
            RedisScript script,
            List<ScriptCall> calls,
            boolean readOnly) {
        List<RedisRequest<List<Object>>> requests =
                calls.stream()
                        .map(call -> RedisRequest.evalsha(script, call.keys(), call.values()))
                        .toList();
        dispatch(connection, requests);
        long deadline = deadline();
        List<ScriptReply> replies = new ArrayList<>(calls.size());
        for (int i = 0; i < calls.size(); i++) {
            RedisRequest<List<Object>> request = requests.get(i);
            try {
                replies.add(awaitOrLoad(connection, script, calls.get(i), request, deadline));
            } catch (InterruptedException | ExecutionException | TimeoutException e) {
                requests.forEach(RedisRequest::cancel);
                if (e instanceof TimeoutException) {
                    resetter.onTimeout(connection, request, SCAN_TIMEOUTS);
                }
                throw failure(current, request, e, readOnly);
            }
        }
        if (!requests.isEmpty()) {
            resetter.onAnswer(connection, requests.getFirst());
        }
        return replies;
    }

    private static ScriptReply awaitOrLoad(
            StatefulConnection<String, String> connection,
            RedisScript script,
            ScriptCall call,
            RedisRequest<List<Object>> request,
            long deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            return new ScriptReply(await(request, deadline));
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof RedisNoScriptException)) {
                throw e;
            }
            RedisRequest<List<Object>> withText =
                    RedisRequest.eval(script, call.keys(), call.values());
            dispatch(connection, List.of(withText));
            return new ScriptReply(await(withText, deadline));
        }
    }

    /** Executes a command that changes something. */
    <T> T write(RedisRequest<T> request) {
        RedisSession current = session();
        dispatch(current.main(), List.of(request));
        try {
            return await(request, deadline());
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw writeFailure(current, request, e);
        }
    }

    /** Runs a script. */
    ScriptReply run(RedisScript script, List<String> keys, List<String> values) {
        RedisSession current = session();
        RedisRequest<List<Object>> request = RedisRequest.evalsha(script, keys, values);
        dispatch(current.main(), List.of(request));
        try {
            return new ScriptReply(await(request, deadline()));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RedisNoScriptException) {
                // It has certainly not been executed. Redis has restarted, or is another server.
                return new ScriptReply(write(RedisRequest.eval(script, keys, values)));
            }
            throw writeFailure(current, request, e);
        } catch (InterruptedException | TimeoutException e) {
            throw writeFailure(current, request, e);
        }
    }

    private StorageException writeFailure(
            RedisSession current, RedisRequest<?> request, Exception e) {
        if (e instanceof TimeoutException) {
            resetter.onTimeout(current.main(), request, 1);
        }
        return failure(current, request, e, false);
    }

    private RedisSession session() {
        RedisSession current = session;
        if (current == null) {
            throw new StorageUnavailableException("Redis is not connected", lastFailure);
        }
        return current;
    }

    private <T> List<T> readAll(
            RedisSession current,
            StatefulConnection<String, String> connection,
            List<RedisRequest<T>> requests,
            int allowedTimeouts) {
        dispatch(connection, requests);
        long deadline = deadline();
        List<T> results = new ArrayList<>(requests.size());
        for (RedisRequest<T> request : requests) {
            try {
                results.add(await(request, deadline));
            } catch (InterruptedException | ExecutionException | TimeoutException e) {
                requests.forEach(RedisRequest::cancel);
                if (e instanceof TimeoutException) {
                    resetter.onTimeout(connection, request, allowedTimeouts);
                }
                throw failure(current, request, e, true);
            }
        }
        return results;
    }

    private static <T> void dispatch(
            StatefulConnection<String, String> connection, List<RedisRequest<T>> requests) {
        try {
            if (requests.size() == 1) {
                connection.dispatch(requests.getFirst());
            } else {
                connection.dispatch(requests);
            }
        } catch (RuntimeException e) {
            // Reported to the caller when it waits for the result.
            requests.forEach(request -> request.completeExceptionally(e));
        }
    }

    private static long deadline() {
        return System.nanoTime() + RedisConnector.TIMEOUT.toNanos();
    }

    private static <T> T await(RedisRequest<T> request, long deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        return request.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
    }

    /**
     * Converts a failure. Only what is certain is reported as not executed.
     *
     * @param harmless whether the command only reads, so that nothing has changed in any case
     */
    private StorageException failure(
            RedisSession current, RedisRequest<?> request, Exception e, boolean harmless) {
        request.cancel();
        String title = request.title();
        Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
        if (cause instanceof RedisCommandExecutionException) {
            ErrorReply error = ErrorReply.parse(cause.getMessage());
            if (error.code().equals("READONLY")) {
                // Those that only read would return old data.
                resetter.onReplica(current.main(), request);
                resetter.onReplica(current.scan(), request);
                resetter.onReplica(current.queries(), request);
            }
            // Without the cause: its message could contain arguments of the command.
            return newException(
                    harmless || !error.executed(),
                    title + ": Redis has replied " + error.code(),
                    null);
        }
        if (cause instanceof TimeoutException) {
            return newException(harmless, title + ": Redis has not answered in time", null);
        }
        if (cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            // It may still be written now.
            return newException(harmless, title + ": interrupted while waiting", null);
        }
        return newException(
                harmless || !request.isWritten(), title + ": the connection has failed", cause);
    }

    private static StorageException newException(
            boolean notExecuted, String message, Throwable cause) {
        return notExecuted
                ? new StorageUnavailableException(message, cause)
                : new StorageTimeoutException(message, cause);
    }

    /** Can be repeated. Operations fail afterwards. */
    void close() {
        executor.shutdownNow();
        boolean interrupted = false;
        try {
            executor.awaitTermination(CLOSE_LIMIT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            interrupted = true;
        }
        session = null;
        connector.close();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
