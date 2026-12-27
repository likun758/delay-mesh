// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.etcd.jetcd.api.Event;
import io.etcd.jetcd.api.KeyValue;
import io.etcd.jetcd.api.WatchResponse;
import io.grpc.Status;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** How a watch passes on what jetcd reports. The watches are not connected. */
class EtcdWatchTest {
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(1);
    private final CompletableFuture<EtcdWatch> closed = new CompletableFuture<>();

    @AfterEach
    void stopTimer() {
        timer.shutdownNow();
    }

    private EtcdWatch watch(WatchHandler handler) {
        return new EtcdWatch("/c/", 1, handler, timer, closed::complete);
    }

    private static Event event(Event.EventType type, String key, long revision) {
        KeyValue entry =
                KeyValue.newBuilder()
                        .setKey(ByteString.copyFromUtf8("/c/" + key))
                        .setValue(ByteString.copyFromUtf8("1"))
                        .setCreateRevision(revision)
                        .setModRevision(revision)
                        .build();
        return Event.newBuilder().setType(type).setKv(entry).build();
    }

    private static void send(EtcdWatch watch, List<Event> events) {
        watch.onNext(
                new io.etcd.jetcd.watch.WatchResponse(
                        WatchResponse.newBuilder().addAllEvents(events).build()));
    }

    private static RecordingWatchHandler.Call put(String key, long revision) {
        return new RecordingWatchHandler.Call(
                revision, List.of(new EtcdEntry(key, "1", revision, revision)), List.of());
    }

    @Test
    void separatesTheRevisionsOfOneResponse() throws Exception {
        RecordingWatchHandler handler = new RecordingWatchHandler();
        send(
                watch(handler),
                List.of(
                        event(Event.EventType.PUT, "a", 5),
                        event(Event.EventType.DELETE, "b", 5),
                        event(Event.EventType.PUT, "c", 7)));
        assertEquals(
                new RecordingWatchHandler.Call(
                        5, List.of(new EtcdEntry("a", "1", 5, 5)), List.of("b")),
                handler.next());
        assertEquals(put("c", 7), handler.next());
    }

    @Test
    void endsOnceWithTheFirstError() throws Exception {
        RecordingWatchHandler handler = new RecordingWatchHandler();
        EtcdWatch watch = watch(handler);
        watch.onError(Status.UNAVAILABLE.asRuntimeException());
        send(watch, List.of(event(Event.EventType.PUT, "a", 5)));
        watch.onError(Status.UNAVAILABLE.asRuntimeException());
        watch.onCompleted();
        assertEquals(RecordingWatchHandler.Call.END, handler.next());
        assertEquals(watch, closed.get(5, TimeUnit.SECONDS));
        watch.close();
        assertTrue(handler.calls.isEmpty());
    }

    @Test
    void endsIfTooManyChangesAreWaiting() throws Exception {
        CountDownLatch called = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingWatchHandler slow =
                new RecordingWatchHandler() {
                    @Override
                    public void onChanges(
                            long revision, List<EtcdEntry> puts, List<String> deletes) {
                        super.onChanges(revision, puts, deletes);
                        called.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                };
        EtcdWatch watch = watch(slow);
        send(watch, List.of(event(Event.EventType.PUT, "a", 1)));
        assertTrue(called.await(5, TimeUnit.SECONDS));
        for (int i = 0; i <= EtcdLimits.MAX_WAITING_CHANGES; i++) {
            send(watch, List.of(event(Event.EventType.PUT, "a", 2 + i)));
        }
        release.countDown();
        assertEquals(put("a", 1), slow.next());
        assertEquals(RecordingWatchHandler.Call.END, slow.next());
    }

    @Test
    void endsIfTheHandlerFails() throws Exception {
        RecordingWatchHandler broken =
                new RecordingWatchHandler() {
                    @Override
                    public void onChanges(
                            long revision, List<EtcdEntry> puts, List<String> deletes) {
                        throw new AssertionError("a broken handler");
                    }
                };
        send(
                watch(broken),
                List.of(event(Event.EventType.PUT, "a", 5), event(Event.EventType.PUT, "a", 6)));
        assertEquals(RecordingWatchHandler.Call.END, broken.next());
        closed.get(5, TimeUnit.SECONDS);
        assertTrue(broken.calls.isEmpty());
    }
}
