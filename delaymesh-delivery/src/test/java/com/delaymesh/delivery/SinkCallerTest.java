// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.MessageState;
import java.io.IOException;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class SinkCallerTest {
    private static final byte[] PAYLOAD = {1, 2, 3};
    private static final MessageState STATE =
            new MessageState(
                    MessageRef.of("1", 1),
                    MessageStatus.DELIVERING,
                    "test",
                    "a",
                    null,
                    1,
                    2,
                    3,
                    null,
                    0,
                    null,
                    4,
                    "attempt",
                    1L,
                    5L,
                    null,
                    "submission");

    private static DeliveryResult call(SinkRegistry sinks) {
        return new SinkCaller(sinks)
                .deliver(new ClaimedMessage(STATE, "config", PAYLOAD), "delivery");
    }

    private static DeliveryResult deliver(Function<DeliveryRequest, DeliveryResult> behavior) {
        return call((sinkType, sinkConfig) ->
                new PreparedSink() {
                    @Override
                    public String destination() {
                        return "a";
                    }

                    @Override
                    public DeliveryResult deliver(DeliveryRequest request) {
                        return behavior.apply(request);
                    }
                });
    }

    /** Throws an exception that the caller does not have to expect. */
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> DeliveryResult sneak(Throwable failure) throws T {
        throw (T) failure;
    }

    @Test
    void passesTheMessage() {
        DeliveryResult expected = DeliveryResult.permanent("HTTP_400", "bad");
        DeliveryResult result =
                deliver(request -> {
                    assertEquals("1-1", request.messageId());
                    assertEquals(4, request.attempt());
                    assertEquals(2, request.deliverAt());
                    assertSame(PAYLOAD, request.payload());
                    assertEquals("delivery", request.traceParent());
                    return expected;
                });
        assertSame(expected, result);
    }

    @Test
    void failuresOfASinkCanBeRetriedAndDoNotRevealTheirMessage() {
        assertEquals(
                DeliveryResult.retryable("SINK_ERROR", "IllegalStateException"),
                deliver(request -> {
                    throw new IllegalStateException("secret");
                }));
        assertEquals(
                DeliveryResult.retryable("SINK_ERROR", "NoClassDefFoundError"),
                deliver(request -> {
                    throw new NoClassDefFoundError("secret");
                }));
        assertEquals(
                DeliveryResult.retryable("SINK_ERROR", "IOException"),
                deliver(request ->
                        SinkCallerTest.<RuntimeException>sneak(new IOException("secret"))));
        assertEquals(DeliveryResult.retryable("SINK_ERROR", "no result"), deliver(request -> null));
        assertEquals(
                DeliveryResult.retryable("SINK_ERROR", "no result"),
                deliver(request -> new DeliveryResult(null, "CODE", null)));
    }

    @Test
    void theResultCanBeRecordedAfterAnInterruption() {
        deliver(request -> {
            Thread.currentThread().interrupt();
            return DeliveryResult.success();
        });
        assertFalse(Thread.interrupted());
        call((type, config) -> {
            Thread.currentThread().interrupt();
            throw new InvalidConfigException("url is missing");
        });
        assertFalse(Thread.interrupted());
    }

    @Test
    void aSinkCannotBePrepared() {
        assertEquals(
                DeliveryResult.retryable("SINK_NOT_INSTALLED", null),
                call((type, config) -> {
                    throw new UnsupportedSinkException(type);
                }));
        assertEquals(
                DeliveryResult.permanent("INVALID_SINK_CONFIG", "url is missing"),
                call((type, config) -> {
                    throw new InvalidConfigException("url is missing");
                }));
        assertEquals(
                DeliveryResult.permanent("SINK_TARGET_NOT_ALLOWED", "not a public address"),
                call((type, config) -> {
                    throw new TargetNotAllowedException("not a public address");
                }));
        assertEquals(
                DeliveryResult.retryable("SINK_ERROR", "IllegalArgumentException"),
                call((type, config) -> {
                    throw new IllegalArgumentException("secret");
                }));
    }
}
