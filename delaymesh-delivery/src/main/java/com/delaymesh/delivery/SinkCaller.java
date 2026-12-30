// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.MessageState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Calls the sink of a message. Whatever it does, there is a result. Thread-safe. */
final class SinkCaller {
    private static final Logger LOG = LoggerFactory.getLogger(SinkCaller.class);

    private final SinkRegistry sinks;

    SinkCaller(SinkRegistry sinks) {
        this.sinks = sinks;
    }

    /**
     * @param traceParent the trace context for the downstream, nullable
     */
    DeliveryResult deliver(ClaimedMessage message, String traceParent) {
        MessageState state = message.state();
        try {
            PreparedSink sink = sinks.prepare(state.sinkType(), message.sinkConfig());
            clearInterrupt();
            return call(sink, message, traceParent);
        } catch (UnsupportedSinkException e) {
            LOG.warn(
                    "Message {} cannot be delivered now: this node has no sink with the type {}",
                    state.ref().messageId(),
                    state.sinkType());
            return DeliveryResult.retryable("SINK_NOT_INSTALLED", null);
        } catch (TargetNotAllowedException e) {
            return DeliveryResult.permanent("SINK_TARGET_NOT_ALLOWED", e.getMessage());
        } catch (InvalidConfigException e) {
            return DeliveryResult.permanent("INVALID_SINK_CONFIG", e.getMessage());
        } catch (Throwable e) {
            // Also checked exceptions, which a sink in another language can throw.
            return sinkError(state, e);
        } finally {
            clearInterrupt();
        }
    }

    /**
     * A sink may leave its thread interrupted. The message has to be delivered and its result to be
     * recorded nevertheless.
     */
    private static void clearInterrupt() {
        Thread.interrupted();
    }

    private static DeliveryResult call(
            PreparedSink sink, ClaimedMessage message, String traceParent) {
        MessageState state = message.state();
        DeliveryRequest request =
                new DeliveryRequest(
                        state.ref().messageId(),
                        state.attempt(),
                        state.deliverAt(),
                        message.payload(),
                        traceParent);
        DeliveryResult result;
        try {
            result = sink.deliver(request);
        } catch (Throwable e) {
            return sinkError(state, e);
        }
        if (result == null || result.type() == null) {
            LOG.warn(
                    "Message {}: the sink {} has returned no result",
                    state.ref().messageId(),
                    state.sinkType());
            return DeliveryResult.retryable("SINK_ERROR", "no result");
        }
        return result;
    }

    /** Only uses the type of the failure, because its message may contain sensitive data. */
    private static DeliveryResult sinkError(MessageState state, Throwable failure) {
        String type = failure.getClass().getSimpleName();
        LOG.warn(
                "Message {}: the sink {} has thrown {}",
                state.ref().messageId(),
                state.sinkType(),
                type);
        LOG.debug("The exception of the sink", Failures.withoutMessage(failure));
        return DeliveryResult.retryable("SINK_ERROR", type);
    }
}
