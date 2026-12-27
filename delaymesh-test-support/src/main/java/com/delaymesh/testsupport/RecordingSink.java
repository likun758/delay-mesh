// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import java.util.ArrayList;
import java.util.List;

/**
 * Records the requests it receives and returns what the configuration of the message asks for.
 *
 * <p>The result depends on the attempt and the configuration only, not on earlier requests, so it
 * stays the same after a restart.
 */
public final class RecordingSink implements Sink<RecordingSinkConfig> {
    private static final int MAX_RESPONSE_MILLIS = 30_000;

    private final List<DeliveryRequest> requests = new ArrayList<>();

    public RecordingSink() {}

    /** Returns a copy of all requests in the order in which they arrived. */
    public List<DeliveryRequest> requests() {
        synchronized (requests) {
            return List.copyOf(requests);
        }
    }

    @Override
    public String type() {
        return "test";
    }

    @Override
    public Class<RecordingSinkConfig> configType() {
        return RecordingSinkConfig.class;
    }

    @Override
    public void init(PluginContext context) {}

    @Override
    public void validate(RecordingSinkConfig config) throws InvalidConfigException {
        if (config.destination() == null || config.destination().isBlank()) {
            throw new InvalidConfigException("destination is required");
        }
        if (orZero(config.failTimes()) < 0) {
            throw new InvalidConfigException("failTimes must not be negative");
        }
        int responseMillis = orZero(config.responseMillis());
        if (responseMillis < 0 || responseMillis > MAX_RESPONSE_MILLIS) {
            throw new InvalidConfigException(
                    "responseMillis must be between 0 and " + MAX_RESPONSE_MILLIS);
        }
    }

    @Override
    public String destination(RecordingSinkConfig config) {
        return config.destination();
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, RecordingSinkConfig config) {
        synchronized (requests) {
            requests.add(request);
        }
        respondAfter(orZero(config.responseMillis()));
        if (Boolean.TRUE.equals(config.permanentFailure())) {
            return DeliveryResult.permanent("TEST_PERMANENT", "permanent failure");
        }
        if (request.attempt() <= orZero(config.failTimes())) {
            return DeliveryResult.retryable("TEST_RETRYABLE", "retryable failure");
        }
        return DeliveryResult.success();
    }

    @Override
    public void close() {}

    private static void respondAfter(int millis) {
        if (millis == 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // Someone is shutting down: respond at once and let the caller see the interrupt.
            Thread.currentThread().interrupt();
        }
    }

    private static int orZero(Integer value) {
        return value == null ? 0 : value;
    }
}
