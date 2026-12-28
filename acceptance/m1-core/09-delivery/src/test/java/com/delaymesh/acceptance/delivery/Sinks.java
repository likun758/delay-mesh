// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.TargetNotAllowedException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * The configuration of a message is the name of its downstream, and a test decides what it does.
 */
final class Sinks implements SinkRegistry {
    static final String TYPE = "test";

    final List<DeliveryRequest> requests = new CopyOnWriteArrayList<>();
    final Map<String, Integer> most = new ConcurrentHashMap<>();
    final AtomicInteger mostTogether = new AtomicInteger();
    volatile Function<DeliveryRequest, DeliveryResult> behavior =
            request -> DeliveryResult.success();
    private final Map<String, Function<DeliveryRequest, DeliveryResult>> behaviors =
            new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> running = new ConcurrentHashMap<>();
    private final AtomicInteger together = new AtomicInteger();

    void behavior(String downstream, Function<DeliveryRequest, DeliveryResult> behavior) {
        behaviors.put(downstream, behavior);
    }

    long received(String prefix) {
        return requests.stream().filter(r -> r.messageId().startsWith(prefix)).count();
    }

    int running(String downstream) {
        return running.computeIfAbsent(downstream, d -> new AtomicInteger()).get();
    }

    @Override
    public PreparedSink prepare(String sinkType, String config) throws InvalidConfigException {
        if (!sinkType.equals(TYPE)) {
            throw new UnsupportedSinkException(sinkType);
        }
        switch (config) {
            case "invalid" -> throw new InvalidConfigException("url is wrong");
            case "forbidden" -> throw new TargetNotAllowedException("the target is forbidden");
            case "broken" -> throw new IllegalStateException("secret-Lm42");
            default -> {
                // Any other one is the name of a downstream.
            }
        }
        return new PreparedSink() {
            @Override
            public String destination() {
                return config;
            }

            @Override
            public DeliveryResult deliver(DeliveryRequest request) {
                return Sinks.this.deliver(config, request);
            }
        };
    }

    private DeliveryResult deliver(String downstream, DeliveryRequest request) {
        AtomicInteger here = running.computeIfAbsent(downstream, d -> new AtomicInteger());
        most.merge(downstream, here.incrementAndGet(), Math::max);
        mostTogether.accumulateAndGet(together.incrementAndGet(), Math::max);
        requests.add(request);
        try {
            return behaviors.getOrDefault(downstream, behavior).apply(request);
        } finally {
            here.decrementAndGet();
            together.decrementAndGet();
        }
    }
}
