// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import com.delaymesh.spi.TargetNotAllowedException;
import java.math.BigDecimal;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/** A sink of a plugin that fails on request. The nodes find it on the class path. */
public final class PickySink implements Sink<PickySink.Config> {
    /** The configuration of a message. */
    public record Config(String mode, Integer maxCount, String text, BigDecimal ratio)
            implements SinkConfig {}

    /** How many sinks of this process are open. */
    static final AtomicInteger OPEN = new AtomicInteger();

    private PluginContext context;

    @Override
    public String type() {
        return "picky-sink";
    }

    @Override
    public Class<Config> configType() {
        return Config.class;
    }

    @Override
    public void init(PluginContext context) {
        this.context = context;
        if (context.config().containsKey("fail")) {
            throw new IllegalArgumentException("fail is not allowed");
        }
        OPEN.incrementAndGet();
    }

    @Override
    public void validate(Config config) throws InvalidConfigException {
        switch (config.mode() == null ? "" : config.mode()) {
            case "forbidden" -> throw new TargetNotAllowedException("the target is forbidden");
            case "broken" -> throw new IllegalStateException("broken by " + config.text());
            case "settings" ->
                    throw new InvalidConfigException(
                            context.clusterName() + new TreeMap<>(context.config()));
            case "slow" -> Waiting.sleep(5_000);
            default -> {
                // Accepted.
            }
        }
    }

    @Override
    public String destination(Config config) {
        return "picky";
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, Config config) {
        throw new AssertionError("must not deliver");
    }

    @Override
    public void close() {
        OPEN.decrementAndGet();
    }
}
