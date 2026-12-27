// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/**
 * Delivers messages to one kind of target, such as HTTP.
 *
 * <p>DelayMesh calls {@link #init} once before {@link #validate}, {@link #destination} and {@link
 * #deliver}, and {@link #close} once at the end. The three methods in between are called by many
 * threads at the same time, so implementations must be thread-safe.
 *
 * @param <C> the type of the configuration
 */
public interface Sink<C extends SinkConfig> extends AutoCloseable {
    /**
     * Returns the {@code sink_type} that requests use to select this sink: 1 to 32 lowercase
     * letters, digits and hyphens. It never changes.
     */
    String type();

    /** Returns the type that {@code sink_config} is converted to. */
    Class<C> configType();

    /** Prepares the sink. Throws a runtime exception if a setting is missing or invalid. */
    void init(PluginContext context);

    /**
     * Checks a configuration without accessing the network.
     *
     * @throws TargetNotAllowedException if the target is outside of the allowed range
     * @throws InvalidConfigException if the configuration is invalid for another reason
     */
    void validate(C config) throws InvalidConfigException;

    /**
     * Returns the downstream that a valid configuration points to. Messages with the same
     * destination share a queue and a concurrency limit. It contains neither passwords nor paths.
     */
    String destination(C config);

    /**
     * Delivers a message once, using a valid configuration.
     *
     * <p>It returns failures of the downstream as a result instead of throwing them. An unexpected
     * exception is treated as a failure that can be retried. The same message may be delivered more
     * than once.
     */
    DeliveryResult deliver(DeliveryRequest request, C config);

    /** Releases all resources. The sink is not used afterwards. */
    @Override
    void close();
}
