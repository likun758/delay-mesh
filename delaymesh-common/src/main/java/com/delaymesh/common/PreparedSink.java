// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;

/** A sink together with a valid configuration. Thread-safe. */
public interface PreparedSink {
    /** Returns the downstream, see {@code Sink.destination()}. */
    String destination();

    /** Delivers a message, see {@code Sink.deliver()}. */
    DeliveryResult deliver(DeliveryRequest request);
}
