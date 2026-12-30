// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.DeliveryResult;

/** There is no producer, for a reason that is known already. */
final class SendFailedException extends RuntimeException {
    private final transient DeliveryResult result;

    SendFailedException(DeliveryResult result) {
        this.result = result;
    }

    DeliveryResult result() {
        return result;
    }
}
