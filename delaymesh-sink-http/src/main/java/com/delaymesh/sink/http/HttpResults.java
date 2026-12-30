// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.TargetNotAllowedException;

/**
 * The results of deliveries. Their summaries are fixed texts, because the URL, the headers, the
 * response and the messages of exceptions may be secret.
 */
final class HttpResults {
    static final DeliveryResult TIMEOUT =
            DeliveryResult.retryable("HTTP_TIMEOUT", "there was no response in time");
    static final DeliveryResult DNS_FAILED =
            DeliveryResult.retryable("HTTP_DNS_FAILED", "the name of the host was not found");
    static final DeliveryResult CONNECT_FAILED =
            DeliveryResult.retryable("HTTP_CONNECT_FAILED", "the connection was not established");
    static final DeliveryResult TLS_FAILED =
            DeliveryResult.retryable("HTTP_TLS_FAILED", "the TLS handshake has failed");
    static final DeliveryResult IO_ERROR =
            DeliveryResult.retryable(
                    "HTTP_IO_ERROR", "the connection was lost, or the response was not HTTP");

    private HttpResults() {}

    static DeliveryResult ofStatus(int status) {
        if (status >= 200 && status < 300) {
            return DeliveryResult.success();
        }
        String code = "HTTP_" + status;
        String summary = "the response had the status " + status;
        return status == 408 || status == 429 || status >= 500 && status < 600
                ? DeliveryResult.retryable(code, summary)
                : DeliveryResult.permanent(code, summary);
    }

    static DeliveryResult notAllowed(TargetNotAllowedException e) {
        return DeliveryResult.permanent("SINK_TARGET_NOT_ALLOWED", e.getMessage());
    }

    /** With the code that is also used if a configuration is refused before the delivery. */
    static DeliveryResult invalid(InvalidConfigException e) {
        return DeliveryResult.permanent("INVALID_SINK_CONFIG", e.getMessage());
    }
}
