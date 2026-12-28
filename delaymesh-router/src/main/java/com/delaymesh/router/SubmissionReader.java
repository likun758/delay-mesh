// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.TargetNotAllowedException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;

/** Validates requests, as far as this does not depend on the protocol by which they arrive. */
final class SubmissionReader {
    private static final int MAX_CONFIG_BYTES = 16 * 1024;
    private static final long MIN_DELAY_SECONDS = 1;
    private static final long MAX_DELAY_SECONDS = Duration.ofDays(30).toSeconds();

    private final SinkRegistry sinks;
    private final Clock clock;

    SubmissionReader(SinkRegistry sinks, Clock clock) {
        this.sinks = sinks;
        this.clock = clock;
    }

    /**
     * Validates a request. A {@code deliver_at} out of range is not an error yet if there is an
     * idempotency key, because the request may repeat an earlier one.
     *
     * @throws DelayMeshException if the request is invalid
     * @throws com.delaymesh.common.UnsupportedSinkException if there is no such sink
     */
    Submission read(SubmitRequest request) {
        // Read only once, so that all values of the message fit together.
        long now = clock.millis();
        String destination;
        String sinkConfig;
        try {
            destination = sinks.prepare(request.sinkType(), request.sinkConfig()).destination();
            sinkConfig = CanonicalJson.of(request.sinkConfig());
        } catch (TargetNotAllowedException e) {
            throw new DelayMeshException(ErrorCode.SINK_TARGET_NOT_ALLOWED, e.getMessage());
        } catch (InvalidConfigException e) {
            throw invalidConfig(e.getMessage());
        }
        if (sinkConfig.getBytes(StandardCharsets.UTF_8).length > MAX_CONFIG_BYTES) {
            throw invalidConfig("sink_config must not be larger than 16 KB");
        }
        long deliverAt = deliverAt(request, now);
        boolean valid = isInRange(deliverAt, now);
        String key = request.idempotencyKey();
        if (!valid && key == null) {
            throw deliverAtOutOfRange();
        }
        return new Submission(
                now,
                deliverAt,
                valid,
                request.sinkType(),
                sinkConfig,
                destination,
                request.payload(),
                request.businessTag(),
                key == null ? null : Sha256.hex(key),
                key == null ? null : Fingerprint.of(request, sinkConfig),
                request.traceParent());
    }

    private static long deliverAt(SubmitRequest request, long now) {
        if (request.deliverAt() != null) {
            return request.deliverAt();
        }
        long delay = request.delaySeconds();
        if (delay < MIN_DELAY_SECONDS || delay > MAX_DELAY_SECONDS) {
            throw Errors.invalidDeliverAt("delay_seconds must be between 1 and 2592000");
        }
        return now + Duration.ofSeconds(delay).toMillis();
    }

    private static boolean isInRange(long deliverAt, long now) {
        return deliverAt >= now + Duration.ofSeconds(MIN_DELAY_SECONDS).toMillis()
                && deliverAt <= now + Duration.ofSeconds(MAX_DELAY_SECONDS).toMillis();
    }

    static DelayMeshException deliverAtOutOfRange() {
        return Errors.invalidDeliverAt("deliver_at must be between 1 second and 30 days from now");
    }

    private static DelayMeshException invalidConfig(String message) {
        return new DelayMeshException(ErrorCode.INVALID_SINK_CONFIG, message);
    }
}
