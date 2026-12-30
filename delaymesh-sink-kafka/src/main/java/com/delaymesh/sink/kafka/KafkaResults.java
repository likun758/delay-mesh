// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.TargetNotAllowedException;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;

/**
 * The results of deliveries. Their summaries are fixed texts, because exceptions of Kafka contain
 * servers and topics.
 */
final class KafkaResults {
    static final DeliveryResult TIMEOUT =
            DeliveryResult.retryable("KAFKA_TIMEOUT", "there was no confirmation in time");
    static final DeliveryResult UNAVAILABLE =
            DeliveryResult.retryable("KAFKA_UNAVAILABLE", "the cluster is not available");
    static final DeliveryResult BUSY =
            DeliveryResult.retryable("KAFKA_BUSY", "too many messages or clusters at a time");
    static final DeliveryResult AUTH_FAILED =
            DeliveryResult.permanent("KAFKA_AUTH_FAILED", "the cluster has refused the access");
    static final DeliveryResult INVALID_RECORD =
            DeliveryResult.permanent(
                    "KAFKA_INVALID_RECORD", "the record is too large, or its topic is not valid");
    static final DeliveryResult ERROR =
            DeliveryResult.retryable("KAFKA_ERROR", "unexpected error, see the log of the node");

    private KafkaResults() {}

    /** The first exception in the chain of causes that is known decides. */
    static DeliveryResult of(Throwable failure) {
        for (Throwable e = failure; e != null; e = e.getCause()) {
            DeliveryResult result = ofSingle(e);
            if (result != null) {
                return result;
            }
        }
        return ERROR;
    }

    private static DeliveryResult ofSingle(Throwable e) {
        if (e instanceof SendFailedException known) {
            return known.result();
        }
        // Before the next one, which includes it.
        if (e instanceof TimeoutException) {
            return TIMEOUT;
        }
        if (e instanceof RetriableException) {
            return UNAVAILABLE;
        }
        if (e instanceof AuthenticationException || e instanceof AuthorizationException) {
            return AUTH_FAILED;
        }
        if (e instanceof SerializationException
                || e instanceof RecordTooLargeException
                || e instanceof RecordBatchTooLargeException
                || e instanceof InvalidTopicException) {
            return INVALID_RECORD;
        }
        return null;
    }

    /**
     * Returns whether the producer cannot be used any more after a record has failed.
     *
     * <p>Errors that a cluster reports only concern the record, except for those that {@code
     * TransactionManager} of the client regards as fatal. Everything else comes from a client that
     * refuses all records, in most cases as a {@code KafkaException} without a more specific type.
     */
    static boolean breaksProducer(Throwable failure) {
        DeliveryResult result = of(failure);
        if (result == AUTH_FAILED) {
            return !(failure instanceof TopicAuthorizationException);
        }
        if (result != ERROR || isNeighbourOfInvalidRecord(failure)) {
            return false;
        }
        return !(failure instanceof ApiException)
                || failure instanceof UnsupportedVersionException
                || failure instanceof ProducerFencedException
                || failure instanceof InvalidPidMappingException;
    }

    /**
     * Returns whether the record is valid, but was sent together with one that is not. Only the
     * message of the exception tells. If it changes, a producer is replaced without need.
     */
    private static boolean isNeighbourOfInvalidRecord(Throwable failure) {
        return failure.getClass() == KafkaException.class
                && failure.getMessage() != null
                && failure.getMessage()
                        .startsWith("Failed to append record because it was part of a batch");
    }

    /** Returns the types of an exception and its causes, without their messages. */
    static List<String> typesOf(Throwable failure) {
        List<String> types = new ArrayList<>();
        for (Throwable e = failure; e != null; e = e.getCause()) {
            types.add(e.getClass().getName());
        }
        return types;
    }

    static DeliveryResult notAllowed(TargetNotAllowedException e) {
        return DeliveryResult.permanent("SINK_TARGET_NOT_ALLOWED", e.getMessage());
    }

    /** With the code that is also used if a configuration is refused before the delivery. */
    static DeliveryResult invalid(InvalidConfigException e) {
        return DeliveryResult.permanent("INVALID_SINK_CONFIG", e.getMessage());
    }
}
