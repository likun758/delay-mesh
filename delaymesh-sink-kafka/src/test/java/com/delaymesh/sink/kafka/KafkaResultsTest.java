// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.delaymesh.spi.DeliveryResult;
import java.util.List;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.jupiter.api.Test;

class KafkaResultsTest {
    private static void assertResult(
            DeliveryResult expected, boolean breaksProducer, Throwable failure) {
        assertSame(expected, KafkaResults.of(failure));
        assertEquals(breaksProducer, KafkaResults.breaksProducer(failure), failure::toString);
    }

    @Test
    void theTypeOfTheExceptionDecides() {
        assertResult(KafkaResults.TIMEOUT, false, new TimeoutException("a"));
        assertResult(KafkaResults.UNAVAILABLE, false, new NotLeaderOrFollowerException("a"));
        assertResult(KafkaResults.AUTH_FAILED, true, new SaslAuthenticationException("a"));
        assertResult(KafkaResults.AUTH_FAILED, true, new ClusterAuthorizationException("a"));
        assertResult(KafkaResults.AUTH_FAILED, false, new TopicAuthorizationException("a"));
        assertResult(KafkaResults.INVALID_RECORD, false, new SerializationException("a"));
        assertResult(KafkaResults.INVALID_RECORD, false, new RecordTooLargeException("a"));
        assertResult(KafkaResults.INVALID_RECORD, false, new RecordBatchTooLargeException("a"));
        assertResult(KafkaResults.INVALID_RECORD, false, new InvalidTopicException("a"));
        assertResult(KafkaResults.ERROR, false, new UnknownServerException("a"));
        assertResult(KafkaResults.ERROR, false, new InvalidRecordException("a"));
        assertResult(KafkaResults.ERROR, true, new UnsupportedVersionException("a"));
        assertResult(KafkaResults.ERROR, true, new ProducerFencedException("a"));
        assertResult(KafkaResults.ERROR, true, new InvalidPidMappingException("a"));
        assertResult(KafkaResults.ERROR, true, new KafkaException("Unexpected error"));
        assertResult(KafkaResults.ERROR, true, new IllegalStateException("a"));
    }

    /** With the message of the client, for a record that was sent together with an invalid one. */
    @Test
    void anInvalidRecordDoesNotBreakTheProducerForItsNeighbours() {
        assertResult(
                KafkaResults.ERROR,
                false,
                new KafkaException(
                        "Failed to append record because it was part of a batch which had one more"
                                + " more invalid records"));
    }

    /** This is how a producer fails after its login has failed. */
    @Test
    void theCauseDecidesIfTheExceptionIsNotKnown() {
        assertResult(
                KafkaResults.AUTH_FAILED,
                true,
                new KafkaException("a", new SaslAuthenticationException("b")));
    }

    @Test
    void describesAnExceptionWithoutItsMessage() {
        assertEquals(
                List.of(
                        "java.lang.IllegalStateException",
                        "org.apache.kafka.common.KafkaException"),
                KafkaResults.typesOf(
                        new IllegalStateException("s3cret", new KafkaException("s3cret"))));
    }
}
