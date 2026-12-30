// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

class DependencyFailuresTest {

    @Test
    void aMissingLeaseIsNoFailureOfEtcd() {
        assertFalse(
                DependencyFailures.isOfEtcd(
                        new EtcdUnavailableException(
                                "missing", Status.NOT_FOUND.asRuntimeException())));

        assertTrue(DependencyFailures.isOfEtcd(new EtcdTimeoutException("no answer", null)));
        assertTrue(
                DependencyFailures.isOfEtcd(
                        new EtcdUnavailableException(
                                "closed", Status.UNAVAILABLE.asRuntimeException())));
        assertFalse(DependencyFailures.isOfEtcd(new IllegalStateException("closed")));
    }

    @Test
    void onlyFailuresOfDependenciesAreLoggedAtDebug() {
        for (RuntimeException failure :
                new RuntimeException[] {
                    new EtcdTimeoutException("no answer", null),
                    new StorageUnavailableException("no answer", null),
                    new IllegalStateException(new StorageUnavailableException("no answer", null))
                }) {
            assertEquals(Level.DEBUG, DependencyFailures.levelOf(failure, Level.ERROR));
        }
        for (RuntimeException failure :
                new RuntimeException[] {
                    new IllegalStateException("a defect"), new StaleEpochException("1", 2, 3)
                }) {
            assertEquals(Level.ERROR, DependencyFailures.levelOf(failure, Level.ERROR));
        }
    }
}
