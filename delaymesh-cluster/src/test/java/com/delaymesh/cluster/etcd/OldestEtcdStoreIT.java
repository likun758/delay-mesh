// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class OldestEtcdStoreIT extends EtcdStoreContract {
    @Container private static final EtcdContainer ETCD = new EtcdContainer(EtcdContainer.OLDEST);

    @Override
    EtcdStore open() {
        return ETCD.open();
    }
}
