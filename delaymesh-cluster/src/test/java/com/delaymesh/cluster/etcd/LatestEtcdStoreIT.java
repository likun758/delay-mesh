// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class LatestEtcdStoreIT extends EtcdStoreContract {
    @Container private static final EtcdContainer ETCD = new EtcdContainer(EtcdContainer.LATEST);

    @Override
    EtcdStore open() {
        return ETCD.open();
    }
}
