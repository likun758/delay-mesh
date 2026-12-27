// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

class OldestEtcdStoreTest extends StoreContract {
    OldestEtcdStoreTest() {
        super(EtcdServer.OLDEST);
    }
}
