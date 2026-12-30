// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.storage.StoragePlugin;

/** The queries of the in-memory storage fulfil the contract of all of them. */
class InMemoryMessageQueriesTest extends MessageQueriesContract {
    @Override
    protected StoragePlugin createPlugin() {
        return new InMemoryStoragePlugin();
    }
}
