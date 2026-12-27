// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.storage.StoragePlugin;

/** The in-memory storage fulfils the contract of all storages. */
class InMemoryStoragePluginTest extends StoragePluginContract {

    @Override
    protected StoragePlugin createPlugin() {
        return new InMemoryStoragePlugin();
    }
}
