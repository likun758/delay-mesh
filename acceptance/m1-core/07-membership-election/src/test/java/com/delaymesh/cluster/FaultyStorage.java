// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.function.Consumer;

/** Passes all calls on, unless the storage is down. */
final class FaultyStorage {
    volatile boolean down;

    /** Is told the name of each operation that is about to be executed. */
    volatile Consumer<String> before = operation -> {};

    final StoragePlugin plugin;

    FaultyStorage(StoragePlugin storage) {
        plugin =
                (StoragePlugin)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {StoragePlugin.class},
                                (proxy, method, arguments) -> {
                                    before.accept(method.getName());
                                    if (down) {
                                        throw new StorageUnavailableException("down", null);
                                    }
                                    try {
                                        return method.invoke(storage, arguments);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
    }
}
