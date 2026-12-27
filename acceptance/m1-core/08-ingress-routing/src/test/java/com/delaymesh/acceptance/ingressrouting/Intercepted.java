// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.spi.storage.StoragePlugin;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Runs something before certain calls of a storage, which may also throw an exception. */
final class Intercepted {
    private final Map<String, Runnable> actions = new ConcurrentHashMap<>();

    /** Runs the action once, before the next call of the method. */
    void beforeNext(String method, Runnable action) {
        actions.put(method, action);
    }

    StoragePlugin around(StoragePlugin storage) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            Runnable action = actions.remove(method.getName());
                            if (action != null) {
                                action.run();
                            }
                            try {
                                return method.invoke(storage, arguments);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }
}
