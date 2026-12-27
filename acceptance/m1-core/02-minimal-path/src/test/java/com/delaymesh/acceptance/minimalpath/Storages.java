// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import com.delaymesh.spi.storage.StoragePlugin;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;

/** Storages that behave like a real one except for what a test changes. */
final class Storages {
    private Storages() {}

    /** Calls the real method. */
    interface Call {
        Object proceed() throws Throwable;
    }

    interface Interceptor {
        Object intercept(String method, Object[] arguments, Call call) throws Throwable;
    }

    static StoragePlugin intercept(StoragePlugin real, Interceptor interceptor) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        StoragePlugin.class.getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) ->
                                interceptor.intercept(
                                        method.getName(),
                                        arguments,
                                        () -> {
                                            try {
                                                return method.invoke(real, arguments);
                                            } catch (InvocationTargetException e) {
                                                throw e.getCause();
                                            }
                                        }));
    }
}
