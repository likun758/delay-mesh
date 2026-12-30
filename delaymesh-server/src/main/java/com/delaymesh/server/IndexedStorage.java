// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * A storage that also reports each message that it may have created, for the list of messages. This
 * neither delays nor changes the result.
 */
final class IndexedStorage {
    private final StoragePlugin storage;
    private final Optional<MessageQueries> queries;
    private final Consumer<IndexEntry> created;

    private IndexedStorage(
            StoragePlugin storage, MessageQueries queries, Consumer<IndexEntry> created) {
        this.storage = storage;
        this.queries = Optional.of(queries);
        this.created = created;
    }

    /**
     * Wraps a storage.
     *
     * @param queries what {@link StoragePlugin#queries()} returns
     * @param created must return immediately, and not throw anything
     */
    static StoragePlugin of(
            StoragePlugin storage, MessageQueries queries, Consumer<IndexEntry> created) {
        IndexedStorage indexed = new IndexedStorage(storage, queries, created);
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        StoragePlugin.class.getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> indexed.call(method, arguments));
    }

    private Object call(Method method, Object[] arguments) throws Throwable {
        return switch (method.getName()) {
            case "create" -> create((CreateCommand) arguments[0], (long) arguments[1]);
            case "queries" -> queries;
            default -> {
                try {
                    yield method.invoke(storage, arguments);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }
        };
    }

    private CreateResult create(CreateCommand command, long epoch) {
        CreateResult result;
        try {
            result = storage.create(command, epoch);
        } catch (StorageTimeoutException e) {
            // It may exist. If it does not, the list leaves it out.
            created(command.ref(), command.deliverAt());
            throw e;
        }
        // Also for a duplicate, whose entry may have been lost.
        if (result.type() != CreateResult.Type.ID_CONFLICT) {
            created(result.state().ref(), result.state().deliverAt());
        }
        return result;
    }

    private void created(MessageRef ref, long deliverAt) {
        created.accept(new IndexEntry(ref.messageId(), deliverAt));
    }
}
