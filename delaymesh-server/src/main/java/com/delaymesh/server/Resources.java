// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.util.ArrayDeque;
import java.util.Deque;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What a node has opened. Closes it in the opposite order. Thread-safe. */
final class Resources implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(Resources.class);

    private record Resource(String name, AutoCloseable closeable) {}

    /** Held while closing, so that a second caller returns only when everything is closed. */
    private final Object closing = new Object();

    // Guarded by this.
    private final Deque<Resource> open = new ArrayDeque<>();
    private boolean closed;

    /**
     * Adds something that has to be closed.
     *
     * @param name describes it in the log
     * @throws IllegalStateException if this has been closed, also by another thread. The resource
     *     is closed then as well
     */
    <T extends AutoCloseable> T add(String name, T resource) {
        synchronized (this) {
            if (!closed) {
                open.push(new Resource(name, resource));
                return resource;
            }
        }
        close(new Resource(name, resource));
        throw new IllegalStateException("the node is stopping");
    }

    @Override
    public void close() {
        synchronized (closing) {
            for (Resource next = next(); next != null; next = next()) {
                close(next);
            }
        }
    }

    private synchronized Resource next() {
        closed = true;
        return open.poll();
    }

    /** A failure must not keep the others open. */
    private static void close(Resource resource) {
        LOG.debug("Closing {}", resource.name());
        try {
            resource.closeable().close();
        } catch (Exception e) {
            LOG.error("Closing {} has failed", resource.name(), e);
        }
    }
}
