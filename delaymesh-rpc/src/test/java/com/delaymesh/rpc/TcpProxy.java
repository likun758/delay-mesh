// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Forwards connections to a local port, and can break them. */
final class TcpProxy implements AutoCloseable {
    private final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final int target;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();
    private final AtomicInteger accepted = new AtomicInteger();
    private final Semaphore acceptedEvents = new Semaphore(0);
    private final Semaphore closedEvents = new Semaphore(0);

    /** Closes new connections at once. */
    volatile boolean refuse;

    /** Drops the bytes in this direction. The sender does not notice. */
    volatile boolean dropRequests;

    volatile boolean dropResponses;

    TcpProxy(int target) throws IOException {
        this.target = target;
        Thread.ofVirtual().start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    int accepted() {
        return accepted.get();
    }

    int open() {
        return open.size();
    }

    void awaitAccepted(int connections, Duration limit) throws InterruptedException {
        assertTrue(
                acceptedEvents.tryAcquire(connections, limit.toMillis(), TimeUnit.MILLISECONDS),
                () -> "not " + connections + " connections within " + limit);
    }

    void awaitClosed(Duration limit) throws InterruptedException {
        assertTrue(
                closedEvents.tryAcquire(limit.toMillis(), TimeUnit.MILLISECONDS),
                () -> "no connection was closed within " + limit);
    }

    void closeConnections() {
        open.forEach(Connection::close);
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                accepted.incrementAndGet();
                acceptedEvents.release();
                if (refuse) {
                    client.close();
                    continue;
                }
                Connection connection =
                        new Connection(
                                client, new Socket(InetAddress.getLoopbackAddress(), target));
                open.add(connection);
                Thread.ofVirtual().start(() -> connection.copy(true));
                Thread.ofVirtual().start(() -> connection.copy(false));
            } catch (IOException e) {
                // Expected when the proxy is closed or the client has gone away: the loop decides.
            }
        }
    }

    @Override
    public void close() throws IOException {
        listener.close();
        closeConnections();
    }

    private final class Connection {
        private final Socket client;
        private final Socket server;

        Connection(Socket client, Socket server) {
            this.client = client;
            this.server = server;
        }

        void copy(boolean request) {
            byte[] buffer = new byte[16_384];
            Socket from = request ? client : server;
            Socket to = request ? server : client;
            try {
                for (int n = from.getInputStream().read(buffer);
                        n >= 0;
                        n = from.getInputStream().read(buffer)) {
                    if (!(request ? dropRequests : dropResponses)) {
                        to.getOutputStream().write(buffer, 0, n);
                    }
                }
            } catch (IOException e) {
                // One side has closed the connection. The other one is closed below.
            } finally {
                close();
            }
        }

        void close() {
            try {
                client.close();
                server.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (open.remove(this)) {
                closedEvents.release();
            }
        }
    }
}
