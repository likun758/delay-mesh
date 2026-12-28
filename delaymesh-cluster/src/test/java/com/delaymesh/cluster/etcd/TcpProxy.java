// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/** Forwards connections to a local port, and can break them. */
public final class TcpProxy implements AutoCloseable {
    private final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final int target;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();

    /** Counts the connections that were refused. */
    final Semaphore refused = new Semaphore(0);

    /** Closes new connections at once. */
    volatile boolean refuse;

    /** Keeps the connections, but drops everything. */
    volatile boolean silent;

    /** Drops only what the server sends. */
    volatile boolean dropResponses;

    public TcpProxy(int target) throws IOException {
        this.target = target;
        Thread.ofVirtual().start(this::accept);
    }

    public int port() {
        return listener.getLocalPort();
    }

    /** Interrupts all connections, or allows new ones again. */
    public void setConnected(boolean value) {
        refuse = !value;
        if (!value) {
            closeConnections();
        }
    }

    void closeConnections() {
        open.forEach(Connection::close);
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                if (refuse) {
                    refused.release();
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
                    if (!silent && (request || !dropResponses)) {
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
            open.remove(this);
            try {
                client.close();
                server.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
