// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Forwards connections to a local port, and can break them in several ways. */
final class TcpProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final int target;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();
    private final AtomicInteger accepted = new AtomicInteger();

    /** Drops what the server sends. The sender does not notice. */
    volatile boolean dropResponses;

    /** Drops what the client sends. The sender does not notice. */
    volatile boolean dropRequests;

    /** Stops reading requests, so that they wait in the buffers of the sender. */
    volatile boolean stalled;

    /** The pause after each part of a request, in milliseconds. */
    volatile int pause;

    TcpProxy(int target) throws IOException {
        this.target = target;
        listener = new ServerSocket();
        // Small, so that requests soon wait in the client when this proxy stops reading.
        listener.setReceiveBufferSize(8_192);
        listener.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 100);
        Thread.ofVirtual().start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    /** Returns how many connections have been made so far. */
    int accepted() {
        return accepted.get();
    }

    /** Returns how many connections neither side has closed. */
    int open() {
        return open.size();
    }

    /** Drops everything on the present connections. New ones are not affected. */
    void freezeConnections() {
        open.forEach(connection -> connection.frozen = true);
    }

    /** Returns how many of the frozen connections neither side has closed. */
    long frozen() {
        return open.stream().filter(connection -> connection.frozen).count();
    }

    void closeConnections() {
        open.forEach(Connection::close);
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                accepted.incrementAndGet();
                Connection connection = new Connection(client, connect());
                open.add(connection);
                Thread.ofVirtual().start(() -> connection.copy(true));
                Thread.ofVirtual().start(() -> connection.copy(false));
            } catch (IOException e) {
                // The proxy is closed, or the client has gone away already.
            }
        }
    }

    private Socket connect() throws IOException {
        return new Socket(InetAddress.getLoopbackAddress(), target);
    }

    @Override
    public void close() throws IOException {
        listener.close();
        closeConnections();
    }

    private void slowDown() {
        while (stalled && !listener.isClosed()) {
            Leader.sleep(10);
        }
        if (pause > 0) {
            Leader.sleep(pause);
        }
    }

    private final class Connection {
        private final Socket client;
        private final Socket server;
        private volatile boolean frozen;

        Connection(Socket client, Socket server) {
            this.client = client;
            this.server = server;
        }

        void copy(boolean request) {
            byte[] buffer = new byte[16_384];
            try {
                InputStream in = (request ? client : server).getInputStream();
                OutputStream out = (request ? server : client).getOutputStream();
                for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                    if (!frozen && !(request ? dropRequests : dropResponses)) {
                        out.write(buffer, 0, n);
                        out.flush();
                    }
                    if (request) {
                        slowDown();
                    }
                }
            } catch (IOException e) {
                // One of the two sides has closed the connection: close the other one, too.
            } finally {
                close();
            }
        }

        void close() {
            open.remove(this);
            for (Socket socket : new Socket[] {client, server}) {
                try {
                    socket.close();
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }
}
