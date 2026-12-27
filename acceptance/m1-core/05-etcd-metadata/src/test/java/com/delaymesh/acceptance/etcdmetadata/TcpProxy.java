// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Forwards connections to a local port, and can break them in several ways. */
final class TcpProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();

    volatile int target;

    /** Closes all connections immediately. */
    private volatile boolean refusing;

    /** Keeps the connections, but forwards nothing. What is sent meanwhile is lost. */
    volatile boolean silent;

    /** Forwards the request that contains this text, but not what the server sends afterwards. */
    volatile String marker;

    TcpProxy(int target) throws IOException {
        this.target = target;
        listener = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    int connections() {
        return open.size();
    }

    void refuse(boolean value) {
        refusing = value;
        if (value) {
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
                if (refusing) {
                    client.close();
                    continue;
                }
                Connection connection =
                        new Connection(
                                client, new Socket(InetAddress.getLoopbackAddress(), target));
                open.add(connection);
                if (refusing) {
                    connection.close();
                }
                Thread.ofVirtual().start(() -> connection.copy(true));
                Thread.ofVirtual().start(() -> connection.copy(false));
            } catch (IOException e) {
                // The proxy is closed, or one of the two sides has gone away already.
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
        private volatile boolean cut;

        Connection(Socket client, Socket server) {
            this.client = client;
            this.server = server;
        }

        void copy(boolean request) {
            byte[] buffer = new byte[65_536];
            try {
                InputStream in = (request ? client : server).getInputStream();
                OutputStream out = (request ? server : client).getOutputStream();
                for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                    String current = marker;
                    if (request
                            && current != null
                            && new String(buffer, 0, n, StandardCharsets.ISO_8859_1)
                                    .contains(current)) {
                        cut = true;
                    }
                    if (silent) {
                        // A part is missing, so that the connection cannot be used again.
                        cut = true;
                    } else if (!cut || request) {
                        out.write(buffer, 0, n);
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
