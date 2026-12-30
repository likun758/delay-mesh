// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Forwards connections to a local port, unless the server is supposed to be down. */
final class TcpProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();

    private final int target;

    /** Closes all connections immediately. */
    private volatile boolean refusing;

    TcpProxy(int target) throws IOException {
        this.target = target;
        listener = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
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
                    out.write(buffer, 0, n);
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
