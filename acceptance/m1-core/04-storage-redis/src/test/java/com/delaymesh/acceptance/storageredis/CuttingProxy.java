// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * Forwards connections to a local port. When a request contains the marker, Redis still gets it,
 * but the connection is closed instead of returning the response.
 */
final class CuttingProxy implements AutoCloseable {
    private final ServerSocket listener;
    volatile int target;

    volatile String marker;

    /** How long each part of a request is held back, in milliseconds. */
    volatile int delay;

    CuttingProxy(int target) throws IOException {
        this();
        this.target = target;
    }

    /** The target has to be set before the first connection. */
    CuttingProxy() throws IOException {
        listener = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                Connection connection =
                        new Connection(
                                client, new Socket(InetAddress.getLoopbackAddress(), target));
                Thread.ofVirtual().start(() -> connection.copy(true));
                Thread.ofVirtual().start(() -> connection.copy(false));
            } catch (IOException e) {
                // The proxy is closed, or Redis cannot be reached. The client tries again.
            }
        }
    }

    @Override
    public void close() throws IOException {
        listener.close();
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
            try (client;
                    server) {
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
                    if (request && delay > 0) {
                        Waiting.sleep(delay);
                    }
                    if (cut && !request) {
                        return;
                    }
                    out.write(buffer, 0, n);
                }
            } catch (IOException e) {
                // One of the two sides has closed the connection, which closes the other one, too.
            }
        }
    }
}
