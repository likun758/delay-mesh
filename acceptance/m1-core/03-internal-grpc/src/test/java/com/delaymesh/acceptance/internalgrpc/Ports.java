// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;

/** Chooses the ports of the servers. */
final class Ports {
    private Ports() {}

    /**
     * Returns a port that nobody uses, neither on the loopback address nor on all addresses. If a
     * server lets the system choose, it can get one that another program uses on the loopback
     * address, which then gets the calls of the test.
     */
    static int free() {
        while (true) {
            int port = freeOnLoopback();
            try (ServerSocket socket = new ServerSocket(port)) {
                return socket.getLocalPort();
            } catch (IOException e) {
                // Used on another address: try the next one.
            }
        }
    }

    private static int freeOnLoopback() {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
