// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import java.net.InetAddress;
import java.net.Proxy;
import java.net.Socket;
import javax.net.SocketFactory;

/**
 * Creates sockets that never use the SOCKS proxy of the system, which a plain {@code new Socket()}
 * does. OkHttp has no setting for this. It also uses these sockets below TLS.
 */
final class DirectSocketFactory extends SocketFactory {
    @Override
    public Socket createSocket() {
        return new Socket(Proxy.NO_PROXY);
    }

    @Override
    public Socket createSocket(String host, int port) {
        throw onlyUnconnected();
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
        throw onlyUnconnected();
    }

    @Override
    public Socket createSocket(InetAddress host, int port) {
        throw onlyUnconnected();
    }

    @Override
    public Socket createSocket(
            InetAddress address, int port, InetAddress localAddress, int localPort) {
        throw onlyUnconnected();
    }

    /** OkHttp connects the sockets itself. */
    private static UnsupportedOperationException onlyUnconnected() {
        return new UnsupportedOperationException("only creates sockets without a connection");
    }
}
