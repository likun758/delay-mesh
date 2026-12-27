// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import io.grpc.Attributes;
import io.grpc.ClientStreamTracer;
import io.grpc.Metadata;

/**
 * Detects whether a call has been handed to a connection.
 *
 * <p>From then on the request may reach the server. Waiting for the headers to be written would be
 * too late: while the other side does not read, they stay in a local buffer, and may still be sent
 * after the caller has given up.
 */
final class SendDetector extends ClientStreamTracer.Factory {
    private volatile boolean sent;

    @Override
    public ClientStreamTracer newClientStreamTracer(
            ClientStreamTracer.StreamInfo info, Metadata headers) {
        return new ClientStreamTracer() {
            @Override
            public void streamCreated(Attributes transportAttributes, Metadata headers) {
                sent = true;
            }
        };
    }

    boolean sent() {
        return sent;
    }
}
