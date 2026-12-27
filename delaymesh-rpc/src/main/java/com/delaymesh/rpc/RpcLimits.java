// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import java.time.Duration;

/** The limits that the server and the clients have to agree on. */
final class RpcLimits {
    static final int MAX_MESSAGE_BYTES = 1024 * 1024;

    /** How often a client checks that its connection still works. */
    static final Duration KEEP_ALIVE_INTERVAL = Duration.ofSeconds(10);

    static final Duration KEEP_ALIVE_TIMEOUT = Duration.ofSeconds(5);

    /** The server disconnects clients that ping more often, so this is less than their interval. */
    static final Duration MIN_KEEP_ALIVE_INTERVAL = Duration.ofSeconds(5);

    /** How long closing waits for running operations. */
    static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /** How long closing waits for each step after it has stopped everything by force. */
    static final long FORCED_CLOSE_SECONDS = 1;

    private RpcLimits() {}
}
