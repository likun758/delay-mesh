// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * A message that the caller may deliver now.
 *
 * @param state the state after the message was claimed
 * @param sinkConfig the configuration of the sink as JSON
 * @param payload the payload. It is not copied, and must not be modified by anyone
 */
public record ClaimedMessage(MessageState state, String sinkConfig, byte[] payload) {

    /** Leaves out the payload and the sink configuration, so that they cannot get into a log. */
    @Override
    public String toString() {
        return "ClaimedMessage[" + state.ref().messageId() + "]";
    }
}
