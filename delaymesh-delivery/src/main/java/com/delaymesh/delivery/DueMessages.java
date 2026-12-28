// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.MessageRef;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Predicate;

/**
 * The messages that are known to be due and have not been dealt with yet, so that each is accepted
 * only once. Never waits. Thread-safe.
 */
final class DueMessages {
    private final ConcurrentMap<String, DueMessage> messages = new ConcurrentHashMap<>();

    /** Registers a message. Returns null if there is a registration already. */
    DueMessage add(MessageRef ref) {
        DueMessage message = new DueMessage(ref);
        return messages.putIfAbsent(ref.messageId(), message) == null ? message : null;
    }

    /** Returns whether this registration is the current one of its message. */
    boolean contains(DueMessage message) {
        return messages.get(message.ref().messageId()) == message;
    }

    /** Removes exactly this registration. Returns whether it was the current one. */
    boolean remove(DueMessage message) {
        return messages.remove(message.ref().messageId(), message);
    }

    /** Removes whatever registration the message has. */
    void forget(MessageRef ref) {
        messages.remove(ref.messageId());
    }

    /** Removes the registrations that match, except those that are being delivered. */
    void removeWaiting(Predicate<DueMessage> condition) {
        messages.values().removeIf(message -> !message.isStarted() && condition.test(message));
    }
}
