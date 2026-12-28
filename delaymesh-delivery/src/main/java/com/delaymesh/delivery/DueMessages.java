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

    /**
     * Registers a message. Returns null if there is a registration already.
     *
     * <p>One whose delivery belongs to an earlier epoch is replaced. This node has lost the time
     * wheel meanwhile, and another one may have recovered the message.
     *
     * @param epoch the current epoch of the time wheel, 0 if this node is not its Leader
     */
    DueMessage add(MessageRef ref, long epoch) {
        DueMessage message = new DueMessage(ref);
        DueMessage current =
                messages.compute(
                        ref.messageId(),
                        (id, former) ->
                                former == null || isOutdated(former, epoch) ? message : former);
        return current == message ? message : null;
    }

    private static boolean isOutdated(DueMessage message, long epoch) {
        return message.epoch() > 0 && message.epoch() < epoch;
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
