// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import org.junit.jupiter.api.Test;

class DueMessagesTest {
    private static final MessageRef REF = MessageRef.of("1", 1);

    private final DueMessages messages = new DueMessages();

    @Test
    void acceptsAMessageOnce() {
        DueMessage message = messages.add(REF);
        assertNotNull(message);
        assertNull(messages.add(MessageRef.of("1", 1)));
        assertTrue(messages.contains(message));
        assertTrue(messages.remove(message));
        assertNotNull(messages.add(REF));
    }

    @Test
    void anOldRegistrationDoesNotRemoveANewerOne() {
        DueMessage former = messages.add(REF);
        messages.forget(REF);
        DueMessage current = messages.add(REF);
        assertFalse(messages.contains(former));
        assertFalse(messages.remove(former));
        assertTrue(messages.contains(current));
    }

    @Test
    void whatIsBeingDeliveredRemains() {
        DueMessage waiting = messages.add(REF);
        DueMessage started = messages.add(MessageRef.of("1", 2));
        DueMessage other = messages.add(MessageRef.of("2", 1));
        started.setStarted(true);
        messages.removeWaiting(message -> message.ref().twId().equals("1"));
        assertFalse(messages.contains(waiting));
        assertTrue(messages.contains(started));
        assertTrue(messages.contains(other));
    }
}
