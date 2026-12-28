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
        DueMessage message = messages.add(REF, 1);
        assertNotNull(message);
        assertNull(messages.add(MessageRef.of("1", 1), 1));
        assertTrue(messages.contains(message));
        assertTrue(messages.remove(message));
        assertNotNull(messages.add(REF, 1));
    }

    @Test
    void anOldRegistrationDoesNotRemoveANewerOne() {
        DueMessage former = messages.add(REF, 1);
        messages.forget(REF);
        DueMessage current = messages.add(REF, 1);
        assertFalse(messages.contains(former));
        assertFalse(messages.remove(former));
        assertTrue(messages.contains(current));
    }

    @Test
    void replacesTheRegistrationOfAnEarlierEpoch() {
        DueMessage former = messages.add(REF, 1);
        assertNull(messages.add(REF, 3), "will be claimed in the current epoch");
        former.setEpoch(1);
        assertNull(messages.add(REF, 1));
        assertNull(messages.add(REF, 0), "nobody leads");
        DueMessage current = messages.add(REF, 3);
        assertNotNull(current);
        assertFalse(messages.remove(former));
        assertTrue(messages.contains(current));
    }

    @Test
    void whatIsBeingDeliveredRemains() {
        DueMessage waiting = messages.add(REF, 1);
        DueMessage started = messages.add(MessageRef.of("1", 2), 1);
        DueMessage other = messages.add(MessageRef.of("2", 1), 1);
        started.setStarted(true);
        messages.removeWaiting(message -> message.ref().twId().equals("1"));
        assertFalse(messages.contains(waiting));
        assertTrue(messages.contains(started));
        assertTrue(messages.contains(other));
    }
}
