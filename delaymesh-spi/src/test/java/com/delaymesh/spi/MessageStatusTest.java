// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import static com.delaymesh.spi.MessageStatus.CANCELLED;
import static com.delaymesh.spi.MessageStatus.DELIVERED;
import static com.delaymesh.spi.MessageStatus.DELIVERING;
import static com.delaymesh.spi.MessageStatus.FAILED;
import static com.delaymesh.spi.MessageStatus.PENDING;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class MessageStatusTest {

    private static Set<MessageStatus> targetsOf(MessageStatus from) {
        return Stream.of(MessageStatus.values())
                .filter(from::canTransitionTo)
                .collect(Collectors.toSet());
    }

    @Test
    void allowsOnlyTheTransitionsOfTheSpec() {
        assertEquals(Set.of(DELIVERING, CANCELLED), targetsOf(PENDING));
        assertEquals(Set.of(DELIVERED, FAILED, PENDING), targetsOf(DELIVERING));
        assertEquals(Set.of(PENDING), targetsOf(FAILED));
        assertEquals(Set.of(), targetsOf(DELIVERED));
        assertEquals(Set.of(), targetsOf(CANCELLED));
    }

    @Test
    void knowsWhichStatusesAreTerminal() {
        Set<MessageStatus> terminal =
                Stream.of(MessageStatus.values())
                        .filter(MessageStatus::isTerminal)
                        .collect(Collectors.toSet());
        assertEquals(EnumSet.of(DELIVERED, FAILED, CANCELLED), terminal);
    }

    @Test
    void valueIsTheNameInLowerCase() {
        assertEquals("pending", PENDING.value());
        assertEquals("cancelled", CANCELLED.value());
    }
}
