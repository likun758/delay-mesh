// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ErrorReplyTest {
    @ParameterizedTest
    @ValueSource(
            strings = {
                "OOM",
                "READONLY",
                "LOADING",
                "MASTERDOWN",
                "CLUSTERDOWN",
                "TRYAGAIN",
                "BUSY",
                "MISCONF",
                "NOREPLICAS",
                "NOAUTH",
                "WRONGPASS",
                "NOPERM"
            })
    void knowsTheRepliesThatNothingWasExecuted(String code) {
        ErrorReply notExecuted = new ErrorReply(code, false);
        assertEquals(notExecuted, ErrorReply.parse(code + " some text"));
        // Before Redis 7, in a script.
        assertEquals(
                notExecuted,
                ErrorReply.parse(
                        "ERR Error running script (call to f_0123456789abcdef): @user_script:3:"
                                + " @user_script: 3: -"
                                + code
                                + " some text"));
        assertEquals(
                notExecuted,
                ErrorReply.parse(
                        "ERR Error running script (call to f_0123456789abcdef): @user_script:3:"
                                + " "
                                + code
                                + " some text"));
    }

    @Test
    void otherErrorsLeaveTheResultUnknown() {
        assertEquals(
                new ErrorReply("WRONGTYPE", true),
                ErrorReply.parse("WRONGTYPE Operation against a key"));
        assertEquals(new ErrorReply("an error", true), ErrorReply.parse("something else"));
    }

    /** A message could contain such a word, for example as a part of an argument. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "ERR unknown command, with args beginning with: OOM",
                "OOMPH",
                "ERR Error running script (call to f_01): @user_script:3: WRONGTYPE not OOM"
            })
    void acceptsACodeOnlyWhereRedisPutsIt(String message) {
        assertEquals(true, ErrorReply.parse(message).executed());
    }
}
